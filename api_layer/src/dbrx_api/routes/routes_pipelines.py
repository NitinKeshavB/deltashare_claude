import asyncio
import json
from datetime import datetime
from datetime import timezone
from typing import Any
from typing import Dict
from typing import Literal
from typing import Optional
from typing import Union
from uuid import UUID

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.pipelines import CreatePipelineResponse
from databricks.sdk.service.pipelines import GetPipelineResponse
from dbrx_api.dbrx_auth.token_gen import get_auth_token
from dbrx_api.dependencies import get_workspace_url
from dbrx_api.dltshr.share import revoke_data_object_from_share
from dbrx_api.jobs.dbrx_pipelines import UnresolvedPipelineTargetFqnError
from dbrx_api.jobs.dbrx_pipelines import build_uc_pipeline_target_fqn
from dbrx_api.jobs.dbrx_pipelines import compute_snapshot_before_continuous_flip
from dbrx_api.jobs.dbrx_pipelines import create_dlt_pipeline_cluster as create_pipeline_cluster_sdk
from dbrx_api.jobs.dbrx_pipelines import create_dlt_pipeline_serverless as create_pipeline_serverless_sdk
from dbrx_api.jobs.dbrx_pipelines import delete_pipeline as delete_pipeline_sdk
from dbrx_api.jobs.dbrx_pipelines import get_pipeline_by_name as get_pipeline_by_name_sdk
from dbrx_api.jobs.dbrx_pipelines import list_pipelines as list_pipelines_sdk
from dbrx_api.jobs.dbrx_pipelines import list_pipelines_with_search_criteria as list_pipelines_with_search_criteria_sdk
from dbrx_api.jobs.dbrx_pipelines import merge_pipeline_tags_from_get_response
from dbrx_api.jobs.dbrx_pipelines import pipeline_full_refresh as pipeline_full_refresh_sdk
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_continuous_with_compute_policy_disable
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_continuous_with_compute_policy_enable
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_notifications as update_pipeline_notifications_sdk
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration as update_pipeline_configuration_sdk
from dbrx_api.jobs.dbrx_schedule import add_schedule_notifications as add_schedule_notifications_sdk
from dbrx_api.jobs.dbrx_schedule import list_schedules as list_schedules_sdk
from dbrx_api.jobs.dbrx_schedule import pause_schedule as pause_schedule_sdk
from dbrx_api.jobs.dbrx_schedule import remove_schedule_notifications as remove_schedule_notifications_sdk
from dbrx_api.jobs.email_notification_types import pipeline_notification_emails_by_channel
from dbrx_api.monitoring.structured_log import get_module_logger
from dbrx_api.schemas.schemas import CreatePipelineRequest
from dbrx_api.schemas.schemas import GetPipelinesQueryParams
from dbrx_api.schemas.schemas import UpdatePipelineConfigurationModel
from dbrx_api.schemas.schemas import UpdatePipelineContinuousModel
from dbrx_api.schemas.schemas import UpdatePipelineLibrariesModel
from dbrx_api.schemas.schemas import UpdatePipelineNotificationsModel
from dbrx_api.workflow.db.pipeline_notification_structured import collect_schedule_notification_structured
from dbrx_api.workflow.db.pipeline_notification_structured import pipeline_notifications_from_get_spec
from dbrx_api.workflow.db.pipeline_notification_structured import structured_dict_to_pipeline_notifications
from dbrx_api.workflow.db.repository_pipeline import PipelineRepository
from dbrx_api.workflow.db.repository_share import ShareRepository
from dbrx_api.workflow.orchestrator.share_flow import _classify_assets_for_revoke
from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Path
from fastapi import Request
from fastapi import Response
from fastapi import status
from fastapi.responses import JSONResponse

logger = get_module_logger(__name__)

ROUTER_DBRX_PIPELINES = APIRouter(tags=["Pipelines"])

_PIPELINE_DELETE_YAML_HINT = (
    "Use the share pack YAML workflow (DELETE or UPDATE strategy) via "
    "/api/workflow/sharepack/upload_and_validate instead of this API endpoint."
)


def _pipeline_delete_requires_domain_db_message() -> str:
    """User-facing detail when domain DB is not configured."""
    return (
        "Deleting a pipeline via this API requires the workflow domain database to be configured. "
        f"{_PIPELINE_DELETE_YAML_HINT}"
    )


def _pipeline_delete_blocked_message(prefix: str) -> str:
    """User-facing detail for ambiguous / multi-share / cross-consumer cases."""
    return f"{prefix.strip()} {_PIPELINE_DELETE_YAML_HINT}"


def _pipeline_delete_multi_share_workflow_message(pipeline_name: str) -> str:
    """User-facing detail when a pipeline is linked from multiple shares / DB rows."""
    return (
        f"Pipeline {pipeline_name!r} is part of more than one share hence use the share pack YAML "
        "workflow (DELETE or UPDATE strategy) instead of this API endpoint."
    )


def _as_uuid(value: Any) -> UUID:
    """Coerce asyncpg/UUID-like value to UUID."""
    if isinstance(value, UUID):
        return value
    return UUID(str(value))


async def _preflight_pipeline_delete_domain_checks(
    pool: Any,
    pipeline_name: str,
) -> tuple[Dict[str, Any], str]:
    """Validate API pipeline delete preconditions in the domain DB.

    Provisioning is assumed to prevent duplicate pipelines or jobs on the same
    target asset, so we only require an unambiguous pipeline row here.

    Returns:
        Tuple of (the single pipeline row dict, target_table FQN).

    Raises:
        HTTPException: 409 when preflight fails.
    """
    pipeline_repo = PipelineRepository(pool)

    rows = await pipeline_repo.list_by_pipeline_name(pipeline_name)
    if len(rows) > 1:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=_pipeline_delete_multi_share_workflow_message(pipeline_name),
        )
    if len(rows) == 0:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=_pipeline_delete_blocked_message(
                f"Pipeline {pipeline_name!r} has no active data-model row with a linked share."
            ),
        )

    row = rows[0]
    share_id_raw = row.get("share_id")
    if share_id_raw is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=_pipeline_delete_blocked_message(
                f"Pipeline {pipeline_name!r} has no linked share_id in the data model."
            ),
        )

    target = (row.get("target_table") or "").strip()
    if not target or len(_dot_parts(target)) < 3:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=_pipeline_delete_blocked_message(
                f"Pipeline {pipeline_name!r} must have a 3-tier target_table FQN in the data model."
            ),
        )

    return row, target


def _dot_parts(name: str) -> list[str]:
    """Non-empty segments of a dotted identifier (for FQN heuristics)."""
    return [p for p in (name or "").split(".") if p.strip()]


def _resolve_target_table_for_db(
    short_from_config: str,
    catalog: Optional[str],
    schema_uc: Optional[str],
    pipeline_name: str,
    prev_target_table: Optional[str] = None,
) -> str:
    """Resolve workflow DB ``target_table`` to catalog.schema.table when possible.

    Databricks ``pipelines.target_table`` is short; UC catalog/schema come from spec
    or create request. DB stores the 3-tier FQN for collision checks and jobs API.

    Args:
        short_from_config: Value from ``pipelines.target_table`` (or pipeline name).
        catalog: UC catalog (``spec.catalog`` or create request).
        schema_uc: UC schema (``spec.target`` or create request target_schema).
        pipeline_name: Fallback when short name is empty.
        prev_target_table: Existing DB column; reused if FQN cannot be rebuilt.

    Returns:
        String to persist in ``deltashare.pipelines.target_table``.
    """
    s = (short_from_config or "").strip() or pipeline_name
    if len(_dot_parts(s)) >= 3:
        return s
    try:
        return build_uc_pipeline_target_fqn(catalog, schema_uc, s)
    except UnresolvedPipelineTargetFqnError:
        prev = (prev_target_table or "").strip()
        if prev and len(_dot_parts(prev)) >= 3:
            return prev
        return s


def _tags_from_databricks_get_response(full: GetPipelineResponse) -> dict[str, str]:
    """Merge pipeline ``spec.tags`` with the default cluster's ``custom_tags``.

    After switching from continuous (serverless) to scheduled (cluster), Databricks
    often stores tags only on ``clusters[].custom_tags`` while ``spec.tags`` is
    empty. Sync must still persist those tags to the workflow DB.

    Args:
        full: Result of ``w_client.pipelines.get``.

    Returns:
        Tag map; ``spec.tags`` wins on duplicate keys.
    """
    return merge_pipeline_tags_from_get_response(full)


def _pipeline_db_row_for_databricks_id(
    rows: list[dict[str, Any]],
    databricks_pipeline_id: str,
) -> dict[str, Any]:
    """Return the workflow row for this workspace pipeline (multi-share / duplicate names).

    ``list_by_pipeline_name`` can return multiple current rows; ``tags`` and snapshot
    fields are per-row. Matching ``databricks_pipeline_id`` avoids using an unrelated
    share's row that may have empty tags.
    """
    for r in rows:
        rid = r.get("databricks_pipeline_id")
        if rid is not None and str(rid).strip() == str(databricks_pipeline_id).strip():
            return r
    return rows[0]


def _pipeline_tags_fallback_from_db_row(row: dict[str, Any]) -> dict[str, str] | None:
    """Normalize ``tags`` from a pipeline DB row for continuous compute merges."""
    raw = row.get("tags")
    if raw is None:
        return None
    if isinstance(raw, dict):
        if not raw:
            return None
        return {str(k): str(v) for k, v in raw.items()}
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict) and parsed:
                return {str(k): str(v) for k, v in parsed.items()}
        except (json.JSONDecodeError, TypeError):
            return None
    return None


async def _pipeline_notifications_from_spec_or_db(
    request: Request,
    pipeline_name: str,
    existing_from_spec: Optional[list],
) -> Optional[list]:
    """Use pipeline spec notifications when present; else recover flat emails from workflow DB."""
    if existing_from_spec:
        return existing_from_spec
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return None
    from databricks.sdk.service.pipelines import Notifications
    from dbrx_api.workflow.db.pipeline_notification_recovery import recover_notification_emails_from_db
    from dbrx_api.workflow.db.repository_pipeline import PipelineRepository

    repo = PipelineRepository(request.app.state.domain_db_pool.pool)
    emails = await recover_notification_emails_from_db(pipeline_name, repo)
    if not emails:
        return None
    return [
        Notifications(
            email_recipients=emails,
            alerts=[
                "on-update-failure",
                "on-update-fatal-failure",
                "on-update-success",
                "on-flow-failure",
            ],
        )
    ]


async def _sync_pipeline_to_db(
    request: Request,
    pipeline_name: str,
    workspace_url: str,
    *,
    schedule_type_override: Optional[str] = None,
    notification_list_override: Optional[dict[str, list[str]]] = None,
) -> dict:
    """Re-read pipeline from Databricks and sync current state to workflow DB.

    Retries once on failure before giving up. Returns sync status so callers
    can surface drift via response headers.

    Args:
        schedule_type_override: When set (e.g. ``CONTINUOUS``, ``CRON``, ``NO_SCHEDULE``),
            stored as ``schedule_type`` instead of inferring from spec alone.
            When omitted and the pipeline is not continuous, a schedule job listing
            is used: ``CRON`` if a pipeline-linked job exists, else ``NO_SCHEDULE``.
        notification_list_override: When set, persisted as ``notification_list`` exactly
            (e.g. schedule-derived structured dict). Skips parsing pipeline GET alerts for
            this field so ``on_start`` and job-owned lists are not dropped.

    Returns:
        dict: ``{"synced": True/False, "error": str|None}``
    """
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return {"synced": False, "error": "No DB pool configured"}

    import asyncio

    max_attempts = 2
    last_error = None

    for attempt in range(1, max_attempts + 1):
        try:
            from databricks.sdk import WorkspaceClient
            from dbrx_api.dbrx_auth.token_gen import get_auth_token
            from dbrx_api.workflow.db.repository_pipeline import PipelineRepository

            repo = PipelineRepository(request.app.state.domain_db_pool.pool)
            pipeline = get_pipeline_by_name_sdk(workspace_url, pipeline_name)
            if not pipeline:
                return {"synced": False, "error": f"Pipeline '{pipeline_name}' not found in Databricks"}
            session_token = get_auth_token(datetime.now(timezone.utc))[0]
            w_client = WorkspaceClient(host=workspace_url, token=session_token)
            full = w_client.pipelines.get(pipeline_id=pipeline.pipeline_id)
            config = dict(full.spec.configuration) if full.spec and full.spec.configuration else {}
            source_table = config.get("pipelines.source_table", pipeline_name) or pipeline_name
            target_table = config.get("pipelines.target_table", pipeline_name) or pipeline_name
            key_columns = config.get("pipelines.keys", "") or ""
            scd_type = config.get("pipelines.scd_type", "2") or "2"
            serverless = bool(full.spec.serverless) if full.spec else False
            # Mirror tags and notifications from Databricks so the workflow DB matches
            # the workspace after each successful API mutation (same shape as create path).
            # Empty merged map → pass None so create_or_upsert_from_api carry-forward keeps prior DB tags;
            # Databricks often omits tags on GET after compute changes even when they still apply.
            tags_merged = _tags_from_databricks_get_response(full)
            tags_for_upsert: dict[str, str] | None = tags_merged if tags_merged else None

            if notification_list_override is not None:
                notif_for_upsert: dict[str, list[str]] | None = {
                    "on_success": list(notification_list_override.get("on_success") or []),
                    "on_failure": list(notification_list_override.get("on_failure") or []),
                    "on_start": list(notification_list_override.get("on_start") or []),
                }
            else:
                notif_structured = pipeline_notifications_from_get_spec(
                    full.spec.notifications if full.spec else None,
                )
                # on_start: DLT has no start alert — carry forward from DB so YAML/API start lists aren't wiped
                try:
                    _sync_db_rows = await repo.list_by_pipeline_name(pipeline_name)
                    if _sync_db_rows:
                        _matched_row = next(
                            (
                                r
                                for r in _sync_db_rows
                                if str(r.get("databricks_pipeline_id", "")) == pipeline.pipeline_id
                            ),
                            _sync_db_rows[0],
                        )
                        _sync_current = await repo.get_current(_matched_row[repo.entity_id_col])
                        if _sync_current:
                            _db_notif = _sync_current.get("notification_list") or {}
                            if isinstance(_db_notif, dict) and _db_notif.get("on_start"):
                                notif_structured["on_start"] = _db_notif["on_start"]
                except Exception:
                    pass  # carry-forward best-effort; don't block sync
                # Empty structured dict must not wipe DB: None triggers carry-forward in create_or_upsert_from_api
                notif_for_upsert = notif_structured if any(notif_structured.values()) else None
            cluster_config: Optional[dict] = None
            if not serverless and full.spec and full.spec.clusters:
                for cl in full.spec.clusters:
                    if getattr(cl, "label", None) in ("default", None):
                        cluster_config = {}
                        if getattr(cl, "node_type_id", None):
                            cluster_config["node_type_id"] = cl.node_type_id
                        if getattr(cl, "num_workers", None) is not None:
                            cluster_config["num_workers"] = cl.num_workers
                        if getattr(cl, "autoscale", None):
                            cluster_config["min_workers"] = getattr(cl.autoscale, "min_workers", 1)
                            cluster_config["max_workers"] = getattr(cl.autoscale, "max_workers", 5)
                        break
            # Schedule type: explicit override, else CONTINUOUS from spec, else CRON vs NO_SCHEDULE
            # from pipeline-linked jobs (avoid forcing CRON when no schedule exists).
            schedule_type: Optional[str] = None
            if schedule_type_override is not None:
                schedule_type = schedule_type_override
            elif full.spec:
                if bool(getattr(full.spec, "continuous", False)):
                    schedule_type = "CONTINUOUS"
                else:
                    try:
                        _jobs = list_schedules_sdk(
                            dltshr_workspace_url=workspace_url,
                            pipeline_id=pipeline.pipeline_id,
                        )
                        schedule_type = "CRON" if _jobs else "NO_SCHEDULE"
                    except Exception as _sched_list_err:
                        logger.warning(
                            "Could not list schedules for DB schedule_type inference; defaulting to CRON",
                            pipeline_name=pipeline_name,
                            error=str(_sched_list_err),
                        )
                        schedule_type = "CRON"
            # schedule_type=None only when spec missing → carry forward from DB
            uc_catalog = full.spec.catalog if full.spec else None
            uc_schema = full.spec.target if full.spec else None
            prev_target_table: Optional[str] = None
            try:
                _prev_rows = await repo.list_by_pipeline_name(pipeline_name)
                if _prev_rows:
                    _prev_m = next(
                        (r for r in _prev_rows if str(r.get("databricks_pipeline_id", "")) == pipeline.pipeline_id),
                        _prev_rows[0],
                    )
                    _prev_cur = await repo.get_current(_prev_m[repo.entity_id_col])
                    if _prev_cur:
                        prev_target_table = _prev_cur.get("target_table")
            except Exception:
                pass
            target_for_db = _resolve_target_table_for_db(
                target_table,
                uc_catalog,
                uc_schema,
                pipeline_name,
                prev_target_table=prev_target_table,
            )
            await repo.create_or_upsert_from_api(
                pipeline_name=pipeline_name,
                databricks_pipeline_id=pipeline.pipeline_id,
                source_table=source_table,
                target_table=target_for_db,
                serverless=serverless,
                cluster_config=cluster_config,
                key_columns=key_columns,
                scd_type=scd_type,
                schedule_type=schedule_type,
                tags=tags_for_upsert,
                notification_emails=notif_for_upsert,
                created_by="api",
            )
            logger.info("Synced pipeline state to workflow DB after API update", pipeline_name=pipeline_name)
            return {"synced": True, "error": None}
        except Exception as db_err:
            last_error = str(db_err)
            if attempt < max_attempts:
                logger.warning(
                    "DB sync failed for pipeline (attempt %d/%d), retrying...",
                    attempt,
                    max_attempts,
                    pipeline_name=pipeline_name,
                    error=last_error,
                )
                await asyncio.sleep(1)
            else:
                logger.error(
                    "DB sync failed for pipeline after %d attempts — Databricks and DB may be out of sync",
                    max_attempts,
                    pipeline_name=pipeline_name,
                    error=last_error,
                )

    return {"synced": False, "error": last_error}


async def _sync_pipeline_notifications_to_db(
    request: Request,
    pipeline_name: str,
    workspace_url: str,
    merged_structured: dict[str, list[str]],
    *,
    schedule_type: Optional[str] = None,
) -> dict:
    """Sync notification structure to DB from API merge results (add/remove).

    Structured dicts may include ``on_start`` so ``notification_list`` matches
    schedule job notification configuration.

    Args:
        request: FastAPI request
        pipeline_name: Name of the pipeline
        workspace_url: Databricks workspace URL
        merged_structured: Per-channel email lists from notification add/remove
        schedule_type: When set, stored as ``schedule_type`` on upsert (else carry forward)

    Returns:
        dict: {"synced": True/False, "error": str|None}
    """
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return {"synced": False, "error": "No DB pool configured"}

    import asyncio

    max_attempts = 2
    last_error = None

    for attempt in range(1, max_attempts + 1):
        try:
            from dbrx_api.workflow.db.repository_pipeline import PipelineRepository

            repo = PipelineRepository(request.app.state.domain_db_pool.pool)

            # Find the pipeline in the database
            pipeline_rows = await repo.list_by_pipeline_name(pipeline_name)
            if not pipeline_rows:
                return {"synced": False, "error": f"Pipeline '{pipeline_name}' not found in DB"}

            # Get the current record to update
            pipeline_row = pipeline_rows[0]  # Take the first match
            current_record = await repo.get_current(pipeline_row[repo.entity_id_col])
            if not current_record:
                return {"synced": False, "error": f"No current record found for pipeline '{pipeline_name}'"}

            # Update only the notification_list field with our merged_structured data
            await repo.create_or_upsert_from_api(
                pipeline_name=pipeline_name,
                databricks_pipeline_id=current_record.get("databricks_pipeline_id"),
                source_table=current_record.get("source_table"),
                target_table=current_record.get("target_table"),
                serverless=current_record.get("serverless"),
                cluster_config=current_record.get("cluster_config"),
                key_columns=current_record.get("key_columns"),
                scd_type=current_record.get("scd_type"),
                schedule_type=schedule_type if schedule_type is not None else current_record.get("schedule_type"),
                tags=None,  # Don't update tags, just notifications
                notification_emails=merged_structured,
                created_by="api",
            )

            logger.info(
                "Synced pipeline notifications to workflow DB",
                pipeline_name=pipeline_name,
                notifications=merged_structured,
                schedule_type=schedule_type,
            )
            return {"synced": True, "error": None}

        except Exception as db_err:
            last_error = str(db_err)
            if attempt < max_attempts:
                logger.warning(
                    "DB notification sync failed (attempt %d/%d), retrying...",
                    attempt,
                    max_attempts,
                    pipeline_name=pipeline_name,
                    error=last_error,
                )
                await asyncio.sleep(1)
            else:
                logger.error(
                    "DB notification sync failed after %d attempts",
                    max_attempts,
                    pipeline_name=pipeline_name,
                    error=last_error,
                )

    return {"synced": False, "error": last_error}


def _get_pipeline_with_full_spec(workspace_url: str, pipeline_name: str) -> tuple:
    """
    Helper function to get pipeline and its full spec, avoiding duplication.

    Args:
        workspace_url: Databricks workspace URL
        pipeline_name: Name of the pipeline

    Returns:
        Tuple of (existing_pipeline, full_pipeline, w_client)

    Raises:
        HTTPException: If pipeline not found or cannot retrieve details
    """
    from databricks.sdk import WorkspaceClient
    from dbrx_api.dbrx_auth.token_gen import get_auth_token

    # Check if pipeline exists and get pipeline_id
    existing_pipeline = get_pipeline_by_name_sdk(workspace_url, pipeline_name)
    if not existing_pipeline:
        logger.warning("Pipeline not found", pipeline_name=pipeline_name)
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found: {pipeline_name}",
        )

    # Get full pipeline details including spec
    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)
        full_pipeline = w_client.pipelines.get(pipeline_id=existing_pipeline.pipeline_id)
        return existing_pipeline, full_pipeline, w_client
    except Exception as e:
        logger.error("Failed to get pipeline details", pipeline_name=pipeline_name, error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve pipeline details: {str(e)}",
        )


_DETAIL_SHARE_PACK_MANAGED_NOTIFICATIONS = (
    "This pipeline is managed by a share pack. Change notification recipients by uploading an "
    "updated share pack YAML via the workflow API, not via this endpoint."
)
_DETAIL_SHARE_PACK_MANAGED_CONTINUOUS = (
    "This pipeline is managed by a share pack. Change continuous mode by uploading an updated "
    "share pack YAML via the workflow API, not via this endpoint."
)


async def _require_not_share_pack_pipeline(
    request: Request,
    pipeline_name: str,
    workspace_url: str,
    *,
    operation: Literal["notifications", "continuous"],
) -> None:
    """Raise 409 when the workflow DB marks this pipeline as share-pack managed.

    When no workflow DB is configured, notification routes skip this check (cannot classify).
    Continuous mode requires the DB elsewhere and always runs the check when the pool exists.
    If the pipeline is not in the workspace, the handler's normal 404 path applies (no 409).
    """
    skip_when_no_db = operation == "notifications"
    if skip_when_no_db and not (
        hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None
    ):
        return
    pool = getattr(request.app.state, "domain_db_pool", None)
    if pool is None:
        return
    workspace_pl = get_pipeline_by_name_sdk(workspace_url, pipeline_name)
    if workspace_pl is None:
        return
    repo = PipelineRepository(pool.pool)
    if await repo.is_share_pack_managed(pipeline_name, workspace_pl.pipeline_id):
        detail = (
            _DETAIL_SHARE_PACK_MANAGED_NOTIFICATIONS
            if operation == "notifications"
            else _DETAIL_SHARE_PACK_MANAGED_CONTINUOUS
        )
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=detail)


@ROUTER_DBRX_PIPELINES.get(
    "/pipelines/{pipeline_name}",
    summary="Get DLT pipeline by name",
    responses={
        status.HTTP_200_OK: {"description": "GetPipelineResponse body"},
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {
                "application/json": {"example": {"detail": "Pipeline not found: my-pipeline"}},
            },
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Invalid pipeline name",
            "content": {
                "application/json": {"example": {"detail": "Pipeline name cannot have leading or trailing spaces"}}
            },
        },
    },
)
async def get_pipeline_by_name(
    request: Request,
    response: Response,
    pipeline_name: str = Path(..., min_length=1, description="Name of the pipeline (cannot be empty)"),
    workspace_url: str = Depends(get_workspace_url),
) -> GetPipelineResponse:
    """
    Retrieve a DLT pipeline by its exact name.

    Looks up the pipeline in the target Databricks workspace and returns the full
    ``GetPipelineResponse`` object — including spec, current state, libraries, tags,
    cluster settings, notifications, and recent update history.

    **Headers required:**
    - ``X-Workspace-URL``: Target Databricks workspace (e.g. ``https://adb-123.azuredatabricks.net``)
    - ``Ocp-Apim-Subscription-Key``: APIM subscription key

    **Response fields of interest:**
    - ``pipeline_id`` — UUID assigned by Databricks
    - ``name`` — display name
    - ``state`` — ``IDLE``, ``RUNNING``, ``STARTING``, ``STOPPING``, or ``DELETED``
    - ``spec.configuration`` — the ``pipelines.*`` key-value map
    - ``spec.notifications`` — email alert configuration (``on_success``, ``on_failure``)
    - ``spec.tags`` — key-value tags
    - ``latest_updates`` — most recent pipeline runs with timestamps and states

    **Example request:**
    ```
    GET /api/pipelines/my_scd2_pipeline
    X-Workspace-URL: https://adb-123456.azuredatabricks.net
    ```

    **Example success response (200):**
    ```json
    {
      "pipeline_id": "01234567-89ab-cdef-0123-456789abcdef",
      "name": "my_scd2_pipeline",
      "state": "IDLE",
      "spec": {
        "configuration": {
          "pipelines.source_table": "catalog.bronze.orders",
          "pipelines.keys": "order_id",
          "pipelines.target_table": "orders_scd2",
          "pipelines.scd_type": "2"
        },
        "catalog": "ext_catalog",
        "target": "ext_schema"
      }
    }
    ```
    """
    # Validate no leading or trailing spaces
    if pipeline_name != pipeline_name.strip():
        logger.warning(
            "Pipeline name has leading or trailing spaces",
            pipeline_name=pipeline_name,
            stripped=pipeline_name.strip(),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot have leading or trailing spaces",
        )

    # Additional validation for whitespace-only strings
    if not pipeline_name.strip():
        logger.warning("Pipeline name contains only whitespace")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot contain only whitespace",
        )

    logger.info(
        "Getting pipeline by name",
        pipeline_name=pipeline_name,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )
    pipeline = get_pipeline_by_name_sdk(workspace_url, pipeline_name)

    if pipeline is None:
        logger.warning("Pipeline not found", pipeline_name=pipeline_name)
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found: {pipeline_name}",
        )

    if pipeline:
        response.status_code = status.HTTP_200_OK

    logger.info("Pipeline retrieved successfully", pipeline_name=pipeline_name, pipeline_id=pipeline.pipeline_id)
    return pipeline


@ROUTER_DBRX_PIPELINES.get(
    "/pipelines",
    summary="List DLT pipelines",
    responses={
        status.HTTP_200_OK: {
            "description": "Message + Pipeline list, or empty-detail JSON",
            "content": {
                "application/json": {
                    "examples": {
                        "with_rows": {
                            "summary": "Has pipelines",
                            "value": {
                                "Message": "Fetched 1 pipelines!",
                                "Pipeline": [
                                    {
                                        "pipeline_id": "01234567-89ab-cdef-0123-456789abcdef",
                                        "name": "my_scd2_pipeline",
                                        "state": "IDLE",
                                    }
                                ],
                            },
                        },
                        "empty": {
                            "summary": "No match",
                            "value": {"detail": "No pipelines found for search criteria."},
                        },
                    }
                }
            },
        }
    },
)
async def list_pipelines_all(
    request: Request,
    response: Response,
    query_params: GetPipelinesQueryParams = Depends(),
    workspace_url: str = Depends(get_workspace_url),
):
    """
    List all DLT pipelines in the workspace, with optional search filtering.

    Returns an array of pipeline summaries from the Databricks workspace.
    Use ``search_string`` to filter by name pattern and ``page_size`` to cap results.

    **Query parameters:**
    - ``search_string`` (optional) — filter expression for pipeline names
      (e.g. ``"scd2"`` returns only pipelines whose name contains "scd2")
    - ``page_size`` (optional, default ``100``) — max pipelines returned (min 1)

    **Example request:**
    ```
    GET /api/pipelines?search_string=citibike&page_size=10
    ```

    **Example success response (200):**
    ```json
    {
      "Message": "Fetched 3 pipelines!",
      "Pipeline": [
        {
          "pipeline_id": "aaa-bbb-ccc",
          "name": "citibike_scd2_pipeline",
          "state": "IDLE"
        },
        {
          "pipeline_id": "ddd-eee-fff",
          "name": "citibike_scd1_pipeline",
          "state": "RUNNING"
        }
      ]
    }
    ```

    **Empty result (200):**
    ```json
    {"detail": "No pipelines found for search criteria."}
    ```
    """
    logger.info(
        "Listing pipelines",
        page_size=query_params.page_size,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    if query_params.search_string:
        pipelines = list_pipelines_with_search_criteria_sdk(
            dltshr_workspace_url=workspace_url,
            max_results=query_params.page_size,
            filter_expr=query_params.search_string,
        )
    else:
        pipelines = list_pipelines_sdk(dltshr_workspace_url=workspace_url, max_results=query_params.page_size)

    if len(pipelines) == 0:
        logger.info("No pipelines found")
        return JSONResponse(
            status_code=status.HTTP_200_OK, content={"detail": "No pipelines found for search criteria."}
        )

    response.status_code = status.HTTP_200_OK
    message = f"Fetched {len(pipelines)} pipelines!"
    logger.info("Pipelines retrieved successfully", count=len(pipelines))
    return {"Message": message, "Pipeline": pipelines}


@ROUTER_DBRX_PIPELINES.post(
    "/pipelines/{pipeline_name}",
    summary="Create DLT pipeline",
    responses={
        status.HTTP_201_CREATED: {
            "description": "Databricks create response (serialized CreatePipelineResponse)",
            "content": {
                "application/json": {
                    "example": {
                        "pipeline_id": "01234567-89ab-cdef-0123-456789abcdef",
                        "name": "my_scd2_pipeline",
                        "state": "IDLE",
                    }
                }
            },
        },
        status.HTTP_409_CONFLICT: {
            "description": "Name or target already in use",
            "content": {
                "application/json": {
                    "examples": {
                        "exists": {
                            "summary": "Duplicate name",
                            "value": {"detail": "Pipeline already exists: my_scd2_pipeline"},
                        },
                        "target": {
                            "summary": "Target collision",
                            "value": {
                                "detail": (
                                    "A pipeline already exists for target asset 'ext.ext_schema.t': "
                                    "'other_pl'. Use a different target_table or delete the existing pipeline."
                                )
                            },
                        },
                    }
                }
            },
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Invalid pipeline name",
            "content": {
                "application/json": {"example": {"detail": "Pipeline name cannot have leading or trailing spaces"}}
            },
        },
        status.HTTP_422_UNPROCESSABLE_CONTENT: {
            "description": "Validation error",
            "content": {
                "application/json": {
                    "example": {
                        "detail": [
                            {
                                "loc": ["body", "configuration", "pipelines.source_table"],
                                "msg": "Field required",
                                "type": "missing",
                            }
                        ]
                    }
                }
            },
        },
    },
)
async def create_dlt_pipeline(
    request: Request,
    response: Response,
    create_request: CreatePipelineRequest,
    pipeline_name: str = Path(..., min_length=1, description="Name of the pipeline (cannot be empty)"),
    workspace_url: str = Depends(get_workspace_url),
) -> Union[CreatePipelineResponse, GetPipelineResponse]:
    """
    Create a new DLT pipeline for SCD Type 1 or Type 2 change-data-capture.

    Provisions a Databricks Delta Live Tables pipeline that reads from a source table
    (with CDF enabled) and writes to a target table in a Unity Catalog schema.

    **Required body fields:**

    | Field | Description | Example |
    |-------|-------------|---------|
    | ``target_catalog_name`` | UC catalog that owns the target | ``"dltshr_prod"`` |
    | ``target_schema_name`` | Schema inside that catalog | ``"02_silver"`` |
    | ``configuration.pipelines.source_table`` | Fully-qualified source (catalog.schema.table) | ``"dltshr_prod.01_bronze.orders"`` |
    | ``configuration.pipelines.keys`` | Primary key column(s), comma-separated | ``"order_id"`` or ``"id,ts"`` |
    | ``configuration.pipelines.target_table`` | Target table **name only** (no catalog/schema) | ``"orders_scd2"`` |
    | ``configuration.pipelines.scd_type`` | ``"1"`` (upsert) or ``"2"`` (full history) | ``"2"`` |

    **Optional body fields:**

    | Field | Default | Description |
    |-------|---------|-------------|
    | ``notifications_list`` | ``[]`` | Emails / AD groups to alert |
    | ``notification_type`` | ``["on_success","on_failure","on_start"]`` | Which events to alert on |
    | ``tags`` | ``{}`` | Key-value tags for cost-tracking / filtering |
    | ``serverless`` | ``true`` | Use serverless compute |
    | ``continuous`` | ``false`` | Streaming mode (serverless only) |
    | ``cluster_config`` | auto-defaults | Node type + autoscale (only when ``serverless=false``) |

    **Example request — serverless SCD2 pipeline with notifications:**
    ```json
    {
      "target_catalog_name": "dltshr_prod",
      "target_schema_name": "02_silver",
      "configuration": {
        "pipelines.source_table": "dltshr_prod.01_bronze.jc_citibike_01",
        "pipelines.keys": "ride_id",
        "pipelines.target_table": "jc_citibike_01_type2",
        "pipelines.scd_type": "2"
      },
      "notifications_list": ["admin@company.com", "data-engineering-team"],
      "notification_type": ["on_failure", "on_success"],
      "tags": {"env": "prod", "team": "data-engineering"},
      "serverless": true
    }
    ```

    **Example request — cluster-based SCD1 pipeline:**
    ```json
    {
      "target_catalog_name": "dltshr_prod",
      "target_schema_name": "02_silver",
      "configuration": {
        "pipelines.source_table": "dltshr_prod.01_bronze.orders",
        "pipelines.keys": "order_id",
        "pipelines.target_table": "orders_scd1",
        "pipelines.scd_type": "1"
      },
      "serverless": false,
      "cluster_config": {
        "node_type_id": "Standard_D4s_v3",
        "autoscale": {"min_workers": 2, "max_workers": 10, "mode": "ENHANCED"}
      }
    }
    ```

    **Behaviour notes:**
    - If a pipeline with the same name already exists → **409 Conflict**.
    - If the workflow DB is configured and another pipeline already writes to the
      same ``target_table`` FQN → **409 Conflict** (target collision).
    - The initial row is written to ``deltashare.pipelines`` when the workflow DB is
      available; if that write fails the Databricks pipeline still exists and the
      response carries ``X-DB-Sync-Status: failed``.
    """
    # Validate no leading or trailing spaces
    if pipeline_name != pipeline_name.strip():
        logger.warning(
            "Pipeline name has leading or trailing spaces",
            pipeline_name=pipeline_name,
            stripped=pipeline_name.strip(),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot have leading or trailing spaces",
        )

    # Additional validation for whitespace-only strings
    if not pipeline_name.strip():
        logger.warning("Pipeline name contains only whitespace")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot contain only whitespace",
        )

    # Extract configuration as dict with aliases (pipelines.* keys)
    configuration_dict = create_request.configuration.model_dump(by_alias=True)

    logger.info(
        "Creating DLT pipeline",
        pipeline_name=pipeline_name,
        target_catalog_name=create_request.target_catalog_name,
        target_schema_name=create_request.target_schema_name,
        configuration=configuration_dict,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Check if pipeline already exists
    existing_pipeline = get_pipeline_by_name_sdk(workspace_url, pipeline_name)
    if existing_pipeline:
        logger.warning("Pipeline already exists", pipeline_name=pipeline_name)
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Pipeline already exists: {pipeline_name}",
        )

    # Check for target asset collision in DB
    target_table = configuration_dict.get("pipelines.target_table")
    if target_table and hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            from dbrx_api.workflow.db.repository_pipeline import PipelineRepository

            _repo = PipelineRepository(request.app.state.domain_db_pool.pool)
            _target_for_collision = _resolve_target_table_for_db(
                target_table,
                create_request.target_catalog_name,
                create_request.target_schema_name,
                pipeline_name,
            )
            _existing_by_target = await _repo.list_by_target_table(_target_for_collision)
            if _existing_by_target:
                _existing_name = _existing_by_target[0].get("pipeline_name", "unknown")
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=(
                        f"A pipeline already exists for target asset '{_target_for_collision}': "
                        f"'{_existing_name}'. Use a different target_table or delete the existing pipeline."
                    ),
                )
        except HTTPException:
            raise
        except Exception as _check_err:
            logger.debug(f"Target collision check skipped: {_check_err}")

    # Dispatch to serverless or cluster SDK based on request
    if create_request.serverless:
        logger.info("Creating serverless pipeline", pipeline_name=pipeline_name, continuous=create_request.continuous)
        pipeline = create_pipeline_serverless_sdk(
            dltshr_workspace_url=workspace_url,
            pipeline_name=pipeline_name,
            target_catalog_name=create_request.target_catalog_name,
            target_schema_name=create_request.target_schema_name,
            configuration=configuration_dict,
            notifications_list=create_request.notifications_list,
            tags=create_request.tags,
            serverless=True,
            continuous=create_request.continuous,
            notification_types=create_request.notification_type,
        )
    else:
        cluster_config_dict = create_request.cluster_config.model_dump() if create_request.cluster_config else None
        logger.info(
            "Creating pipeline with cluster",
            pipeline_name=pipeline_name,
            cluster_config=cluster_config_dict,
        )
        pipeline = create_pipeline_cluster_sdk(
            dltshr_workspace_url=workspace_url,
            pipeline_name=pipeline_name,
            target_catalog_name=create_request.target_catalog_name,
            target_schema_name=create_request.target_schema_name,
            configuration=configuration_dict,
            notifications_list=create_request.notifications_list,
            tags=create_request.tags,
            cluster_config=cluster_config_dict,
            notification_types=create_request.notification_type,
        )

    if isinstance(pipeline, str):
        logger.error("Failed to create pipeline", pipeline_name=pipeline_name, error=pipeline)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=pipeline,
        )

    response.status_code = status.HTTP_201_CREATED
    logger.info("Pipeline created successfully", pipeline_name=pipeline_name, pipeline_id=pipeline.pipeline_id)
    # On creation, pass tags and notifications from the request directly — _sync_pipeline_to_db
    # omits these (for carry-forward on updates), but on first create there's no DB record to carry from.
    if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            from dbrx_api.workflow.db.repository_pipeline import PipelineRepository

            repo = PipelineRepository(request.app.state.domain_db_pool.pool)
            config = create_request.configuration.model_dump(by_alias=True)
            _source = config.get("pipelines.source_table", pipeline_name) or pipeline_name
            _target = _resolve_target_table_for_db(
                config.get("pipelines.target_table", pipeline_name) or pipeline_name,
                create_request.target_catalog_name,
                create_request.target_schema_name,
                pipeline_name,
            )
            _keys = config.get("pipelines.keys", "") or ""
            _scd = config.get("pipelines.scd_type", "2") or "2"
            _cluster = create_request.cluster_config.model_dump() if create_request.cluster_config else None
            _schedule_type = "CONTINUOUS" if create_request.continuous else "NO_SCHEDULE"
            await repo.create_or_upsert_from_api(
                pipeline_name=pipeline_name,
                databricks_pipeline_id=pipeline.pipeline_id,
                source_table=_source,
                target_table=_target,
                serverless=create_request.serverless,
                cluster_config=_cluster,
                key_columns=_keys,
                scd_type=_scd,
                schedule_type=_schedule_type,
                tags=create_request.tags or {},
                notification_emails=(
                    pipeline_notification_emails_by_channel(
                        list(create_request.notifications_list),
                        create_request.notification_type,
                    )
                    if create_request.notifications_list
                    else {}
                ),
                created_by="api",
            )
            logger.info("Logged pipeline to workflow DB", pipeline_name=pipeline_name)
        except Exception as db_err:
            logger.warning(
                "Failed to log pipeline to workflow DB (Databricks create succeeded)",
                pipeline_name=pipeline_name,
                error=str(db_err),
            )
            response.headers["X-DB-Sync-Status"] = "failed"
    return pipeline


@ROUTER_DBRX_PIPELINES.delete(
    "/pipelines/{pipeline_name}",
    summary="Delete DLT pipeline",
    responses={
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {
                "application/json": {"example": {"detail": "Pipeline not found: my-pipeline"}},
            },
        },
        status.HTTP_200_OK: {
            "description": "Pipeline deleted successfully",
            "content": {
                "application/json": {
                    "example": {"message": "Pipeline 'my-pipeline' deleted successfully from Databricks"}
                }
            },
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Invalid pipeline name",
            "content": {
                "application/json": {"example": {"detail": "Pipeline name cannot have leading or trailing spaces"}}
            },
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied to delete pipeline",
            "content": {
                "application/json": {
                    "example": {"detail": "Permission denied to delete pipeline as user is not the owner"}
                }
            },
        },
        status.HTTP_409_CONFLICT: {
            "description": "Domain DB / share model preflight, drift, or cross-share protection — use share pack YAML",
            "content": {
                "application/json": {
                    "example": {
                        "detail": (
                            "Pipeline 'my-pipeline' is part of more than one share hence use the share pack YAML "
                            "workflow (DELETE or UPDATE strategy) instead of this API endpoint."
                        )
                    }
                }
            },
        },
    },
)
async def delete_pipeline_by_name(
    request: Request,
    response: Response,
    pipeline_name: str = Path(..., min_length=1, description="Name of the pipeline (cannot be empty)"),
    workspace_url: str = Depends(get_workspace_url),
):
    """
    Delete a DLT pipeline by name.

    Requires the **workflow domain database**. The pipeline must have **exactly one**
    active row in ``deltashare.pipelines`` with a non-null ``share_id`` and a 3-tier
    ``target_table``. Duplicate targets are prevented at provisioning time; if the row
    is ambiguous or invalid, **409** instructs you to use the **share pack YAML**
    workflow instead.

    Resolves the Databricks pipeline first. If **cross-share protected** (another active
    data-model row shares the same ``databricks_pipeline_id``), returns **409** and
    performs **no** mutations — use share pack YAML to revoke targets / reconcile shares.

    On success: revokes the target from the Delta Share, updates ``share_assets`` in the
    data model, deletes the Unity Catalog target table (best-effort), deletes the DLT
    pipeline in Databricks, then SCD2-soft-deletes the pipeline row.
    """
    # Validate no leading or trailing spaces
    if pipeline_name != pipeline_name.strip():
        logger.warning(
            "Pipeline name has leading or trailing spaces",
            pipeline_name=pipeline_name,
            stripped=pipeline_name.strip(),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot have leading or trailing spaces",
        )

    # Additional validation for whitespace-only strings
    if not pipeline_name.strip():
        logger.warning("Pipeline name contains only whitespace")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot contain only whitespace",
        )

    logger.info(
        "Deleting pipeline",
        pipeline_name=pipeline_name,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    if not hasattr(request.app.state, "domain_db_pool") or request.app.state.domain_db_pool is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=_pipeline_delete_requires_domain_db_message(),
        )

    pool = request.app.state.domain_db_pool.pool
    db_row, target_fqn = await _preflight_pipeline_delete_domain_checks(pool, pipeline_name)

    share_repo = ShareRepository(pool)
    share_id = _as_uuid(db_row["share_id"])
    share_current = await share_repo.get_current(share_id)
    if not share_current or share_current.get("is_deleted"):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=_pipeline_delete_blocked_message(
                f"Share record for share_id {share_id} was not found or is deleted in the data model."
            ),
        )
    share_name_str = str(share_current.get("share_name") or "").strip()
    if not share_name_str:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=_pipeline_delete_blocked_message("Linked share has no share_name in the data model."),
        )

    existing_pipeline = get_pipeline_by_name_sdk(workspace_url, pipeline_name)
    if not existing_pipeline:
        logger.warning("Pipeline not found for deletion", pipeline_name=pipeline_name)
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found: {pipeline_name}",
        )

    pipeline_id = str(existing_pipeline.pipeline_id)
    logger.info("Found pipeline for deletion", pipeline_name=pipeline_name, pipeline_id=pipeline_id)

    db_dbrx_raw = str(db_row.get("databricks_pipeline_id") or "").strip()
    if db_dbrx_raw and db_dbrx_raw != pipeline_id:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=_pipeline_delete_blocked_message(
                "The data-model databricks_pipeline_id does not match the Databricks pipeline id for this name."
            ),
        )

    pipeline_repo = PipelineRepository(pool)
    try:
        sibling_rows = await pipeline_repo.list_by_databricks_pipeline_id(pipeline_id, include_deleted=False)
    except Exception as list_err:
        logger.warning(
            "Cross-share preflight failed; refusing delete for safety",
            pipeline_name=pipeline_name,
            error=str(list_err),
        )
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=_pipeline_delete_blocked_message(
                "Could not verify cross-share protection for this pipeline in the data model."
            ),
        ) from list_err

    current_row_pk = _as_uuid(db_row["pipeline_id"])
    other_active = [r for r in sibling_rows if _as_uuid(r.get("pipeline_id")) != current_row_pk]
    if other_active:
        logger.info(
            "Pipeline delete blocked — cross-share protection",
            pipeline_name=pipeline_name,
            pipeline_id=pipeline_id,
            other_row_count=len(other_active),
        )
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=_pipeline_delete_multi_share_workflow_message(pipeline_name),
        )

    revoke_payload = _classify_assets_for_revoke([target_fqn], share_name_str, workspace_url)
    revoke_result = revoke_data_object_from_share(
        dltshr_workspace_url=workspace_url,
        share_name=share_name_str,
        objects_to_revoke=revoke_payload,
    )
    if isinstance(revoke_result, str):
        logger.warning(
            "Revoke target from share failed before pipeline delete",
            pipeline_name=pipeline_name,
            share_name=share_name_str,
            target=target_fqn,
            error=revoke_result,
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Failed to revoke target from Delta Share before deleting pipeline: {revoke_result}",
        )

    share_db_ok = False
    last_share_db_err: Optional[str] = None
    for attempt in range(1, 3):
        try:
            share_db_ok = await share_repo.remove_share_asset_fqn_case_insensitive(
                share_id,
                target_fqn,
                created_by="api",
                change_reason="Pipeline API delete removed target from share_assets",
            )
            if share_db_ok:
                break
        except Exception as db_err:
            last_share_db_err = str(db_err)
            if attempt < 2:
                await asyncio.sleep(0.05)
    if not share_db_ok:
        response.headers["X-DB-Sync-Status"] = "failed"
        logger.error(
            "Failed to update share_assets after revoke (aborting before UC / pipeline delete)",
            pipeline_name=pipeline_name,
            share_id=str(share_id),
            target=target_fqn,
            error=last_share_db_err,
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Revoked target from Delta Share but failed to update the share in the data model.",
        )

    _target_uc = (target_fqn or "").strip()
    if _target_uc and len(_dot_parts(_target_uc)) >= 3:
        try:
            session_token = get_auth_token(datetime.now(timezone.utc))[0]
            w_client = WorkspaceClient(host=workspace_url, token=session_token)
            w_client.tables.delete(full_name=_target_uc)
            logger.info(
                "Deleted Unity Catalog target after share revoke",
                pipeline_name=pipeline_name,
                target=_target_uc,
            )
        except Exception as uc_err:
            logger.warning(
                "Failed to delete Unity Catalog target (continuing with DLT pipeline delete)",
                pipeline_name=pipeline_name,
                target=_target_uc,
                error=str(uc_err),
            )
    else:
        logger.warning(
            "Skipping UC tables.delete — target_table is not a 3-tier FQN",
            pipeline_name=pipeline_name,
            target=target_fqn,
        )

    delete_result = delete_pipeline_sdk(workspace_url, pipeline_id)

    # Handle the result
    if delete_result is None:
        # Success
        response.status_code = status.HTTP_200_OK
        logger.info("Pipeline deleted successfully", pipeline_name=pipeline_name, pipeline_id=pipeline_id)
        try:
            await pipeline_repo.soft_delete(
                _as_uuid(db_row["pipeline_id"]),
                deleted_by="api",
                deletion_reason="Deleted via API (delete pipeline by name)",
                request_source="api",
            )
            logger.info(
                "Soft-deleted pipeline record in data model",
                pipeline_name=pipeline_name,
                pipeline_id=str(db_row["pipeline_id"]),
            )
        except Exception as db_err:
            logger.warning(
                "Failed to soft-delete pipeline in data model (Databricks delete succeeded)",
                pipeline_name=pipeline_name,
                error=str(db_err),
            )
            response.headers["X-DB-Sync-Status"] = "failed"
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={"message": f"Pipeline '{pipeline_name}' deleted successfully"},
        )
    elif "not an owner" in delete_result.lower() or "permission denied" in delete_result.lower():
        # Permission error
        logger.warning(
            "Permission denied to delete pipeline",
            pipeline_name=pipeline_name,
            pipeline_id=pipeline_id,
            error=delete_result,
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Permission denied to delete pipeline: {delete_result}",
        )
    elif "not found" in delete_result.lower():
        # Not found (shouldn't happen since we check above, but handle anyway)
        logger.warning(
            "Pipeline not found during deletion",
            pipeline_name=pipeline_name,
            pipeline_id=pipeline_id,
            error=delete_result,
        )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=delete_result,
        )
    else:
        # Other error
        logger.error(
            "Failed to delete pipeline", pipeline_name=pipeline_name, pipeline_id=pipeline_id, error=delete_result
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Failed to delete pipeline: {delete_result}",
        )


@ROUTER_DBRX_PIPELINES.put(
    "/pipelines/{pipeline_name}/configuration",
    summary="Update pipeline keys or target table",
    responses={
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {
                "application/json": {"example": {"detail": "Pipeline not found: my-pipeline"}},
            },
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Configuration update failed or no fields provided",
            "content": {
                "application/json": {"example": {"detail": "At least one configuration field must be provided"}}
            },
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied to update pipeline as user is not the owner",
            "content": {
                "application/json": {
                    "example": {"detail": "Permission denied to update pipeline as user is not the owner"}
                }
            },
        },
        status.HTTP_409_CONFLICT: {
            "description": "Target FQN already managed by another pipeline or a job",
            "content": {
                "application/json": {
                    "example": {
                        "detail": (
                            "Target 'ext.ext_schema.my_table' is already managed by pipeline(s): other_pl. "
                            "Choose a different pipelines.target_table."
                        )
                    }
                }
            },
        },
        status.HTTP_200_OK: {
            "description": "JSON body with message and fields_updated, or SDK update object",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Pipeline 'my-pipeline' configuration updated successfully",
                        "fields_updated": ["pipelines.keys", "pipelines.target_table"],
                    }
                }
            },
        },
        status.HTTP_422_UNPROCESSABLE_CONTENT: {
            "description": "Validation error",
            "content": {
                "application/json": {
                    "example": {
                        "detail": [
                            {
                                "loc": ["body", "pipelines.target_table"],
                                "msg": "Value error, target_table 'table-name' contains invalid characters",
                                "type": "value_error",
                            }
                        ]
                    }
                }
            },
        },
    },
)
async def update_pipeline_parameters(
    request: Request,
    response: Response,
    parameter_config: UpdatePipelineConfigurationModel,
    pipeline_name: str = Path(..., min_length=1, description="Name of the pipeline (cannot be empty)"),
    workspace_url: str = Depends(get_workspace_url),
):
    """
    Update DLT pipeline configuration (partial update — keys and/or target_table only).

    Merges the provided fields into the existing configuration while keeping
    ``source_table`` and ``scd_type`` immutable. At least one of the two
    updatable fields must be present in the body.

    **Updatable fields:**

    | Body key | What it changes | Example |
    |----------|----------------|---------|
    | ``pipelines.keys`` | Primary-key column(s) | ``"ride_id,trip_id"`` |
    | ``pipelines.target_table`` | Target table name (no catalog/schema) | ``"orders_v2"`` |

    **Auto-set fields** (always overwritten regardless of body):
    - ``pipelines.sequence_by`` → ``"_commit_version"``
    - ``pipelines.delete_expr`` → ``"_change_type = 'delete'"``

    **Immutable fields** (cannot be changed after pipeline creation):
    - ``pipelines.source_table``
    - ``pipelines.scd_type``

    **Key validation:** When updating ``pipelines.keys``, the API reads the source
    table's columns from Databricks and validates every key exists (case-insensitive).
    Invalid keys cause a **400** with a list of the offending column names.

    **Target collision check:** When ``pipelines.target_table`` is present and the
    workflow DB is configured, the API resolves the full 3-tier FQN
    (``spec.catalog.spec.target.new_table``) and checks for conflicts with other
    active pipelines or jobs → **409 Conflict** if a collision is found.

    **Example — update keys only:**
    ```json
    {"pipelines.keys": "order_id,updated_at"}
    ```

    **Example — update target table only:**
    ```json
    {"pipelines.target_table": "orders_v2"}
    ```

    **Example — update both:**
    ```json
    {
      "pipelines.keys": "order_id,updated_at",
      "pipelines.target_table": "orders_v2"
    }
    ```
    """
    # Validate no leading or trailing spaces
    if pipeline_name != pipeline_name.strip():
        logger.warning(
            "Pipeline name has leading or trailing spaces",
            pipeline_name=pipeline_name,
            stripped=pipeline_name.strip(),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot have leading or trailing spaces",
        )

    # Additional validation for whitespace-only strings
    if not pipeline_name.strip():
        logger.warning("Pipeline name contains only whitespace")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot contain only whitespace",
        )

    # Extract new configuration fields (exclude None values)
    new_config_dict = parameter_config.model_dump(by_alias=True, exclude_none=True)

    logger.info(
        "Updating pipeline configuration",
        pipeline_name=pipeline_name,
        new_configuration=new_config_dict,
        fields_to_update=list(new_config_dict.keys()),
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Get pipeline with full spec (handles existence check and error handling)
    existing_pipeline, full_pipeline, w_client = _get_pipeline_with_full_spec(workspace_url, pipeline_name)

    # Merge with existing configuration to avoid UC -> HMS conversion issues
    # Start with existing configuration if available
    merged_config = (
        dict(full_pipeline.spec.configuration) if full_pipeline.spec and full_pipeline.spec.configuration else {}
    )

    # Update with new values
    merged_config.update(new_config_dict)

    # Validate keys if they are being updated
    if "pipelines.keys" in new_config_dict:
        # Get source table from existing configuration
        existing_config = (
            dict(full_pipeline.spec.configuration) if full_pipeline.spec and full_pipeline.spec.configuration else {}
        )
        source_table = existing_config.get("pipelines.source_table")

        if not source_table:
            logger.error(
                "Cannot validate keys: source table not found in existing configuration",
                pipeline_name=pipeline_name,
            )
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Cannot validate keys: source table not found in pipeline configuration",
            )

        new_keys = new_config_dict["pipelines.keys"]

        logger.info(
            "Validating new keys against source table",
            pipeline_name=pipeline_name,
            source_table=source_table,
            new_keys=new_keys,
        )

        # Import the validation function
        from dbrx_api.jobs.dbrx_pipelines import validate_pipeline_keys

        # Validate the new keys
        keys_validation = validate_pipeline_keys(
            w_client=w_client,
            source_table=source_table,
            keys=new_keys,
        )

        if not keys_validation["success"]:
            logger.error(
                "Pipeline keys validation failed",
                pipeline_name=pipeline_name,
                source_table=source_table,
                keys=new_keys,
                invalid_keys=keys_validation["invalid_keys"],
                error=keys_validation["message"],
            )
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=keys_validation["message"],
            )

        logger.info(
            "Pipeline keys validation passed",
            pipeline_name=pipeline_name,
            source_table=source_table,
            valid_keys=keys_validation["valid_keys"],
        )

    if "pipelines.target_table" in new_config_dict:
        from dbrx_api.jobs.dbrx_pipelines import UnresolvedPipelineTargetFqnError
        from dbrx_api.jobs.dbrx_pipelines import build_uc_pipeline_target_fqn
        from dbrx_api.workflow.db.repository_job import JobRepository
        from dbrx_api.workflow.db.repository_pipeline import PipelineRepository

        try:
            _spec_cat = full_pipeline.spec.catalog if full_pipeline.spec else None
            _spec_sch = full_pipeline.spec.target if full_pipeline.spec else None
            canonical_fqn = build_uc_pipeline_target_fqn(
                _spec_cat,
                _spec_sch,
                new_config_dict["pipelines.target_table"],
            )
        except UnresolvedPipelineTargetFqnError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc

        if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
            try:
                _pool = request.app.state.domain_db_pool.pool
                _pipe_repo = PipelineRepository(_pool)
                _job_repo = JobRepository(_pool)
                _by_target = await _pipe_repo.list_by_target_table(canonical_fqn, include_deleted=False)
                _other_names = sorted(
                    {
                        str(r.get("pipeline_name") or "").strip()
                        for r in _by_target
                        if str(r.get("pipeline_name") or "").strip() != pipeline_name
                    }
                )
                if _other_names:
                    _names_joined = ", ".join(_other_names)
                    raise HTTPException(
                        status_code=status.HTTP_409_CONFLICT,
                        detail=(
                            f"Target '{canonical_fqn}' is already managed by pipeline(s): {_names_joined}. "
                            "Choose a different pipelines.target_table."
                        ),
                    )
                _job_rows = await _job_repo.list_by_target_asset(canonical_fqn, include_deleted=False)
                if _job_rows:
                    _job_names = sorted({str(r.get("job_name") or "?").strip() for r in _job_rows})
                    _jobs_joined = ", ".join(_job_names)
                    raise HTTPException(
                        status_code=status.HTTP_409_CONFLICT,
                        detail=(
                            f"Target '{canonical_fqn}' is already managed by job(s): {_jobs_joined}. "
                            "A pipeline and job cannot write to the same target."
                        ),
                    )
            except HTTPException:
                raise
            except Exception as check_err:
                logger.debug("Target FQN collision check skipped: {}", check_err)
        else:
            logger.debug(
                "Skipping target FQN collision check (no domain_db_pool) for "
                "pipelines.target_table update on pipeline '{}'",
                pipeline_name,
            )

    # Extract required fields from existing pipeline to preserve pipeline type and settings
    catalog = full_pipeline.spec.catalog if full_pipeline.spec else None
    target = full_pipeline.spec.target if full_pipeline.spec else None
    libraries = full_pipeline.spec.libraries if full_pipeline.spec and full_pipeline.spec.libraries else None
    storage = full_pipeline.spec.storage if full_pipeline.spec else None
    serverless = full_pipeline.spec.serverless if full_pipeline.spec else None
    development = full_pipeline.spec.development if full_pipeline.spec else None
    # Preserve existing notifications, tags, and clusters (Databricks PUT is full replacement)
    existing_notifications = (
        list(full_pipeline.spec.notifications) if full_pipeline.spec and full_pipeline.spec.notifications else None
    )
    existing_notifications = await _pipeline_notifications_from_spec_or_db(
        request,
        pipeline_name,
        existing_notifications,
    )
    existing_tags = dict(full_pipeline.spec.tags) if full_pipeline.spec and full_pipeline.spec.tags else None
    existing_clusters = (
        list(full_pipeline.spec.clusters) if full_pipeline.spec and full_pipeline.spec.clusters else None
    )

    logger.info(
        "Merged configuration",
        pipeline_name=pipeline_name,
        pipeline_id=existing_pipeline.pipeline_id,
        catalog=catalog,
        target=target,
        libraries_count=len(libraries) if libraries else 0,
        storage=storage,
        serverless=serverless,
        development=development,
        existing_config=(
            dict(full_pipeline.spec.configuration) if full_pipeline.spec and full_pipeline.spec.configuration else {}
        ),
        merged_config=merged_config,
    )

    # Update the pipeline configuration with all preserved settings
    update_result = update_pipeline_configuration_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_id=existing_pipeline.pipeline_id,
        pipeline_name=pipeline_name,
        configuration=merged_config,
        catalog=catalog,
        target=target,
        libraries=libraries,
        storage=storage,
        serverless=serverless,
        development=development,
        notifications=existing_notifications,
        tags=existing_tags,
        clusters=existing_clusters,
    )

    # Handle the result
    if update_result is None or (hasattr(update_result, "pipeline_id") and update_result.pipeline_id):
        # Success
        response.status_code = status.HTTP_200_OK
        updated_fields = [
            k for k in new_config_dict.keys() if k not in ["pipelines.sequence_by", "pipelines.delete_expr"]
        ]
        logger.info(
            "Pipeline configuration updated successfully", pipeline_name=pipeline_name, fields_updated=updated_fields
        )
        sync_result = await _sync_pipeline_to_db(request, pipeline_name, workspace_url)
        if not sync_result.get("synced"):
            response.headers["X-DB-Sync-Status"] = "failed"
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "message": f"Pipeline '{pipeline_name}' configuration updated successfully",
                "fields_updated": updated_fields,
            },
        )
    elif isinstance(update_result, str):
        # Error returned as string
        if "not an owner" in update_result.lower() or "permission denied" in update_result.lower():
            logger.warning("Permission denied to update pipeline", pipeline_name=pipeline_name, error=update_result)
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Permission denied to update pipeline: {update_result}",
            )
        elif "not found" in update_result.lower():
            logger.warning("Pipeline not found during update", pipeline_name=pipeline_name, error=update_result)
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=update_result,
            )
        else:
            logger.error("Failed to update pipeline configuration", pipeline_name=pipeline_name, error=update_result)
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Failed to update pipeline configuration: {update_result}",
            )
    else:
        # Success with response object
        response.status_code = status.HTTP_200_OK
        updated_fields = [
            k for k in new_config_dict.keys() if k not in ["pipelines.sequence_by", "pipelines.delete_expr"]
        ]
        logger.info(
            "Pipeline configuration updated successfully", pipeline_name=pipeline_name, fields_updated=updated_fields
        )
        sync_result = await _sync_pipeline_to_db(request, pipeline_name, workspace_url)
        if not sync_result.get("synced"):
            response.headers["X-DB-Sync-Status"] = "failed"
        return update_result


@ROUTER_DBRX_PIPELINES.put(
    "/pipelines/{pipeline_name}/libraries",
    summary="Update pipeline notebook library",
    responses={
        status.HTTP_200_OK: {
            "description": "Pipeline libraries updated successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Pipeline 'my-pipeline' libraries updated successfully",
                        "library_path": "/Workspace/Shared/dltshr/dbrx_patterns/prod/files/src/pipelines_pattern_load.py",
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {"application/json": {"example": {"detail": "Pipeline not found: my-pipeline"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied",
            "content": {"application/json": {"example": {"detail": "Permission denied to update pipeline"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Update failed",
            "content": {
                "application/json": {"example": {"detail": "Failed to update pipeline libraries: error details"}}
            },
        },
        status.HTTP_422_UNPROCESSABLE_CONTENT: {
            "description": "Validation error",
            "content": {
                "application/json": {
                    "example": {
                        "detail": [
                            {
                                "loc": ["body", "library_path"],
                                "msg": "Value error, library_path must start with '/Workspace/' or '/Repos/'",
                                "type": "value_error",
                            }
                        ]
                    }
                }
            },
        },
    },
)
async def update_pipeline_libraries(
    request: Request,
    response: Response,
    libraries_update: UpdatePipelineLibrariesModel,
    pipeline_name: str = Path(..., min_length=1, description="Name of the pipeline (cannot be empty)"),
    workspace_url: str = Depends(get_workspace_url),
):
    """
    Update the DLT pipeline notebook library and/or root folder path.

    Replaces the pipeline's ``FileLibrary`` path and/or development ``root_path``
    while preserving every other setting (configuration, catalog, target schema,
    notifications, tags, cluster, serverless flag).

    At least one of the two fields must be provided.

    **Body fields:**

    | Field | Rules | Example |
    |-------|-------|---------|
    | ``library_path`` | Must start with ``/Workspace/`` or ``/Repos/`` and end with ``.py`` | ``"/Workspace/Shared/dltshr/pipelines_pattern_load.py"`` |
    | ``root_path`` | Must start with ``/Workspace/`` or ``/Repos/``; must be a directory (no ``.py``) | ``"/Workspace/Shared/dltshr/dbrx_patterns/prod/files/src"`` |

    **Example — update library only:**
    ```json
    {"library_path": "/Workspace/Shared/dltshr/dbrx_patterns/prod/files/src/pipelines_pattern_load.py"}
    ```

    **Example — update both:**
    ```json
    {
      "library_path": "/Workspace/Shared/dltshr/dbrx_patterns/prod/files/src/pipelines_pattern_load.py",
      "root_path": "/Workspace/Shared/dltshr/dbrx_patterns/prod/files/src"
    }
    ```

    **Example success response (200):**
    ```json
    {
      "message": "Pipeline 'my_pipeline' libraries updated successfully",
      "library_path": "/Workspace/Shared/dltshr/.../pipelines_pattern_load.py",
      "root_path": "/Workspace/Shared/dltshr/.../src"
    }
    ```
    """
    # Validate no leading or trailing spaces
    if pipeline_name != pipeline_name.strip():
        logger.warning(
            "Pipeline name has leading or trailing spaces",
            pipeline_name=pipeline_name,
            stripped=pipeline_name.strip(),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot have leading or trailing spaces",
        )

    # Additional validation for whitespace-only strings
    if not pipeline_name.strip():
        logger.warning("Pipeline name contains only whitespace")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot contain only whitespace",
        )

    logger.info(
        "Updating pipeline libraries/root path",
        pipeline_name=pipeline_name,
        new_library_path=libraries_update.library_path,
        new_root_path=libraries_update.root_path,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Get pipeline with full spec (handles existence check and error handling)
    existing_pipeline, full_pipeline, w_client = _get_pipeline_with_full_spec(workspace_url, pipeline_name)

    # Import required classes for library construction
    from databricks.sdk.service.pipelines import FileLibrary
    from databricks.sdk.service.pipelines import PipelineLibrary

    # Extract existing settings to preserve them
    existing_config = (
        dict(full_pipeline.spec.configuration) if full_pipeline.spec and full_pipeline.spec.configuration else {}
    )
    existing_catalog = full_pipeline.spec.catalog if full_pipeline.spec else None
    existing_target = full_pipeline.spec.target if full_pipeline.spec else None
    existing_storage = full_pipeline.spec.storage if full_pipeline.spec else None
    existing_serverless = full_pipeline.spec.serverless if full_pipeline.spec else None
    existing_libraries = full_pipeline.spec.libraries if full_pipeline.spec and full_pipeline.spec.libraries else None

    # Determine new libraries (update if provided, else keep existing)
    if libraries_update.library_path:
        new_libraries = [PipelineLibrary(file=FileLibrary(path=libraries_update.library_path))]
    else:
        new_libraries = existing_libraries

    # Determine new development/root_path setting
    # Note: In Databricks SDK, root_path is not directly set in development,
    # but we can pass it if the API supports it or keep existing
    # For now, we'll keep existing development settings unless we need to change
    existing_development = full_pipeline.spec.development if full_pipeline.spec else None
    existing_notifications = (
        list(full_pipeline.spec.notifications) if full_pipeline.spec and full_pipeline.spec.notifications else None
    )
    existing_notifications = await _pipeline_notifications_from_spec_or_db(
        request,
        pipeline_name,
        existing_notifications,
    )
    existing_tags = dict(full_pipeline.spec.tags) if full_pipeline.spec and full_pipeline.spec.tags else None
    existing_clusters = (
        list(full_pipeline.spec.clusters) if full_pipeline.spec and full_pipeline.spec.clusters else None
    )

    logger.info(
        "Libraries/root path update details",
        pipeline_name=pipeline_name,
        pipeline_id=existing_pipeline.pipeline_id,
        old_libraries=(full_pipeline.spec.libraries if full_pipeline.spec and full_pipeline.spec.libraries else None),
        new_library_path=libraries_update.library_path,
        new_root_path=libraries_update.root_path,
    )

    # Reuse the existing SDK function with preserved settings and new libraries
    update_result = update_pipeline_configuration_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_id=existing_pipeline.pipeline_id,
        pipeline_name=pipeline_name,
        configuration=existing_config,
        catalog=existing_catalog,
        target=existing_target,
        libraries=new_libraries,
        storage=existing_storage,
        serverless=existing_serverless,
        development=existing_development,
        notifications=existing_notifications,
        tags=existing_tags,
        clusters=existing_clusters,
    )

    # Handle the result
    if update_result is None or (hasattr(update_result, "pipeline_id") and update_result.pipeline_id):
        # Success
        response.status_code = status.HTTP_200_OK
        logger.info(
            "Pipeline libraries/root path updated successfully",
            pipeline_name=pipeline_name,
            library_path=libraries_update.library_path,
            root_path=libraries_update.root_path,
        )
        sync_result = await _sync_pipeline_to_db(request, pipeline_name, workspace_url)
        if not sync_result.get("synced"):
            response.headers["X-DB-Sync-Status"] = "failed"
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "message": f"Pipeline '{pipeline_name}' libraries updated successfully",
                "library_path": libraries_update.library_path,
                "root_path": libraries_update.root_path,
            },
        )
    elif isinstance(update_result, str):
        # Error returned as string
        if "not an owner" in update_result.lower() or "permission denied" in update_result.lower():
            logger.warning("Permission denied to update pipeline", pipeline_name=pipeline_name, error=update_result)
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Permission denied to update pipeline: {update_result}",
            )
        elif "not found" in update_result.lower():
            logger.warning("Pipeline not found during update", pipeline_name=pipeline_name, error=update_result)
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=update_result,
            )
        else:
            logger.error("Failed to update pipeline libraries", pipeline_name=pipeline_name, error=update_result)
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Failed to update pipeline libraries: {update_result}",
            )
    else:
        # Success with response object
        response.status_code = status.HTTP_200_OK
        logger.info(
            "Pipeline libraries/root path updated successfully",
            pipeline_name=pipeline_name,
            library_path=libraries_update.library_path,
            root_path=libraries_update.root_path,
        )
        sync_result = await _sync_pipeline_to_db(request, pipeline_name, workspace_url)
        if not sync_result.get("synced"):
            response.headers["X-DB-Sync-Status"] = "failed"
        return update_result


@ROUTER_DBRX_PIPELINES.put(
    "/pipelines/{pipeline_name}/notifications/add",
    summary="Add pipeline notification recipients",
    responses={
        status.HTTP_409_CONFLICT: {
            "description": "Pipeline managed by share pack; use workflow upload",
            "content": {
                "application/json": {
                    "example": {"detail": _DETAIL_SHARE_PACK_MANAGED_NOTIFICATIONS},
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {"application/json": {"example": {"detail": "Pipeline not found: my-pipeline"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Notifications update failed",
            "content": {
                "application/json": {"example": {"detail": "Failed to update pipeline notifications: <error details>"}}
            },
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied to update pipeline as user is not the owner",
            "content": {
                "application/json": {
                    "example": {"detail": "Permission denied to update pipeline: User is not the owner"}
                }
            },
        },
        status.HTTP_200_OK: {
            "description": "Merged lists; message reflects pipeline vs schedule update",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Notifications added to pipeline 'my-pipeline' (no schedule found)",
                        "notifications": {
                            "on_success": ["admin@example.com"],
                            "on_failure": ["oncall@example.com"],
                            "on_start": [],
                        },
                        "added_to_schedule": False,
                        "schedule_exists": False,
                        "continuous_mode": False,
                    }
                }
            },
        },
        status.HTTP_422_UNPROCESSABLE_CONTENT: {
            "description": "Validation error",
            "content": {
                "application/json": {
                    "example": {
                        "detail": [
                            {
                                "loc": ["body", "notifications_list", 0],
                                "msg": "Value error, Invalid notification recipient 'invalid@@@email'. Must be either a valid email address or an AD group name.",
                                "type": "value_error",
                            }
                        ]
                    }
                }
            },
        },
    },
)
async def update_pipeline_notifications_add(
    request: Request,
    response: Response,
    notifications_add: UpdatePipelineNotificationsModel,
    pipeline_name: str = Path(..., min_length=1, description="Name of the pipeline (cannot be empty)"),
    workspace_url: str = Depends(get_workspace_url),
):
    """
    Add notification recipients to a DLT pipeline (append-only).

    Merges new email addresses and/or Azure AD group names into the pipeline's
    existing notification list. Duplicates are silently ignored — existing
    recipients stay untouched. If the pipeline also has a schedule job, the
    same recipients are added to the job's email list too.

    **Notification type schema** — controls which event buckets receive the new
    recipients:

    | ``notification_type`` value | Meaning |
    |-----------------------------|---------|
    | ``"on_success"`` | Pipeline update completed successfully |
    | ``"on_failure"`` | Pipeline update failed |
    | ``"on_start"`` | Pipeline/job started (DB + job email only; DLT has no native start alert) |

    When ``notification_type`` is **omitted / null**, recipients are added to
    ``on_success`` and ``on_failure`` only (the two native DLT alert channels).
    Include ``"on_start"`` explicitly if you want start alerts on the schedule job.

    **Example — add to all default channels (success + failure):**
    ```json
    {
      "notifications_list": ["admin@company.com", "data-engineering-team"]
    }
    ```

    **Example — add to failure channel only:**
    ```json
    {
      "notifications_list": ["oncall@company.com", "pager-duty-team"],
      "notification_type": ["on_failure"]
    }
    ```

    **Example — add to success, failure, and start:**
    ```json
    {
      "notifications_list": ["full-alerts@company.com"],
      "notification_type": ["on_success", "on_failure", "on_start"]
    }
    ```

    **Example success response (200):**
    ```json
    {
      "message": "Pipeline 'my_pipeline' notifications added successfully",
      "notifications": {
        "on_success": ["admin@company.com", "data-engineering-team"],
        "on_failure": ["admin@company.com", "oncall@company.com", "data-engineering-team"],
        "on_start": ["admin@company.com"]
      }
    }
    ```

    **Share-pack guard:** Pipelines managed by a share pack return **409 Conflict** —
    update the share pack YAML instead.
    """
    # Validate no leading or trailing spaces
    if pipeline_name != pipeline_name.strip():
        logger.warning(
            "Pipeline name has leading or trailing spaces",
            pipeline_name=pipeline_name,
            stripped=pipeline_name.strip(),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot have leading or trailing spaces",
        )

    # Additional validation for whitespace-only strings
    if not pipeline_name.strip():
        logger.warning("Pipeline name contains only whitespace")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot contain only whitespace",
        )

    logger.info(
        "Updating pipeline notifications (add)",
        pipeline_name=pipeline_name,
        new_notifications=notifications_add.notifications_list,
        notification_type=notifications_add.notification_type,
        notification_count=len(notifications_add.notifications_list),
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Get pipeline with full spec (handles existence check and error handling)
    existing_pipeline, full_pipeline, w_client = _get_pipeline_with_full_spec(workspace_url, pipeline_name)

    # Check if pipeline is in continuous mode for response messaging
    is_continuous = bool(full_pipeline.spec and getattr(full_pipeline.spec, "continuous", False))

    try:
        schedules = list_schedules_sdk(
            dltshr_workspace_url=workspace_url,
            pipeline_id=existing_pipeline.pipeline_id,
        )
    except Exception as e:
        logger.warning(
            "Failed listing schedules for pipeline",
            pipeline_name=pipeline_name,
            error=str(e),
        )
        schedules = []

    schedule_exists = bool(schedules)
    schedule_notification_job_id: str | None = None
    if schedules:
        _jid = schedules[0].get("job_id", "")
        schedule_notification_job_id = str(_jid) if _jid else None

    logger.info(
        "Adding notifications to schedule (if exists) and pipeline",
        pipeline_name=pipeline_name,
        schedule_exists=schedule_exists,
    )

    from dbrx_api.workflow.db.pipeline_notification_structured import collect_schedule_notification_structured
    from dbrx_api.workflow.db.pipeline_notification_structured import merge_notification_add
    from dbrx_api.workflow.db.pipeline_notification_structured import pipeline_notifications_from_get_spec
    from dbrx_api.workflow.db.pipeline_notification_structured import structured_dict_to_pipeline_notifications
    from dbrx_api.workflow.db.pipeline_notification_structured import union_notification_structured

    db_struct: dict[str, list[str]] = {"on_success": [], "on_failure": [], "on_start": []}
    if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            from dbrx_api.workflow.db.repository_pipeline import PipelineRepository as _PipeRepo

            _repo = _PipeRepo(request.app.state.domain_db_pool.pool)
            _rows = await _repo.list_by_pipeline_name(pipeline_name)
            if _rows:
                _matched = next(
                    (r for r in _rows if str(r.get("databricks_pipeline_id", "")) == existing_pipeline.pipeline_id),
                    _rows[0],
                )
                _cur = await _repo.get_current(_matched[_repo.entity_id_col])
                if _cur:
                    _db_notif = _cur.get("notification_list") or {}
                    if isinstance(_db_notif, dict):
                        db_struct = {
                            "on_success": list(_db_notif.get("on_success") or []),
                            "on_failure": list(_db_notif.get("on_failure") or []),
                            "on_start": list(_db_notif.get("on_start") or []),
                        }
        except Exception:
            pass

    schedule_struct = collect_schedule_notification_structured(schedules) if schedules else {}
    pipeline_struct = pipeline_notifications_from_get_spec(
        full_pipeline.spec.notifications if full_pipeline.spec else None,
    )
    existing_structured = union_notification_structured(db_struct, schedule_struct, pipeline_struct)

    # Default for add: success + failure only; include on_start only when explicitly requested
    effective_types = notifications_add.notification_type or ["on_success", "on_failure"]
    merged_structured = merge_notification_add(
        existing_structured,
        notifications_add.notifications_list,
        effective_types,
    )

    added_to_schedule = False
    schedule_add_result: dict[str, Any] | None = None
    if schedule_notification_job_id:
        try:
            schedule_notification_types = [t for t in effective_types if t in ("on_success", "on_failure", "on_start")]
            if not schedule_notification_types:
                schedule_notification_types = ["on_success", "on_failure"]
            logger.info(
                "Adding notifications to schedule",
                pipeline_name=pipeline_name,
                job_id=schedule_notification_job_id,
            )
            schedule_op_result = add_schedule_notifications_sdk(
                dltshr_workspace_url=workspace_url,
                job_id=schedule_notification_job_id,
                email_notification_type=schedule_notification_types,
                email_notifications=notifications_add.notifications_list,
            )
            if isinstance(schedule_op_result, str):
                logger.warning("Failed to add notifications to schedule", detail=schedule_op_result)
            else:
                logger.info("Successfully added notifications to schedule")
                added_to_schedule = True
                schedule_add_result = schedule_op_result
        except Exception as e:
            logger.warning("Error adding notifications to schedule", error=str(e))
    elif schedule_exists:
        logger.warning("Schedule found but no job_id available", pipeline_name=pipeline_name)
    else:
        logger.info("No schedule found — updating pipeline notifications only", pipeline_name=pipeline_name)

    logger.info("Updating pipeline notifications", pipeline_name=pipeline_name)

    # Build Databricks SDK Notifications objects (on_start is DB-only)
    new_notifications = structured_dict_to_pipeline_notifications(merged_structured)

    # Preserve all other pipeline settings
    existing_config = (
        dict(full_pipeline.spec.configuration) if full_pipeline.spec and full_pipeline.spec.configuration else {}
    )
    existing_catalog = full_pipeline.spec.catalog if full_pipeline.spec else None
    existing_target = full_pipeline.spec.target if full_pipeline.spec else None
    existing_libraries = full_pipeline.spec.libraries if full_pipeline.spec and full_pipeline.spec.libraries else None
    existing_storage = full_pipeline.spec.storage if full_pipeline.spec else None
    existing_serverless = full_pipeline.spec.serverless if full_pipeline.spec else None
    existing_development = full_pipeline.spec.development if full_pipeline.spec else None
    existing_tags = dict(full_pipeline.spec.tags) if full_pipeline.spec and full_pipeline.spec.tags else None
    existing_clusters = (
        list(full_pipeline.spec.clusters) if full_pipeline.spec and full_pipeline.spec.clusters else None
    )

    logger.info(
        "Notifications add details",
        pipeline_name=pipeline_name,
        pipeline_id=existing_pipeline.pipeline_id,
        effective_types=effective_types,
        merged_structured=merged_structured,
    )

    update_result = update_pipeline_configuration_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_id=existing_pipeline.pipeline_id,
        pipeline_name=pipeline_name,
        configuration=existing_config,
        catalog=existing_catalog,
        target=existing_target,
        libraries=existing_libraries,
        storage=existing_storage,
        serverless=existing_serverless,
        development=existing_development,
        notifications=new_notifications if new_notifications else None,
        tags=existing_tags,
        clusters=existing_clusters,
    )

    if isinstance(update_result, str):
        if "not an owner" in update_result.lower() or "permission denied" in update_result.lower():
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=update_result)
        elif "not found" in update_result.lower():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=update_result)
        else:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Failed to update pipeline notifications: {update_result}",
            )

    logger.info(
        "Pipeline notifications added successfully",
        pipeline_name=pipeline_name,
        merged_structured=merged_structured,
    )

    if added_to_schedule and schedule_add_result is not None:
        schedule_after = {
            "on_success": list(schedule_add_result.get("on_success") or []),
            "on_failure": list(schedule_add_result.get("on_failure") or []),
            "on_start": list(schedule_add_result.get("on_start") or []),
        }
        final_structured = union_notification_structured(schedule_after, merged_structured)
    else:
        final_structured = merged_structured

    sync_result = await _sync_pipeline_notifications_to_db(
        request,
        pipeline_name,
        workspace_url,
        final_structured,
    )

    if not sync_result.get("synced"):
        response.headers["X-DB-Sync-Status"] = "failed"

    # Create response message based on what was updated
    if added_to_schedule and schedule_exists:
        response_message = f"Notifications added to both pipeline '{pipeline_name}' and its schedule"
    elif schedule_exists:
        response_message = f"Notifications added to pipeline '{pipeline_name}' (schedule update failed)"
    else:
        response_message = f"Notifications added to pipeline '{pipeline_name}' (no schedule found)"

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "message": response_message,
            "notifications": final_structured,
            "added_to_schedule": added_to_schedule,
            "schedule_exists": schedule_exists,
            "continuous_mode": is_continuous,
        },
    )


@ROUTER_DBRX_PIPELINES.put(
    "/pipelines/{pipeline_name}/notifications/remove",
    summary="Remove pipeline notification recipients",
    responses={
        status.HTTP_409_CONFLICT: {
            "description": "Pipeline managed by share pack; use workflow upload",
            "content": {
                "application/json": {
                    "example": {"detail": _DETAIL_SHARE_PACK_MANAGED_NOTIFICATIONS},
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {"application/json": {"example": {"detail": "Pipeline not found: my-pipeline"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Notifications removal failed or no notifications exist",
            "content": {
                "application/json": {
                    "examples": {
                        "no_notifications": {
                            "summary": "No existing notifications",
                            "value": {"detail": "No notifications found for this pipeline"},
                        },
                        "update_failed": {
                            "summary": "Update failed",
                            "value": {"detail": "Failed to remove pipeline notifications: <error details>"},
                        },
                        "all_removed": {
                            "summary": "Cannot remove all notifications",
                            "value": {
                                "detail": (
                                    "Cannot remove all notifications. At least one recipient must remain "
                                    "in on_success or on_failure."
                                )
                            },
                        },
                    }
                }
            },
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied to update pipeline as user is not the owner",
            "content": {
                "application/json": {
                    "example": {"detail": "Permission denied to update pipeline: User is not the owner"}
                }
            },
        },
        status.HTTP_200_OK: {
            "description": "Updated structured notifications merged from pipeline and schedule",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Notifications removed from pipeline 'my-pipeline' (no schedule found)",
                        "notifications": {
                            "on_success": ["admin@example.com"],
                            "on_failure": ["oncall@example.com"],
                            "on_start": [],
                        },
                        "removed_from_schedule": False,
                        "schedule_exists": False,
                        "continuous_mode": False,
                    }
                }
            },
        },
        status.HTTP_422_UNPROCESSABLE_CONTENT: {
            "description": "Validation error",
            "content": {
                "application/json": {
                    "example": {
                        "detail": [
                            {
                                "loc": ["body", "notifications_list", 0],
                                "msg": "Value error, Invalid notification recipient 'invalid@@@email'. Must be either a valid email address or an AD group name.",
                                "type": "value_error",
                            }
                        ]
                    }
                }
            },
        },
    },
)
async def update_pipeline_notifications_remove(
    request: Request,
    response: Response,
    notifications_remove: UpdatePipelineNotificationsModel,
    pipeline_name: str = Path(..., min_length=1, description="Name of the pipeline (cannot be empty)"),
    workspace_url: str = Depends(get_workspace_url),
):
    """
    Remove notification recipients from a DLT pipeline.

    Drops specified email addresses / AD group names from the pipeline's
    notification lists. If the pipeline also has a schedule job, the same
    recipients are removed from the job's email list too.

    **Notification type schema** — controls which event buckets are affected:

    | ``notification_type`` value | Meaning |
    |-----------------------------|---------|
    | ``"on_success"`` | Pipeline update completed successfully |
    | ``"on_failure"`` | Pipeline update failed |
    | ``"on_start"`` | Pipeline/job started (DB + job email only) |

    When ``notification_type`` is **omitted / null**, recipients are removed from
    ``on_success`` and ``on_failure`` only. Include ``"on_start"`` explicitly to
    remove from start lists.

    **Constraint:** At least one recipient must remain across ``on_success`` and
    ``on_failure`` combined. If removal would empty both → **400 Bad Request**.

    **Example — remove from all default channels:**
    ```json
    {
      "notifications_list": ["old-user@company.com", "deprecated-team"]
    }
    ```

    **Example — remove from failure only (keep in success):**
    ```json
    {
      "notifications_list": ["noisy-alerts@company.com"],
      "notification_type": ["on_failure"]
    }
    ```

    **Example success response (200):**
    ```json
    {
      "message": "Pipeline 'my_pipeline' notifications removed successfully",
      "notifications": {
        "on_success": ["admin@company.com"],
        "on_failure": ["admin@company.com", "oncall@company.com"],
        "on_start": []
      }
    }
    ```

    **Share-pack guard:** Pipelines managed by a share pack return **409** —
    update the share pack YAML instead.
    """
    # Validate no leading or trailing spaces
    if pipeline_name != pipeline_name.strip():
        logger.warning(
            "Pipeline name has leading or trailing spaces",
            pipeline_name=pipeline_name,
            stripped=pipeline_name.strip(),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot have leading or trailing spaces",
        )

    # Additional validation for whitespace-only strings
    if not pipeline_name.strip():
        logger.warning("Pipeline name contains only whitespace")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot contain only whitespace",
        )

    logger.info(
        "Removing pipeline notifications",
        pipeline_name=pipeline_name,
        notifications_to_remove=notifications_remove.notifications_list,
        notification_type=notifications_remove.notification_type,
        removal_count=len(notifications_remove.notifications_list),
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Get pipeline with full spec (handles existence check and error handling)
    existing_pipeline, full_pipeline, w_client = _get_pipeline_with_full_spec(workspace_url, pipeline_name)

    # Check if pipeline is in continuous mode for response messaging
    is_continuous = bool(full_pipeline.spec and getattr(full_pipeline.spec, "continuous", False))

    try:
        schedules = list_schedules_sdk(
            dltshr_workspace_url=workspace_url,
            pipeline_id=existing_pipeline.pipeline_id,
        )
    except Exception as e:
        logger.warning(
            "Failed listing schedules for pipeline",
            pipeline_name=pipeline_name,
            error=str(e),
        )
        schedules = []

    schedule_exists = bool(schedules)
    schedule_notification_job_id: str | None = None
    if schedules:
        _jid = schedules[0].get("job_id", "")
        schedule_notification_job_id = str(_jid) if _jid else None

    logger.info(
        "Removing notifications from schedule (if exists) and pipeline",
        pipeline_name=pipeline_name,
        schedule_exists=schedule_exists,
    )

    from dbrx_api.workflow.db.pipeline_notification_structured import collect_schedule_notification_structured
    from dbrx_api.workflow.db.pipeline_notification_structured import merge_notification_remove
    from dbrx_api.workflow.db.pipeline_notification_structured import pipeline_notifications_from_get_spec
    from dbrx_api.workflow.db.pipeline_notification_structured import structured_dict_to_pipeline_notifications
    from dbrx_api.workflow.db.pipeline_notification_structured import union_notification_structured

    db_struct: dict[str, list[str]] = {"on_success": [], "on_failure": [], "on_start": []}
    if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            from dbrx_api.workflow.db.repository_pipeline import PipelineRepository as _PipeRepo

            _repo = _PipeRepo(request.app.state.domain_db_pool.pool)
            _rows = await _repo.list_by_pipeline_name(pipeline_name)
            if _rows:
                _matched = next(
                    (r for r in _rows if str(r.get("databricks_pipeline_id", "")) == existing_pipeline.pipeline_id),
                    _rows[0],
                )
                _cur = await _repo.get_current(_matched[_repo.entity_id_col])
                if _cur:
                    _db_notif = _cur.get("notification_list") or {}
                    if isinstance(_db_notif, dict):
                        db_struct = {
                            "on_success": list(_db_notif.get("on_success") or []),
                            "on_failure": list(_db_notif.get("on_failure") or []),
                            "on_start": list(_db_notif.get("on_start") or []),
                        }
        except Exception:
            pass

    schedule_struct = collect_schedule_notification_structured(schedules) if schedules else {}
    pipeline_struct = pipeline_notifications_from_get_spec(
        full_pipeline.spec.notifications if full_pipeline.spec else None,
    )
    existing_structured = union_notification_structured(db_struct, schedule_struct, pipeline_struct)

    if not any(existing_structured.values()):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="No notifications found for this pipeline",
        )

    # Default for remove: success + failure only; include on_start only when explicitly requested
    effective_types = notifications_remove.notification_type or ["on_success", "on_failure"]
    merged_structured = merge_notification_remove(
        existing_structured,
        notifications_remove.notifications_list,
        effective_types,
    )

    dbx_remaining = set(merged_structured.get("on_success", [])) | set(merged_structured.get("on_failure", []))
    if not dbx_remaining:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(
                "Cannot remove all notifications. At least one recipient must remain " "in on_success or on_failure."
            ),
        )

    removed_from_schedule = False
    schedule_remove_result: dict[str, Any] | None = None
    if schedule_notification_job_id:
        try:
            schedule_notification_types = [t for t in effective_types if t in ("on_success", "on_failure", "on_start")]
            if not schedule_notification_types:
                schedule_notification_types = ["on_success", "on_failure"]
            logger.info(
                "Removing notifications from schedule",
                pipeline_name=pipeline_name,
                job_id=schedule_notification_job_id,
            )
            schedule_op_result = remove_schedule_notifications_sdk(
                dltshr_workspace_url=workspace_url,
                job_id=schedule_notification_job_id,
                email_notification_type=schedule_notification_types,
                email_notifications=notifications_remove.notifications_list,
            )
            if isinstance(schedule_op_result, str):
                logger.warning("Failed to remove notifications from schedule", detail=schedule_op_result)
            else:
                logger.info("Successfully removed notifications from schedule")
                removed_from_schedule = True
                schedule_remove_result = schedule_op_result
        except Exception as e:
            logger.warning("Error removing notifications from schedule", error=str(e))
    elif schedule_exists:
        logger.warning("Schedule found but no job_id available", pipeline_name=pipeline_name)
    else:
        logger.info("No schedule found — updating pipeline notifications only", pipeline_name=pipeline_name)

    logger.info("Applying pipeline notification removal", pipeline_name=pipeline_name)

    new_notifications = structured_dict_to_pipeline_notifications(merged_structured)

    # Preserve all other pipeline settings
    existing_config = (
        dict(full_pipeline.spec.configuration) if full_pipeline.spec and full_pipeline.spec.configuration else {}
    )
    existing_catalog = full_pipeline.spec.catalog if full_pipeline.spec else None
    existing_target = full_pipeline.spec.target if full_pipeline.spec else None
    existing_libraries = full_pipeline.spec.libraries if full_pipeline.spec and full_pipeline.spec.libraries else None
    existing_storage = full_pipeline.spec.storage if full_pipeline.spec else None
    existing_serverless = full_pipeline.spec.serverless if full_pipeline.spec else None
    existing_development = full_pipeline.spec.development if full_pipeline.spec else None
    existing_tags = dict(full_pipeline.spec.tags) if full_pipeline.spec and full_pipeline.spec.tags else None
    existing_clusters = (
        list(full_pipeline.spec.clusters) if full_pipeline.spec and full_pipeline.spec.clusters else None
    )

    logger.info(
        "Notifications removal details",
        pipeline_name=pipeline_name,
        pipeline_id=existing_pipeline.pipeline_id,
        effective_types=effective_types,
        merged_structured=merged_structured,
    )

    update_result = update_pipeline_configuration_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_id=existing_pipeline.pipeline_id,
        pipeline_name=pipeline_name,
        configuration=existing_config,
        catalog=existing_catalog,
        target=existing_target,
        libraries=existing_libraries,
        storage=existing_storage,
        serverless=existing_serverless,
        development=existing_development,
        notifications=new_notifications if new_notifications else None,
        tags=existing_tags,
        clusters=existing_clusters,
    )

    if isinstance(update_result, str):
        if "not an owner" in update_result.lower() or "permission denied" in update_result.lower():
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=update_result)
        elif "not found" in update_result.lower():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=update_result)
        else:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Failed to remove pipeline notifications: {update_result}",
            )

    logger.info(
        "Pipeline notifications removed successfully",
        pipeline_name=pipeline_name,
        merged_structured=merged_structured,
    )

    if removed_from_schedule and schedule_remove_result is not None:
        schedule_after = {
            "on_success": list(schedule_remove_result.get("on_success") or []),
            "on_failure": list(schedule_remove_result.get("on_failure") or []),
            "on_start": list(schedule_remove_result.get("on_start") or []),
        }
        final_structured = union_notification_structured(schedule_after, merged_structured)
    else:
        final_structured = merged_structured

    sync_result = await _sync_pipeline_notifications_to_db(
        request,
        pipeline_name,
        workspace_url,
        final_structured,
    )

    if not sync_result.get("synced"):
        response.headers["X-DB-Sync-Status"] = "failed"

    if removed_from_schedule and schedule_exists:
        response_message = f"Notifications removed from both pipeline '{pipeline_name}' and its schedule"
    elif schedule_exists:
        response_message = f"Notifications removed from pipeline '{pipeline_name}' (schedule update failed)"
    else:
        response_message = f"Notifications removed from pipeline '{pipeline_name}' (no schedule found)"

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "message": response_message,
            "notifications": final_structured,
            "removed_from_schedule": removed_from_schedule,
            "schedule_exists": schedule_exists,
            "continuous_mode": is_continuous,
        },
    )


@ROUTER_DBRX_PIPELINES.put(
    "/pipelines/{pipeline_name}/continuous",
    summary="Toggle DLT continuous mode",
    responses={
        status.HTTP_409_CONFLICT: {
            "description": "Share-pack pipeline or missing snapshot when disabling",
            "content": {
                "application/json": {
                    "examples": {
                        "share_pack": {"value": {"detail": _DETAIL_SHARE_PACK_MANAGED_CONTINUOUS}},
                        "no_snapshot": {
                            "value": {
                                "detail": (
                                    "No pre-continuous compute snapshot found. Enable continuous mode via this API "
                                    "first so the prior compute model can be restored."
                                )
                            }
                        },
                    }
                }
            },
        },
        status.HTTP_503_SERVICE_UNAVAILABLE: {
            "description": "Workflow DB required for snapshots",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "Workflow database is required for continuous mode (compute snapshot).",
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {"application/json": {"example": {"detail": "Pipeline not found: my-pipeline"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Continuous mode update failed",
            "content": {
                "application/json": {
                    "example": {"detail": "Failed to update pipeline continuous mode: <error details>"}
                }
            },
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied to update pipeline",
            "content": {
                "application/json": {
                    "example": {"detail": "Permission denied to update pipeline: User is not the owner"}
                }
            },
        },
        status.HTTP_200_OK: {
            "description": "Pipeline continuous mode updated successfully",
            "content": {
                "application/json": {
                    "examples": {
                        "enable_continuous": {
                            "summary": "Enable continuous mode",
                            "value": {
                                "message": "Pipeline 'my-pipeline' continuous mode updated successfully",
                                "pipeline_name": "my-pipeline",
                                "continuous": True,
                                "mode": "continuous",
                            },
                        },
                        "disable_continuous": {
                            "summary": "Disable continuous mode (triggered)",
                            "value": {
                                "message": "Pipeline 'my-pipeline' continuous mode updated successfully",
                                "pipeline_name": "my-pipeline",
                                "continuous": False,
                                "mode": "triggered",
                            },
                        },
                    }
                }
            },
        },
        status.HTTP_422_UNPROCESSABLE_CONTENT: {
            "description": "Validation error",
            "content": {
                "application/json": {
                    "example": {
                        "detail": [
                            {
                                "loc": ["body", "continuous"],
                                "msg": "Field required",
                                "type": "missing",
                            }
                        ]
                    }
                }
            },
        },
    },
)
async def update_pipeline_continuous_mode(
    request: Request,
    response: Response,
    continuous_update: UpdatePipelineContinuousModel,
    pipeline_name: str = Path(..., min_length=1, description="Name of the pipeline (cannot be empty)"),
    workspace_url: str = Depends(get_workspace_url),
):
    """
    Toggle the continuous (streaming) mode of a DLT pipeline.

    Switches the pipeline between **continuous** (always-on streaming) and
    **triggered** (batch / scheduled) processing modes.

    | ``continuous`` | Mode | Best for | Cost |
    |----------------|------|----------|------|
    | ``true`` | Streaming | Real-time ingestion, low-latency | Higher (always running) |
    | ``false`` | Triggered | Scheduled / on-demand batch loads | Lower (runs then stops) |

    **What happens on enable (``true``):**
    1. Current compute model (serverless / cluster config) is snapshot-saved in the
       workflow DB so it can be restored later.
    2. Pipeline is switched to serverless (required for continuous).
    3. Pipeline is flipped to continuous mode.

    **What happens on disable (``false``):**
    1. Pipeline is switched back to triggered mode.
    2. The snapshot-saved compute model is restored (serverless or original cluster).

    **Example — enable continuous:**
    ```json
    {"continuous": true}
    ```

    **Example — disable continuous:**
    ```json
    {"continuous": false}
    ```

    **Example success response (200):**
    ```json
    {
      "message": "Pipeline 'my_pipeline' continuous mode updated successfully",
      "pipeline_name": "my_pipeline",
      "continuous": true,
      "mode": "continuous"
    }
    ```

    **Prerequisites:**
    - A workflow DB row must exist for this pipeline (the compute snapshot is stored there).
    - Share-pack-managed pipelines return **409** — update via share pack YAML instead.
    """
    # Validate no leading or trailing spaces
    if pipeline_name != pipeline_name.strip():
        logger.warning(
            "Pipeline name has leading or trailing spaces",
            pipeline_name=pipeline_name,
            stripped=pipeline_name.strip(),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot have leading or trailing spaces",
        )

    # Additional validation for whitespace-only strings
    if not pipeline_name.strip():
        logger.warning("Pipeline name contains only whitespace")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot contain only whitespace",
        )

    logger.info(
        "Updating pipeline continuous mode",
        pipeline_name=pipeline_name,
        continuous=continuous_update.continuous,
        mode="continuous" if continuous_update.continuous else "triggered",
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Workflow database is required for continuous mode (compute snapshot).",
        )

    repo = PipelineRepository(request.app.state.domain_db_pool.pool)
    existing_rows = await repo.list_by_pipeline_name(pipeline_name)
    if not existing_rows:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(
                "Pipeline must exist in the workflow database before changing continuous mode. "
                "Create or sync the pipeline so a domain row exists."
            ),
        )

    workspace_pl = get_pipeline_by_name_sdk(workspace_url, pipeline_name)
    if not workspace_pl:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found in Databricks workspace: {pipeline_name}",
        )
    db_row_for_tags = _pipeline_db_row_for_databricks_id(existing_rows, workspace_pl.pipeline_id)
    tags_fallback = _pipeline_tags_fallback_from_db_row(db_row_for_tags)

    update_result: Any = None
    sync_result: dict | None = None

    if continuous_update.continuous:
        _, full_pipe, _ = _get_pipeline_with_full_spec(workspace_url, pipeline_name)
        if full_pipe.spec and bool(getattr(full_pipe.spec, "continuous", False)) and bool(full_pipe.spec.serverless):
            update_result = None
            sync_result = await _sync_pipeline_to_db(
                request,
                pipeline_name,
                workspace_url,
                schedule_type_override="CONTINUOUS",
            )
        else:
            snap_srv, snap_cc = compute_snapshot_before_continuous_flip(full_pipe)
            await repo.save_pre_continuous_snapshot(pipeline_name, snap_srv, snap_cc, "api")

            schedules = list_schedules_sdk(
                dltshr_workspace_url=workspace_url,
                pipeline_id=workspace_pl.pipeline_id,
            )
            has_schedule = bool(schedules)
            schedule_struct_for_db: dict[str, list[str]] | None = None

            if has_schedule:
                try:
                    for _sched in schedules:
                        _sched_job_id = str(_sched.get("job_id", ""))
                        if _sched_job_id:
                            _pause_res = pause_schedule_sdk(workspace_url, _sched_job_id, paused=True)
                            if isinstance(_pause_res, dict):
                                logger.info(
                                    "Paused schedule before continuous enable",
                                    job_id=_sched_job_id,
                                    pipeline_name=pipeline_name,
                                )
                except Exception as _pause_err:
                    logger.warning(
                        "Could not pause schedule(s) before continuous enable",
                        pipeline_name=pipeline_name,
                        error=str(_pause_err),
                    )
                schedule_struct_for_db = collect_schedule_notification_structured(schedules)
                pipeline_alerts = structured_dict_to_pipeline_notifications(schedule_struct_for_db)
                try:
                    _notif_res = update_pipeline_notifications_sdk(
                        workspace_url,
                        pipeline_name,
                        pipeline_alerts,
                    )
                    if isinstance(_notif_res, str):
                        logger.warning(
                            "Failed to copy schedule notifications to pipeline during continuous enable",
                            pipeline_name=pipeline_name,
                            error=_notif_res,
                        )
                    else:
                        logger.info(
                            "Copied schedule notification lists onto pipeline before continuous enable",
                            pipeline_name=pipeline_name,
                        )
                except Exception as _notif_ex:
                    logger.warning(
                        "Could not copy schedule notifications to pipeline during continuous enable",
                        pipeline_name=pipeline_name,
                        error=str(_notif_ex),
                    )

            update_result = update_pipeline_continuous_with_compute_policy_enable(
                workspace_url,
                pipeline_name,
                tags_fallback,
            )

            if not isinstance(update_result, str):
                if has_schedule and schedule_struct_for_db is not None:
                    sync_result = await _sync_pipeline_to_db(
                        request,
                        pipeline_name,
                        workspace_url,
                        schedule_type_override="CONTINUOUS",
                        notification_list_override=schedule_struct_for_db,
                    )
                else:
                    sync_result = await _sync_pipeline_to_db(
                        request,
                        pipeline_name,
                        workspace_url,
                        schedule_type_override="CONTINUOUS",
                    )
    else:
        snap_srv, snap_cc = await repo.get_pre_continuous_snapshot(pipeline_name)
        if snap_srv is None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=(
                    "No pre-continuous compute snapshot found. "
                    "Enable continuous mode via this API first so the prior compute model can be restored."
                ),
            )
        update_result = update_pipeline_continuous_with_compute_policy_disable(
            workspace_url,
            pipeline_name,
            snap_srv,
            snap_cc,
            tags_fallback,
        )
        if not isinstance(update_result, str):
            await repo.clear_pre_continuous_snapshot(pipeline_name, "api")
            schedules = list_schedules_sdk(
                dltshr_workspace_url=workspace_url,
                pipeline_id=workspace_pl.pipeline_id,
            )
            has_schedule = bool(schedules)
            if has_schedule:
                empty_alerts = structured_dict_to_pipeline_notifications(
                    {"on_start": [], "on_success": [], "on_failure": []}
                )
                try:
                    _clear_res = update_pipeline_notifications_sdk(
                        workspace_url,
                        pipeline_name,
                        empty_alerts,
                    )
                    if isinstance(_clear_res, str):
                        logger.warning(
                            "Failed to clear pipeline notifications during continuous disable",
                            pipeline_name=pipeline_name,
                            error=_clear_res,
                        )
                    else:
                        logger.info(
                            "Cleared pipeline notifications (schedule-backed mode)",
                            pipeline_name=pipeline_name,
                        )
                except Exception as _clr_ex:
                    logger.warning(
                        "Failed to clear pipeline notifications during continuous disable",
                        pipeline_name=pipeline_name,
                        error=str(_clr_ex),
                    )
                try:
                    for _sched in schedules:
                        _sched_job_id = str(_sched.get("job_id", ""))
                        _cs = _sched.get("cron_schedule") or {}
                        _raw_pause = str(_cs.get("pause_status") or "")
                        if _sched_job_id and "PAUSED" in _raw_pause.upper():
                            _unpause_res = pause_schedule_sdk(workspace_url, _sched_job_id, paused=False)
                            if isinstance(_unpause_res, dict):
                                logger.info(
                                    "Unpaused schedule after continuous disable",
                                    job_id=_sched_job_id,
                                    pipeline_name=pipeline_name,
                                )
                except Exception as _unpause_err:
                    logger.warning(
                        "Could not unpause schedule(s) after continuous disable",
                        pipeline_name=pipeline_name,
                        error=str(_unpause_err),
                    )
                schedules_live = list_schedules_sdk(
                    dltshr_workspace_url=workspace_url,
                    pipeline_id=workspace_pl.pipeline_id,
                )
                schedule_struct_live = collect_schedule_notification_structured(schedules_live)
                sync_result = await _sync_pipeline_to_db(
                    request,
                    pipeline_name,
                    workspace_url,
                    schedule_type_override="CRON",
                    notification_list_override=schedule_struct_live,
                )
            else:
                logger.info(
                    "No schedule found — keeping pipeline notifications; persisting NO_SCHEDULE",
                    pipeline_name=pipeline_name,
                )
                sync_result = await _sync_pipeline_to_db(
                    request,
                    pipeline_name,
                    workspace_url,
                    schedule_type_override="NO_SCHEDULE",
                )

    # Handle the result
    if update_result is None or (hasattr(update_result, "pipeline_id") and update_result.pipeline_id):
        # Success
        response.status_code = status.HTTP_200_OK
        logger.info(
            "Pipeline continuous mode updated successfully",
            pipeline_name=pipeline_name,
            continuous=continuous_update.continuous,
            mode="continuous" if continuous_update.continuous else "triggered",
        )
        if sync_result is None:
            sync_result = await _sync_pipeline_to_db(request, pipeline_name, workspace_url)
        if not sync_result.get("synced"):
            response.headers["X-DB-Sync-Status"] = "failed"
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "message": f"Pipeline '{pipeline_name}' continuous mode updated successfully",
                "pipeline_name": pipeline_name,
                "continuous": continuous_update.continuous,
                "mode": "continuous" if continuous_update.continuous else "triggered",
            },
        )
    elif isinstance(update_result, str):
        # Error returned as string
        if "not an owner" in update_result.lower() or "permission denied" in update_result.lower():
            logger.warning("Permission denied to update pipeline", pipeline_name=pipeline_name, error=update_result)
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Permission denied to update pipeline: {update_result}",
            )
        elif "not found" in update_result.lower():
            logger.warning("Pipeline not found during update", pipeline_name=pipeline_name, error=update_result)
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=update_result,
            )
        else:
            logger.error("Failed to update pipeline continuous mode", pipeline_name=pipeline_name, error=update_result)
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Failed to update pipeline continuous mode: {update_result}",
            )
    else:
        # Success with response object
        response.status_code = status.HTTP_200_OK
        logger.info(
            "Pipeline continuous mode updated successfully",
            pipeline_name=pipeline_name,
            continuous=continuous_update.continuous,
            mode="continuous" if continuous_update.continuous else "triggered",
        )
        if sync_result is None:
            sync_result = await _sync_pipeline_to_db(request, pipeline_name, workspace_url)
        if not sync_result.get("synced"):
            response.headers["X-DB-Sync-Status"] = "failed"
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "message": f"Pipeline '{pipeline_name}' continuous mode updated successfully",
                "pipeline_name": pipeline_name,
                "continuous": continuous_update.continuous,
                "mode": "continuous" if continuous_update.continuous else "triggered",
            },
        )


@ROUTER_DBRX_PIPELINES.post(
    "/pipelines/{pipeline_name}/full-refresh",
    summary="Start DLT full refresh",
    responses={
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {"application/json": {"example": {"detail": "Pipeline not found: my-pipeline"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Full refresh failed",
            "content": {
                "application/json": {
                    "example": {"detail": "Failed to start full refresh: Pipeline did not stop within 600 seconds"}
                }
            },
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied",
            "content": {"application/json": {"example": {"detail": "Permission denied: User is not the owner"}}},
        },
        status.HTTP_200_OK: {
            "description": "Full refresh update started",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Full refresh started successfully for pipeline 'my-pipeline'",
                        "pipeline_name": "my-pipeline",
                        "action": "full_refresh",
                        "status": "started",
                    }
                }
            },
        },
        status.HTTP_408_REQUEST_TIMEOUT: {
            "description": "Pipeline did not stop in time",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "Pipeline did not stop within 600 seconds (10 minutes). Current state: STOPPING"
                    }
                }
            },
        },
    },
)
async def pipeline_full_refresh_endpoint(
    request: Request,
    response: Response,
    pipeline_name: str = Path(..., min_length=1, description="Name of the pipeline (cannot be empty)"),
    workspace_url: str = Depends(get_workspace_url),
):
    """
    Trigger a full refresh of a DLT pipeline (destructive rebuild).

    Forces the pipeline to recompute **all** target tables from scratch:
    existing data in target tables is dropped and rebuilt from the source.
    No request body is needed — all pipeline configurations are preserved.

    **Pipeline state handling:**
    - **IDLE / STOPPED** → full refresh starts immediately
    - **RUNNING / STARTING / STOPPING** → pipeline is stopped first (up to 10 min
      wait), then full refresh starts
    - If the pipeline does not stop within 600 seconds → **408 Request Timeout**

    **When to use:**
    - Schema changes in the source that require a full rebuild
    - Data-quality incidents requiring complete reprocessing
    - Testing with a clean target slate
    - Recovering from a corrupted pipeline state

    **Example request:**
    ```
    POST /api/pipelines/my_scd2_pipeline/full-refresh
    X-Workspace-URL: https://adb-123456.azuredatabricks.net
    ```

    **Example success response (200):**
    ```json
    {
      "message": "Full refresh started successfully for pipeline 'my_scd2_pipeline'",
      "pipeline_name": "my_scd2_pipeline",
      "action": "full_refresh",
      "status": "started"
    }
    ```

    **Warning:** This operation **deletes all existing data** in the pipeline's target
    tables. It can take significant time depending on data volume, and the pipeline
    is unavailable for normal updates during the refresh.
    """
    # Validate no leading or trailing spaces
    if pipeline_name != pipeline_name.strip():
        logger.warning(
            "Pipeline name has leading or trailing spaces",
            pipeline_name=pipeline_name,
            stripped=pipeline_name.strip(),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot have leading or trailing spaces",
        )

    # Additional validation for whitespace-only strings
    if not pipeline_name.strip():
        logger.warning("Pipeline name contains only whitespace")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pipeline name cannot contain only whitespace",
        )

    logger.info(
        "Starting full refresh for pipeline",
        pipeline_name=pipeline_name,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Temporarily add schedule notifications to pipeline for full refresh monitoring
    temp_notifications_added = False
    original_pipeline_notifications = {}

    try:
        # Get pipeline details first to check if it exists and get pipeline_id
        existing_pipeline, full_pipeline, _ = _get_pipeline_with_full_spec(workspace_url, pipeline_name)

        # Check for schedules and copy their notifications to pipeline
        _schedules = list_schedules_sdk(dltshr_workspace_url=workspace_url, pipeline_id=existing_pipeline.pipeline_id)

        if _schedules:
            # Store original pipeline notifications for cleanup
            original_pipeline_notifications = pipeline_notifications_from_get_spec(
                full_pipeline.spec.notifications if full_pipeline.spec else None
            )

            # Find schedule notifications to copy
            schedule_notifications_to_copy = {}
            for _schedule in _schedules:
                schedule_notifications = _schedule.get("notifications", {}).get("email_notifications", {})
                if any(
                    schedule_notifications.get(event_type, [])
                    for event_type in ["on_start", "on_success", "on_failure"]
                ):
                    for event_type in ["on_start", "on_success", "on_failure"]:
                        schedule_emails = schedule_notifications.get(event_type, [])
                        if schedule_emails:
                            existing_emails = schedule_notifications_to_copy.get(event_type, [])
                            # Merge and deduplicate
                            all_emails = existing_emails + [
                                email
                                for email in schedule_emails
                                if email.lower() not in [e.lower() for e in existing_emails]
                            ]
                            schedule_notifications_to_copy[event_type] = all_emails
                    break  # Use first schedule with notifications

            # Add schedule notifications to pipeline temporarily
            if schedule_notifications_to_copy:
                # Merge with existing pipeline notifications
                merged_notifications = dict(original_pipeline_notifications)
                for event_type, emails in schedule_notifications_to_copy.items():
                    pipeline_emails = merged_notifications.get(event_type, [])
                    all_emails = pipeline_emails + [
                        email for email in emails if email.lower() not in [e.lower() for e in pipeline_emails]
                    ]
                    merged_notifications[event_type] = all_emails

                # Update pipeline with temporary notifications
                from dbrx_api.jobs.dbrx_pipelines import update_pipeline_notifications

                pipeline_alerts = structured_dict_to_pipeline_notifications(merged_notifications)

                if pipeline_alerts:
                    update_result = update_pipeline_notifications(workspace_url, pipeline_name, pipeline_alerts)
                    if not isinstance(update_result, str):
                        temp_notifications_added = True
                        logger.info(
                            "Temporarily added schedule notifications to pipeline for full refresh monitoring",
                            pipeline_name=pipeline_name,
                            added_notifications=schedule_notifications_to_copy,
                        )
                    else:
                        logger.warning(
                            "Failed to add temporary notifications to pipeline for full refresh",
                            pipeline_name=pipeline_name,
                            error=update_result,
                        )

    except Exception as temp_notif_err:
        logger.warning(
            "Failed to add temporary notifications for full refresh monitoring",
            pipeline_name=pipeline_name,
            error=str(temp_notif_err),
        )

    # Call SDK function to perform full refresh (handles pipeline existence check internally)
    refresh_result = pipeline_full_refresh_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_name=pipeline_name,
    )

    # Handle the result
    if refresh_result is None or (hasattr(refresh_result, "update_id") and refresh_result.update_id):
        # Success
        response.status_code = status.HTTP_200_OK
        logger.info(
            "Full refresh started successfully",
            pipeline_name=pipeline_name,
        )

        # Set up background monitoring to remove temporary notifications after completion
        if temp_notifications_added and refresh_result and hasattr(refresh_result, "update_id"):
            import asyncio

            async def cleanup_temp_notifications():
                """Background task to monitor pipeline status and cleanup temporary notifications"""
                try:
                    update_id = refresh_result.update_id
                    max_wait_time = 7200  # 2 hours max wait
                    check_interval = 60  # Check every minute
                    elapsed_time = 0

                    logger.info(
                        "Starting background monitoring for full refresh completion",
                        pipeline_name=pipeline_name,
                        update_id=update_id,
                    )

                    while elapsed_time < max_wait_time:
                        await asyncio.sleep(check_interval)
                        elapsed_time += check_interval

                        try:
                            # Check pipeline update status
                            from datetime import datetime
                            from datetime import timezone

                            from databricks.sdk import WorkspaceClient
                            from dbrx_api.dbrx_auth.token_gen import get_auth_token

                            session_token = get_auth_token(datetime.now(timezone.utc))[0]
                            w_client = WorkspaceClient(host=workspace_url, token=session_token)

                            # Get pipeline to check update status
                            pipeline = w_client.pipelines.get(existing_pipeline.pipeline_id)

                            # Check if the specific update completed
                            if pipeline.latest_updates:
                                for update in pipeline.latest_updates:
                                    if update.update_id == update_id:
                                        state = update.state
                                        if state and hasattr(state, "value"):
                                            state_value = state.value
                                            if state_value in ["COMPLETED", "FAILED", "CANCELED"]:
                                                # Full refresh completed, restore original notifications
                                                logger.info(
                                                    "Full refresh completed, restoring original pipeline notifications",
                                                    pipeline_name=pipeline_name,
                                                    update_id=update_id,
                                                    final_state=state_value,
                                                )

                                                # Restore original notifications
                                                from dbrx_api.jobs.dbrx_pipelines import update_pipeline_notifications

                                                original_alerts = structured_dict_to_pipeline_notifications(
                                                    original_pipeline_notifications
                                                )

                                                restore_result = update_pipeline_notifications(
                                                    workspace_url, pipeline_name, original_alerts
                                                )
                                                if isinstance(restore_result, str):
                                                    logger.error(
                                                        "Failed to restore original pipeline notifications after full refresh",
                                                        pipeline_name=pipeline_name,
                                                        error=restore_result,
                                                    )
                                                else:
                                                    logger.info(
                                                        "Successfully restored original pipeline notifications after full refresh",
                                                        pipeline_name=pipeline_name,
                                                        final_state=state_value,
                                                    )
                                                return
                                        break

                        except Exception as check_err:
                            logger.warning(
                                "Error checking full refresh status",
                                pipeline_name=pipeline_name,
                                update_id=update_id,
                                error=str(check_err),
                            )

                    # Timeout reached, still restore original notifications
                    logger.warning(
                        "Full refresh monitoring timed out, restoring original pipeline notifications",
                        pipeline_name=pipeline_name,
                        update_id=update_id,
                        elapsed_minutes=elapsed_time // 60,
                    )

                    from dbrx_api.jobs.dbrx_pipelines import update_pipeline_notifications

                    original_alerts = structured_dict_to_pipeline_notifications(original_pipeline_notifications)

                    restore_result = update_pipeline_notifications(workspace_url, pipeline_name, original_alerts)
                    if isinstance(restore_result, str):
                        logger.error(
                            "Failed to restore original pipeline notifications after timeout",
                            pipeline_name=pipeline_name,
                            error=restore_result,
                        )
                    else:
                        logger.info(
                            "Successfully restored original pipeline notifications after monitoring timeout",
                            pipeline_name=pipeline_name,
                        )

                except Exception as cleanup_err:
                    logger.error(
                        "Critical error in full refresh notification cleanup",
                        pipeline_name=pipeline_name,
                        error=str(cleanup_err),
                    )

            # Start the background task
            asyncio.create_task(cleanup_temp_notifications())

        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "message": f"Full refresh started successfully for pipeline '{pipeline_name}'",
                "pipeline_name": pipeline_name,
                "action": "full_refresh",
                "status": "started",
            },
        )
    elif isinstance(refresh_result, str):
        # Error returned as string
        if "not an owner" in refresh_result.lower() or "permission denied" in refresh_result.lower():
            logger.warning("Permission denied", pipeline_name=pipeline_name, error=refresh_result)
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Permission denied: {refresh_result}",
            )
        elif "not found" in refresh_result.lower():
            logger.warning("Pipeline not found", pipeline_name=pipeline_name, error=refresh_result)
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=refresh_result,
            )
        elif "did not stop within" in refresh_result.lower():
            logger.error("Pipeline did not stop in time", pipeline_name=pipeline_name, error=refresh_result)
            raise HTTPException(
                status_code=status.HTTP_408_REQUEST_TIMEOUT,
                detail=refresh_result,
            )
        else:
            logger.error("Failed to start full refresh", pipeline_name=pipeline_name, error=refresh_result)
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Failed to start full refresh: {refresh_result}",
            )
    else:
        # Success with response object
        response.status_code = status.HTTP_200_OK
        logger.info(
            "Full refresh started successfully",
            pipeline_name=pipeline_name,
        )
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "message": f"Full refresh started successfully for pipeline '{pipeline_name}'",
                "pipeline_name": pipeline_name,
                "action": "full_refresh",
                "status": "started",
            },
        )
