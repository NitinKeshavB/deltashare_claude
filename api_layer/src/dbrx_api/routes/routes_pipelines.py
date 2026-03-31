import json
from datetime import datetime
from datetime import timezone
from typing import Any
from typing import Literal
from typing import Optional
from typing import Union

from databricks.sdk.service.pipelines import CreatePipelineResponse
from databricks.sdk.service.pipelines import GetPipelineResponse
from dbrx_api.dependencies import get_workspace_url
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
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration as update_pipeline_configuration_sdk
from dbrx_api.schemas.schemas import CreatePipelineRequest
from dbrx_api.schemas.schemas import GetPipelinesQueryParams
from dbrx_api.schemas.schemas import UpdatePipelineConfigurationModel
from dbrx_api.schemas.schemas import UpdatePipelineContinuousModel
from dbrx_api.schemas.schemas import UpdatePipelineLibrariesModel
from dbrx_api.schemas.schemas import UpdatePipelineNotificationsModel
from dbrx_api.workflow.db.repository_pipeline import PipelineRepository
from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Path
from fastapi import Request
from fastapi import Response
from fastapi import status
from fastapi.responses import JSONResponse
from loguru import logger

ROUTER_DBRX_PIPELINES = APIRouter(tags=["Pipelines"])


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


async def _sync_pipeline_to_db(request: Request, pipeline_name: str, workspace_url: str) -> dict:
    """Re-read pipeline from Databricks and sync current state to workflow DB.

    Retries once on failure before giving up. Returns sync status so callers
    can surface drift via response headers.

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
            # Build structured notification dict matching share pack YAML format
            from dbrx_api.workflow.db.pipeline_notification_structured import pipeline_notifications_from_get_spec

            notif_structured = pipeline_notifications_from_get_spec(
                full.spec.notifications if full.spec else None,
            )
            # on_start: DLT has no start alert — carry forward from DB so YAML/API start lists aren't wiped
            try:
                _sync_db_rows = await repo.list_by_pipeline_name(pipeline_name)
                if _sync_db_rows:
                    _matched_row = next(
                        (r for r in _sync_db_rows if str(r.get("databricks_pipeline_id", "")) == pipeline.pipeline_id),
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
            notif_for_upsert: dict | list | None = notif_structured if any(notif_structured.values()) else None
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
            # Detect schedule type from Databricks (continuous vs triggered).
            # Non-continuous pipelines must map to CRON even when spec.trigger is absent
            # (manual / not-yet-scheduled); otherwise carry-forward would leave CONTINUOUS in DB.
            schedule_type: Optional[str] = None
            if full.spec:
                if bool(getattr(full.spec, "continuous", False)):
                    schedule_type = "CONTINUOUS"
                else:
                    schedule_type = "CRON"
            # schedule_type=None only when spec missing → carry forward from DB
            await repo.create_or_upsert_from_api(
                pipeline_name=pipeline_name,
                databricks_pipeline_id=pipeline.pipeline_id,
                source_table=source_table,
                target_table=target_table,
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
    responses={
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {"application/json": {"example": {"detail": "Pipeline not found"}}},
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
    """Get a specific pipeline by name."""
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
    responses={
        status.HTTP_200_OK: {
            "description": "Pipelines fetched successfully",
            "content": {
                "application/json": {
                    "example": {
                        "Message": "Fetched 5 pipelines!",
                        "Pipeline": [],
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
    """List all pipelines or with optional prefix filtering."""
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
    summary="Create DLT Pipeline",
    responses={
        status.HTTP_201_CREATED: {
            "description": "Pipeline created successfully",
            "content": {"application/json": {"example": {"Message": "Pipeline created successfully!"}}},
        },
        status.HTTP_409_CONFLICT: {
            "description": "Pipeline already exists",
            "content": {"application/json": {"example": {"Message": "Pipeline already exists"}}},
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
    Create a new DLT pipeline with validated configuration.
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
            _existing_by_target = await _repo.list_by_target_table(target_table)
            if _existing_by_target:
                _existing_name = _existing_by_target[0].get("pipeline_name", "unknown")
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=(
                        f"A pipeline already exists for target asset '{target_table}': "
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
            _target = config.get("pipelines.target_table", pipeline_name) or pipeline_name
            _keys = config.get("pipelines.keys", "") or ""
            _scd = config.get("pipelines.scd_type", "2") or "2"
            _cluster = create_request.cluster_config.model_dump() if create_request.cluster_config else None
            _schedule_type = "CONTINUOUS" if create_request.continuous else "CRON"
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
                    {
                        "on_success": list(create_request.notifications_list),
                        "on_failure": list(create_request.notifications_list),
                        "on_start": list(create_request.notifications_list),
                    }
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
    responses={
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {"application/json": {"example": {"detail": "Pipeline not found"}}},
        },
        status.HTTP_200_OK: {
            "description": "Pipeline deleted successfully",
            "content": {"application/json": {"example": {"message": "Pipeline deleted successfully"}}},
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

    # Check if pipeline exists and get pipeline object with ID
    existing_pipeline = get_pipeline_by_name_sdk(workspace_url, pipeline_name)
    if not existing_pipeline:
        logger.warning("Pipeline not found for deletion", pipeline_name=pipeline_name)
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found: {pipeline_name}",
        )

    # Extract pipeline_id from the pipeline object
    pipeline_id = existing_pipeline.pipeline_id
    logger.info("Found pipeline for deletion", pipeline_name=pipeline_name, pipeline_id=pipeline_id)

    # Attempt to delete the pipeline using pipeline_id
    delete_result = delete_pipeline_sdk(workspace_url, pipeline_id)

    # Handle the result
    if delete_result is None:
        # Success
        response.status_code = status.HTTP_200_OK
        logger.info("Pipeline deleted successfully", pipeline_name=pipeline_name, pipeline_id=pipeline_id)
        if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
            try:
                from dbrx_api.workflow.db.repository_pipeline import PipelineRepository

                repo = PipelineRepository(request.app.state.domain_db_pool.pool)
                records = await repo.list_by_pipeline_name(pipeline_name)
                for rec in records:
                    await repo.soft_delete(
                        rec["pipeline_id"],
                        deleted_by="api",
                        deletion_reason="Deleted via API (delete pipeline by name)",
                        request_source="api",
                    )
                if records:
                    logger.info(
                        "Soft-deleted pipeline records in data model",
                        pipeline_name=pipeline_name,
                        count=len(records),
                    )
            except Exception as db_err:
                logger.warning(
                    "Failed to soft-delete pipeline in data model (Databricks delete succeeded)",
                    pipeline_name=pipeline_name,
                    error=str(db_err),
                )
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
    responses={
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {"application/json": {"example": {"detail": "Pipeline not found"}}},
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
            "description": "Pipeline configuration updated successfully",
            "content": {"application/json": {"example": {"message": "Pipeline configuration updated successfully"}}},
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
    Update DLT pipeline configuration (partial update for keys and target_table only).

    Updates only the keys and/or target_table in the configuration dictionary.
    Other configuration fields (source_table, scd_type) are immutable after pipeline creation.

    Updateable fields:
    - pipelines.keys: Primary key column(s)
    - pipelines.target_table: Target table name

    **Keys Validation:**
    When updating pipelines.keys, the API automatically validates that all specified keys
    exist as columns in the source table using case-insensitive matching. If any keys are
    invalid, the update will fail with a clear error message listing the invalid keys.

    The configuration will automatically include:
    - pipelines.sequence_by = "_commit_version" (auto-set)
    - pipelines.delete_expr = "_change_type = 'delete'" (auto-set)

    Immutable fields (set during creation, cannot be updated):
    - pipelines.source_table: Source table reference
    - pipelines.scd_type: SCD type (1 or 2)

    **Target table (``pipelines.target_table``):**
    When this field is present, the API resolves a 3-tier UC FQN from the live pipeline
    ``spec.catalog``, ``spec.target`` (schema), and the new table name, then checks the
    workflow database: another active pipeline or any job writing to the same target
    yields **409 Conflict**. If ``domain_db_pool`` is not configured, this check is
    skipped (same as create pipeline target collision behavior).

    Examples:
    - Update only keys: {"pipelines.keys": "new_key_column"}
    - Update only target_table: {"pipelines.target_table": "new_table_name"}
    - Update both: {"pipelines.keys": "id,timestamp", "pipelines.target_table": "updated_table"}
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
    Update DLT pipeline libraries and/or root folder path.

    Updates the library path and/or root folder path for an existing pipeline while preserving
    all other settings (configuration, catalog, target, storage, etc.).

    You can update:
    - Library path only: {"library_path": "/Workspace/.../notebook.py"}
    - Root path only: {"root_path": "/Workspace/.../folder"}
    - Both: {"library_path": "...", "root_path": "..."}

    At least one field must be provided.

    Validation rules:
    - Library path must start with /Workspace/ or /Repos/ and end with .py
    - Root path must start with /Workspace/ or /Repos/ (directory, not a file)

    Note: This operation preserves all existing pipeline settings including:
    - Configuration (pipelines.source_table, pipelines.keys, etc.)
    - Catalog and target schema
    - Storage and serverless settings
    - All other pipeline specifications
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
            "description": "Pipeline notifications added successfully",
            "content": {
                "application/json": {
                    "examples": {
                        "new_recipients_added": {
                            "summary": "New recipients added",
                            "value": {
                                "message": "Pipeline 'my-pipeline' notifications added successfully",
                                "newly_added": ["new-user@example.com", "new-team"],
                                "already_existing": [],
                                "all_notifications": [
                                    "admin@example.com",
                                    "data-team",
                                    "new-user@example.com",
                                    "new-team",
                                ],
                            },
                        },
                        "some_already_exist": {
                            "summary": "Some recipients already exist",
                            "value": {
                                "message": "Pipeline 'my-pipeline' notifications added successfully",
                                "newly_added": ["new-user@example.com"],
                                "already_existing": ["admin@example.com"],
                                "all_notifications": ["admin@example.com", "data-team", "new-user@example.com"],
                            },
                        },
                        "all_already_exist": {
                            "summary": "All recipients already exist",
                            "value": {
                                "message": "All notification recipients already exist for pipeline 'my-pipeline'",
                                "already_existing": ["admin@example.com", "data-team"],
                                "all_notifications": ["admin@example.com", "data-team"],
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
    Add notification recipients to a DLT pipeline.

    Adds new email addresses and/or AD group names to the pipeline's existing
    notification list while preserving all other settings (configuration,
    catalog, target, libraries, storage, etc.).

    This endpoint ADDS to existing notifications (does not replace them).
    If a recipient already exists in the list, it will not be duplicated.

    The notifications list can include:
    - Email addresses (e.g., user@example.com, admin@company.com)
    - AD group names (e.g., data-engineering-team, admin_group, monitoring-alerts)

    At least one recipient to add must be provided.

    Examples:
    - Add single email: {"notifications_list": ["new-user@example.com"]}
    - Add multiple: {"notifications_list": ["user@example.com", "data-team", "monitoring-group"]}
    - Add AD groups: {"notifications_list": ["new-team", "additional-alerts"]}

    Note: This operation preserves all existing pipeline settings including:
    - Configuration (pipelines.source_table, pipelines.keys, etc.)
    - Catalog and target schema
    - Libraries
    - Storage and serverless settings
    - All other pipeline specifications
    - EXISTING notifications (new ones are ADDED to them)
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

    from dbrx_api.workflow.db.pipeline_notification_structured import merge_notification_add
    from dbrx_api.workflow.db.pipeline_notification_structured import pipeline_notifications_from_get_spec
    from dbrx_api.workflow.db.pipeline_notification_structured import structured_dict_to_pipeline_notifications

    # Load existing structured notifications: prefer DB, fallback to Databricks spec
    existing_structured: dict[str, list[str]] = {"on_success": [], "on_failure": [], "on_start": []}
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
                        existing_structured = {
                            "on_success": list(_db_notif.get("on_success") or []),
                            "on_failure": list(_db_notif.get("on_failure") or []),
                            "on_start": list(_db_notif.get("on_start") or []),
                        }
        except Exception:
            pass  # fall through to Databricks spec
    # If DB had nothing, parse from Databricks spec
    if not any(existing_structured.values()):
        existing_structured = pipeline_notifications_from_get_spec(
            full_pipeline.spec.notifications if full_pipeline.spec else None,
        )

    # Determine effective types
    effective_types = notifications_add.notification_type or ["on_success", "on_failure", "on_start"]

    # Merge new emails into affected buckets
    merged_structured = merge_notification_add(
        existing_structured,
        notifications_add.notifications_list,
        effective_types,
    )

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
    sync_result = await _sync_pipeline_to_db(request, pipeline_name, workspace_url)
    if not sync_result.get("synced"):
        response.headers["X-DB-Sync-Status"] = "failed"
    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "message": f"Pipeline '{pipeline_name}' notifications added successfully",
            "notifications": merged_structured,
        },
    )


@ROUTER_DBRX_PIPELINES.put(
    "/pipelines/{pipeline_name}/notifications/remove",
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
                                "detail": "Cannot remove all notifications. At least one recipient must remain or use DELETE to remove all."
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
            "description": "Pipeline notifications removed successfully or not found",
            "content": {
                "application/json": {
                    "examples": {
                        "recipients_removed": {
                            "summary": "Recipients removed successfully",
                            "value": {
                                "message": "Pipeline 'my-pipeline' notifications removed successfully",
                                "removed_notifications": ["user@example.com", "old-team"],
                                "not_found": [],
                                "remaining_notifications": ["admin@example.com", "monitoring-team"],
                            },
                        },
                        "some_not_found": {
                            "summary": "Some recipients not found",
                            "value": {
                                "message": "Pipeline 'my-pipeline' notifications removed successfully",
                                "removed_notifications": ["user@example.com"],
                                "not_found": ["non-existent@example.com"],
                                "remaining_notifications": ["admin@example.com", "data-team"],
                            },
                        },
                        "none_exist": {
                            "summary": "None of the recipients exist",
                            "value": {
                                "message": "None of the specified recipients exist in pipeline 'my-pipeline' notification list",
                                "not_found": ["non-existent@example.com", "fake-team"],
                                "all_notifications": ["admin@example.com", "data-team"],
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
    Remove specific notification recipients from a DLT pipeline.

    Removes specified email addresses and/or AD group names from the pipeline's
    notification list while preserving all other settings (configuration,
    catalog, target, libraries, storage, etc.).

    At least one notification recipient must remain after removal. If you want to
    remove all notifications, the pipeline must have at least 2 recipients before removal.

    The notifications list can include:
    - Email addresses (e.g., user@example.com, admin@company.com)
    - AD group names (e.g., data-engineering-team, admin_group, monitoring-alerts)

    At least one recipient to remove must be provided.

    Examples:
    - Remove single email: {"notifications_list": ["old-user@example.com"]}
    - Remove multiple: {"notifications_list": ["user@example.com", "old-team", "deprecated-group"]}
    - Remove AD groups: {"notifications_list": ["old-team", "deprecated-alerts"]}

    Note: This operation preserves all existing pipeline settings including:
    - Configuration (pipelines.source_table, pipelines.keys, etc.)
    - Catalog and target schema
    - Libraries
    - Storage and serverless settings
    - All other pipeline specifications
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

    from dbrx_api.workflow.db.pipeline_notification_structured import merge_notification_remove
    from dbrx_api.workflow.db.pipeline_notification_structured import pipeline_notifications_from_get_spec
    from dbrx_api.workflow.db.pipeline_notification_structured import structured_dict_to_pipeline_notifications

    # Load existing structured notifications: prefer DB, fallback to Databricks spec
    existing_structured: dict[str, list[str]] = {"on_success": [], "on_failure": [], "on_start": []}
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
                        existing_structured = {
                            "on_success": list(_db_notif.get("on_success") or []),
                            "on_failure": list(_db_notif.get("on_failure") or []),
                            "on_start": list(_db_notif.get("on_start") or []),
                        }
        except Exception:
            pass
    if not any(existing_structured.values()):
        existing_structured = pipeline_notifications_from_get_spec(
            full_pipeline.spec.notifications if full_pipeline.spec else None,
        )

    # Check if pipeline has any notifications at all
    if not any(existing_structured.values()):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="No notifications found for this pipeline",
        )

    # Determine effective types
    effective_types = notifications_remove.notification_type or ["on_success", "on_failure", "on_start"]

    # Remove emails from affected buckets
    merged_structured = merge_notification_remove(
        existing_structured,
        notifications_remove.notifications_list,
        effective_types,
    )

    # Check at least one Databricks recipient remains (on_success or on_failure)
    dbx_remaining = set(merged_structured.get("on_success", [])) | set(merged_structured.get("on_failure", []))
    if not dbx_remaining:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(
                "Cannot remove all notifications. At least one recipient must remain " "in on_success or on_failure."
            ),
        )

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
    sync_result = await _sync_pipeline_to_db(request, pipeline_name, workspace_url)
    if not sync_result.get("synced"):
        response.headers["X-DB-Sync-Status"] = "failed"
    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "message": f"Pipeline '{pipeline_name}' notifications removed successfully",
            "notifications": merged_structured,
        },
    )


@ROUTER_DBRX_PIPELINES.put(
    "/pipelines/{pipeline_name}/continuous",
    responses={
        status.HTTP_409_CONFLICT: {
            "description": "Pipeline managed by share pack; use workflow upload",
            "content": {
                "application/json": {
                    "example": {"detail": _DETAIL_SHARE_PACK_MANAGED_CONTINUOUS},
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
    Update the continuous mode of a DLT pipeline.

    Continuous mode determines how the pipeline processes data:
    - **continuous=True**: Pipeline runs continuously, processing data as it arrives
      - Best for streaming data and real-time processing
      - Pipeline stays active and consumes cluster resources continuously
      - Lower latency for data processing

    - **continuous=False**: Pipeline runs in triggered mode
      - Best for batch processing and scheduled jobs
      - Pipeline only runs when manually triggered or scheduled
      - More cost-effective for periodic data processing
      - Higher latency but better resource utilization

    Examples:
    - Enable continuous mode: {"continuous": true}
    - Switch to triggered mode: {"continuous": false}

    Note: Requires a workflow DB row for this pipeline. Enabling continuous sets compute
    to serverless first, then continuous; the prior serverless/cluster model is stored for
    restore when you disable continuous via this API.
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

    from dbrx_api.jobs.dbrx_schedule import list_schedules as _list_schedules_sdk
    from dbrx_api.jobs.dbrx_schedule import pause_schedule as _pause_schedule_sdk

    update_result: Any = None
    if continuous_update.continuous:
        _, full_pipe, _ = _get_pipeline_with_full_spec(workspace_url, pipeline_name)
        if full_pipe.spec and bool(getattr(full_pipe.spec, "continuous", False)) and bool(full_pipe.spec.serverless):
            update_result = None
        else:
            snap_srv, snap_cc = compute_snapshot_before_continuous_flip(full_pipe)
            await repo.save_pre_continuous_snapshot(pipeline_name, snap_srv, snap_cc, "api")
            # Pause existing schedule jobs before enabling continuous (skip if none)
            try:
                _cont_schedules = _list_schedules_sdk(workspace_url, pipeline_id=workspace_pl.pipeline_id)
                for _sched in _cont_schedules:
                    _sched_job_id = str(_sched.get("job_id", ""))
                    if _sched_job_id:
                        _pause_res = _pause_schedule_sdk(workspace_url, _sched_job_id, paused=True)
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
            update_result = update_pipeline_continuous_with_compute_policy_enable(
                workspace_url,
                pipeline_name,
                tags_fallback,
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
            # Unpause schedule jobs after restoring compute (skip if none)
            try:
                _cont_schedules = _list_schedules_sdk(workspace_url, pipeline_id=workspace_pl.pipeline_id)
                for _sched in _cont_schedules:
                    _sched_job_id = str(_sched.get("job_id", ""))
                    _cs = _sched.get("cron_schedule") or {}
                    _raw_pause = str(_cs.get("pause_status") or "")
                    if _sched_job_id and "PAUSED" in _raw_pause.upper():
                        _unpause_res = _pause_schedule_sdk(workspace_url, _sched_job_id, paused=False)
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
            "description": "Full refresh started successfully",
            "content": {
                "application/json": {
                    "examples": {
                        "immediate_start": {
                            "summary": "Pipeline was idle, full refresh started immediately",
                            "value": {
                                "message": "Full refresh started successfully for pipeline 'my-pipeline'",
                                "pipeline_name": "my-pipeline",
                                "action": "full_refresh",
                                "status": "started",
                            },
                        },
                        "stopped_then_started": {
                            "summary": "Pipeline was running, stopped and then full refresh started",
                            "value": {
                                "message": "Full refresh started successfully for pipeline 'my-pipeline'",
                                "pipeline_name": "my-pipeline",
                                "action": "full_refresh",
                                "status": "started",
                                "note": "Pipeline was stopped before starting full refresh",
                            },
                        },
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
    Perform a full refresh of a DLT pipeline.

    A full refresh will:
    - Recompute all tables from scratch
    - Drop all existing data in target tables
    - Re-read all source data
    - Rebuild all derived tables

    **Behavior:**
    - If the pipeline is **IDLE/STOPPED**: Full refresh starts immediately
    - If the pipeline is **RUNNING/STARTING/STOPPING**: Pipeline is stopped first, then full refresh starts
    - Maximum wait time: 10 minutes (600 seconds) for pipeline to stop

    **Use Cases:**
    - Schema changes that require data rebuild
    - Data quality issues requiring complete reprocessing
    - Testing with fresh data
    - Recovering from corrupted state

    **Warning:**
    - This operation will **delete all existing data** in target tables
    - Full refresh can take significant time depending on data volume
    - The pipeline will be unavailable during the refresh

    **Note:**
    This endpoint does not require a request body. All pipeline configurations
    are preserved - only the data is refreshed.

    Examples:
    - Start full refresh: `POST /pipelines/my-pipeline/full-refresh`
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
