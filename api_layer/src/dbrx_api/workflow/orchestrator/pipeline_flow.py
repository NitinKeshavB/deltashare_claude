"""
Unified pipeline provisioning for workflow (strategy-agnostic).

- If pipeline exists: update configuration and schedule; record for rollback (created + updated).
- If pipeline does not exist: create pipeline, create schedule if non-continuous; record for rollback.
- On any failure: roll back all pipeline changes (delete created, restore updated) and raise.
"""

import asyncio
import copy
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple
from uuid import uuid4

from dbrx_api.dltshr.share import add_data_object_to_share
from dbrx_api.jobs.dbrx_pipelines import create_dlt_pipeline_cluster
from dbrx_api.jobs.dbrx_pipelines import create_dlt_pipeline_serverless
from dbrx_api.jobs.dbrx_pipelines import delete_pipeline
from dbrx_api.jobs.dbrx_pipelines import find_pipelines_by_source_and_target
from dbrx_api.jobs.dbrx_pipelines import get_pipeline_by_name
from dbrx_api.jobs.dbrx_pipelines import list_pipelines_with_search_criteria
from dbrx_api.jobs.dbrx_pipelines import trigger_and_wait_pipeline_refresh
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration
from dbrx_api.jobs.dbrx_schedule import create_schedule_for_pipeline
from dbrx_api.jobs.dbrx_schedule import delete_schedule_for_pipeline
from dbrx_api.jobs.dbrx_schedule import list_schedules
from dbrx_api.jobs.dbrx_schedule import update_schedule_for_pipeline
from dbrx_api.jobs.dbrx_schedule import update_timezone_for_schedule
from dbrx_api.workflow.db.repository_pipeline import PipelineRepository
from dbrx_api.workflow.orchestrator.share_flow import _assets_to_objects_dict
from loguru import logger


def _resolve_source_asset(pipeline_config: Dict[str, Any], pipeline_name: str) -> str:
    """Extract source_asset from v2.0 (source_asset) or v1.0 (schedule key)."""
    source_asset = pipeline_config.get("source_asset")
    if source_asset and str(source_asset).strip():
        return str(source_asset).strip()
    schedule = pipeline_config.get("schedule", {})
    if isinstance(schedule, dict):
        schedule_keys = [k for k in schedule.keys() if k not in ("cron", "timezone", "action")]
        if len(schedule_keys) == 1:
            return str(schedule_keys[0]).strip()
    raise ValueError(
        f"Pipeline '{pipeline_name}': Cannot determine source_asset. "
        "Use v2.0 format with explicit source_asset or v1.0 schedule with single asset key."
    )


def _extract_cron_timezone(
    pipeline_config: Dict[str, Any],
    pipeline_name: str,
) -> Tuple[str, str]:
    """Extract (cron_expression, timezone) from schedule; empty cron if continuous."""
    schedule = pipeline_config.get("schedule")
    if isinstance(schedule, str) and str(schedule).strip().lower() == "continuous":
        return "", "UTC"
    if isinstance(schedule, dict):
        cron = schedule.get("cron") or ""
        tz = schedule.get("timezone", "UTC") or "UTC"
        if not cron:
            schedule_keys = [k for k in schedule.keys() if k not in ("cron", "timezone", "action")]
            if len(schedule_keys) == 1:
                nested = schedule.get(schedule_keys[0])
                if isinstance(nested, dict):
                    cron = nested.get("cron", "")
                    tz = nested.get("timezone", "UTC") or "UTC"
        return (cron.strip(), tz)
    return "", "UTC"


def _config_dict_to_list(config: Dict[str, Any]) -> List[Dict[str, str]]:
    """Convert configuration dict to list of key-value for pipelines.update API."""
    if not config:
        return []
    return [{"key": k, "value": str(v)} for k, v in config.items()]


def _rollback_pipelines(
    rollback_list: List[Tuple[str, ...]],
    workspace_url: str,
) -> None:
    """Roll back pipeline changes in reverse order. 'created' -> delete; 'updated' -> restore."""
    for item in reversed(rollback_list):
        kind = item[0]
        _ws = item[1]
        _pipeline_id = item[2]
        _pipeline_name = item[3]

        if kind == "created":
            try:
                del_result = delete_schedule_for_pipeline(
                    dltshr_workspace_url=_ws,
                    pipeline_id=_pipeline_id,
                )
                if isinstance(del_result, str) and "error" in del_result.lower():
                    logger.warning(f"Rollback: schedule delete for {_pipeline_name}: {del_result}")
                else:
                    logger.info(f"Rollback: deleted schedule(s) for pipeline {_pipeline_name}")
            except Exception as e:
                logger.error(f"Rollback: failed to delete schedule for {_pipeline_name}: {e}")
            try:
                result = delete_pipeline(dltshr_workspace_url=_ws, pipeline_id=_pipeline_id)
                if result is not None:
                    logger.error(f"Rollback: failed to delete pipeline {_pipeline_name}: {result}")
                else:
                    logger.info(f"Rollback: deleted pipeline {_pipeline_name}")
            except Exception as e:
                logger.error(f"Rollback: failed to delete pipeline {_pipeline_name}: {e}")
            continue

        if kind == "updated":
            # item: ("updated", ws, pipeline_id, pipeline_name, prev_config, prev_catalog,
            #        prev_target, prev_libraries, prev_notifications, prev_tags, prev_serverless,
            #        prev_job_id, prev_cron, prev_timezone)
            if len(item) < 14:
                logger.warning(f"Rollback: invalid 'updated' tuple for {_pipeline_name}, skipping")
                continue
            prev_config = item[4]
            prev_catalog = item[5]
            prev_target = item[6]
            prev_libraries = item[7]
            prev_notifications = item[8]
            prev_tags = item[9]
            prev_serverless = item[10]
            prev_job_id = item[11]
            prev_cron = item[12]
            prev_timezone = item[13]
            config_list = (
                _config_dict_to_list(prev_config) if isinstance(prev_config, dict) else list(prev_config or [])
            )
            try:
                res = update_pipeline_target_configuration(
                    dltshr_workspace_url=_ws,
                    pipeline_id=_pipeline_id,
                    pipeline_name=_pipeline_name,
                    configuration=config_list,
                    catalog=prev_catalog,
                    target=prev_target,
                    libraries=prev_libraries,
                    notifications=prev_notifications,
                    tags=prev_tags,
                    serverless=prev_serverless,
                )
                if isinstance(res, str):
                    logger.error(f"Rollback: failed to restore pipeline {_pipeline_name}: {res}")
                else:
                    logger.info(f"Rollback: restored pipeline config for {_pipeline_name}")
            except Exception as e:
                logger.error(f"Rollback: failed to restore pipeline {_pipeline_name}: {e}")
            if prev_job_id and (prev_cron or prev_timezone):
                try:
                    update_schedule_for_pipeline(
                        dltshr_workspace_url=_ws,
                        job_id=prev_job_id,
                        cron_expression=prev_cron or "",
                    )
                    update_timezone_for_schedule(
                        dltshr_workspace_url=_ws,
                        job_id=prev_job_id,
                        time_zone=prev_timezone or "UTC",
                    )
                    logger.info(f"Rollback: restored schedule for pipeline {_pipeline_name}")
                except Exception as e:
                    logger.error(f"Rollback: failed to restore schedule for {_pipeline_name}: {e}")


def _create_pipeline_and_schedule(
    workspace_url: str,
    share_name: str,
    share_config: Dict[str, Any],
    pipeline_config: Dict[str, Any],
    pipeline_name: str,
    created_resources: Dict[str, List],
) -> Tuple[Optional[str], Optional[Dict[str, Any]]]:
    """
    Create pipeline and optional schedule. Returns (databricks_pipeline_id, db_entry) or (None, None) on skip.
    Raises on failure. Does not append to rollback list (caller does).
    """
    delta_share_config = share_config.get("delta_share") or {}
    source_asset = _resolve_source_asset(pipeline_config, pipeline_name)
    target_asset = pipeline_config.get("target_asset") or source_asset.split(".")[-1]

    target_catalog = pipeline_config.get("ext_catalog_name") or delta_share_config.get("ext_catalog_name")
    target_schema = pipeline_config.get("ext_schema_name") or delta_share_config.get("ext_schema_name")
    if not target_catalog or not target_schema:
        raise ValueError(f"Pipeline '{pipeline_name}': delta_share must contain ext_catalog_name and ext_schema_name.")

    configuration = {
        "pipelines.source_table": source_asset,
        "pipelines.target_table": target_asset,
        "pipelines.keys": pipeline_config.get("key_columns", ""),
        "pipelines.scd_type": pipeline_config.get("scd_type", "2"),
    }

    if pipeline_config.get("serverless", True):
        result = create_dlt_pipeline_serverless(
            dltshr_workspace_url=workspace_url,
            pipeline_name=pipeline_name,
            target_catalog_name=target_catalog,
            target_schema_name=target_schema,
            configuration=configuration,
            notifications_list=pipeline_config.get("notification", []),
            tags=pipeline_config.get("tags", {}),
            serverless=True,
        )
    else:
        result = create_dlt_pipeline_cluster(
            dltshr_workspace_url=workspace_url,
            pipeline_name=pipeline_name,
            target_catalog_name=target_catalog,
            target_schema_name=target_schema,
            configuration=configuration,
            notifications_list=pipeline_config.get("notification", []),
            tags=pipeline_config.get("tags", {}),
            cluster_config=pipeline_config.get("cluster_config"),
        )

    if isinstance(result, str):
        err_lower = result.lower()
        if any(k in err_lower for k in ["already exists", "already present", "duplicate"]):
            logger.warning(f"Pipeline {pipeline_name} already exists, treating as update")
            pipelines_list = list_pipelines_with_search_criteria(
                dltshr_workspace_url=workspace_url,
                filter_expr=pipeline_name,
            )
            existing_pipeline_id = None
            for p in pipelines_list:
                if p.name == pipeline_name:
                    existing_pipeline_id = p.pipeline_id
                    break
            if not existing_pipeline_id:
                raise RuntimeError(f"Pipeline '{pipeline_name}' reported as existing but could not be found")

            cron_expr, tz = _extract_cron_timezone(pipeline_config, pipeline_name)
            db_entry = {
                "action": "already_exists",
                "share_name": share_name,
                "pipeline_name": pipeline_name,
                "databricks_pipeline_id": existing_pipeline_id,
                "asset_name": target_asset,
                "source_table": source_asset,
                "target_table": target_asset,
                "scd_type": pipeline_config.get("scd_type", "2"),
                "key_columns": pipeline_config.get("key_columns", ""),
                "schedule_type": "CRON" if cron_expr else "CONTINUOUS",
                "cron_expression": cron_expr,
                "timezone": tz,
                "serverless": pipeline_config.get("serverless", False),
                "tags": pipeline_config.get("tags"),
                "notification_emails": pipeline_config.get("notification", []),
            }

            return existing_pipeline_id, db_entry
        raise RuntimeError(f"Failed to create pipeline {pipeline_name}: {result}")

    pipeline_id = result.pipeline_id
    created_resources["pipelines"].append(pipeline_name)

    cron_expr, timezone = _extract_cron_timezone(pipeline_config, pipeline_name)
    if cron_expr:
        job_name = f"{pipeline_name}_schedule"
        schedule_result = create_schedule_for_pipeline(
            dltshr_workspace_url=workspace_url,
            job_name=job_name,
            pipeline_id=pipeline_id,
            cron_expression=cron_expr,
            time_zone=timezone,
            paused=False,
            email_notifications=pipeline_config.get("notification", []),
            tags=pipeline_config.get("tags", {}),
            description=pipeline_config.get("description"),
        )
        if isinstance(schedule_result, str):
            if "already exists" in schedule_result.lower():
                logger.info(
                    "Schedule %s already exists for %s, updating cron/timezone",
                    job_name,
                    pipeline_name,
                )
                schedules_after, _ = list_schedules(
                    dltshr_workspace_url=workspace_url,
                    pipeline_id=pipeline_id,
                )
                if schedules_after:
                    update_schedule_for_pipeline(
                        dltshr_workspace_url=workspace_url,
                        job_id=schedules_after[0]["job_id"],
                        cron_expression=cron_expr,
                    )
                    update_timezone_for_schedule(
                        dltshr_workspace_url=workspace_url,
                        job_id=schedules_after[0]["job_id"],
                        time_zone=timezone,
                    )
                    created_resources.setdefault("schedules", []).append(f"{pipeline_name} (schedule updated)")
                else:
                    created_resources.setdefault("schedules", []).append(f"{pipeline_name} (created)")
            elif "error" in schedule_result.lower():
                raise RuntimeError(f"Failed to create schedule for {pipeline_name}: {schedule_result}")
            else:
                created_resources.setdefault("schedules", []).append(f"{pipeline_name} (created)")
        else:
            created_resources.setdefault("schedules", []).append(f"{pipeline_name} (created)")

    pipeline_id_db = uuid4()
    db_entry = {
        "action": "created",
        "pipeline_id": pipeline_id_db,
        "share_name": share_name,
        "pipeline_name": pipeline_name,
        "databricks_pipeline_id": pipeline_id,
        "asset_name": target_asset,
        "source_table": source_asset,
        "target_table": target_asset,
        "scd_type": pipeline_config.get("scd_type", "2"),
        "key_columns": pipeline_config.get("key_columns", ""),
        "schedule_type": "CRON" if cron_expr else "CONTINUOUS",
        "cron_expression": cron_expr,
        "timezone": timezone,
        "serverless": pipeline_config.get("serverless", False),
        "tags": pipeline_config.get("tags", {}),
        "notification_emails": pipeline_config.get("notification", []),
    }

    return pipeline_id, db_entry


def _update_pipeline_and_schedule(
    workspace_url: str,
    pipeline_name: str,
    pipeline_id: str,
    pipeline_config: Dict[str, Any],
    share_config: Dict[str, Any],
    share_name: str,
    created_resources: Dict[str, List],
) -> Dict[str, Any]:
    """Update existing pipeline configuration and schedule; return db_entry for deferred DB write."""
    existing = get_pipeline_by_name(
        dltshr_workspace_url=workspace_url,
        pipeline_name=pipeline_name,
    )
    if not existing or not existing.spec:
        raise RuntimeError(f"Pipeline {pipeline_name} has no spec")

    existing_config = dict(existing.spec.configuration) if existing.spec.configuration else {}
    existing_source = existing_config.get("pipelines.source_table")
    new_source = pipeline_config.get("source_asset")
    if new_source and existing_source and new_source != existing_source:
        raise ValueError(
            f"Cannot change source_asset for pipeline '{pipeline_name}'. "
            "Source asset is immutable; delete and recreate to change it."
        )

    new_target = pipeline_config.get("target_asset") or (existing_source.split(".")[-1] if existing_source else "")
    new_keys = pipeline_config.get("key_columns") or existing_config.get("pipelines.keys", "")
    configuration = existing_config.copy()
    configuration["pipelines.target_table"] = new_target
    configuration["pipelines.keys"] = new_keys

    delta_share = share_config.get("delta_share", {})
    ext_catalog = (
        pipeline_config.get("ext_catalog_name")
        or delta_share.get("ext_catalog_name")
        or (existing.spec.catalog if existing.spec else None)
    )
    ext_schema = (
        pipeline_config.get("ext_schema_name")
        or delta_share.get("ext_schema_name")
        or (existing.spec.target if existing.spec else None)
    )
    libraries = existing.spec.libraries if existing.spec else None

    # Notifications: only apply when explicitly provided in YAML (non-empty list).
    # When absent/empty, preserve existing Databricks notifications to avoid clearing them.
    notifications_list = pipeline_config.get("notification", [])
    if notifications_list:
        from databricks.sdk.service.pipelines import Notifications

        notifications = [
            Notifications(
                email_recipients=notifications_list,
                alerts=[
                    "on-update-failure",
                    "on-update-fatal-failure",
                    "on-update-success",
                    "on-flow-failure",
                ],
            )
        ]
    else:
        # Preserve existing notifications — treat absent/empty list as "no change"
        notifications = (
            existing.spec.notifications if existing.spec and getattr(existing.spec, "notifications", None) else None
        )

    # Tags: only apply when explicitly provided in YAML (non-None).
    # When absent, preserve existing Databricks tags to avoid clearing them.
    tags_from_yaml = pipeline_config.get("tags")
    if tags_from_yaml is not None:
        effective_tags = tags_from_yaml
    else:
        # Preserve existing tags from Databricks clusters — treat absent as "no change"
        effective_tags = None
        _spec = existing.spec
        if _spec and getattr(_spec, "clusters", None) and len(_spec.clusters) > 0:
            _ct = getattr(_spec.clusters[0], "custom_tags", None)
            effective_tags = dict(_ct) if _ct else None

    result = update_pipeline_target_configuration(
        dltshr_workspace_url=workspace_url,
        pipeline_id=pipeline_id,
        pipeline_name=pipeline_name,
        configuration=configuration,
        catalog=ext_catalog,
        target=ext_schema,
        libraries=libraries,
        notifications=notifications,
        tags=effective_tags,
        serverless=pipeline_config.get("serverless"),
    )
    if isinstance(result, str):
        raise RuntimeError(f"Failed to update pipeline {pipeline_name}: {result}")

    created_resources["pipelines"].append(f"{pipeline_name} (updated)")

    cron_expr, timezone = _extract_cron_timezone(pipeline_config, pipeline_name)
    schedules, _ = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
    if cron_expr:
        if not schedules:
            job_name = f"{pipeline_name}_schedule"
            create_result = create_schedule_for_pipeline(
                dltshr_workspace_url=workspace_url,
                job_name=job_name,
                pipeline_id=pipeline_id,
                cron_expression=cron_expr,
                time_zone=timezone,
                paused=False,
                email_notifications=pipeline_config.get("notification", []),
                tags=pipeline_config.get("tags", {}),
                description=pipeline_config.get("description"),
            )
            if isinstance(create_result, str) and "already exists" in create_result.lower():
                logger.info(
                    "Schedule %s already exists for %s, updating cron/timezone",
                    job_name,
                    pipeline_name,
                )
                schedules, _ = list_schedules(
                    dltshr_workspace_url=workspace_url,
                    pipeline_id=pipeline_id,
                )
                if schedules:
                    update_schedule_for_pipeline(
                        dltshr_workspace_url=workspace_url,
                        job_id=schedules[0]["job_id"],
                        cron_expression=cron_expr,
                    )
                    update_timezone_for_schedule(
                        dltshr_workspace_url=workspace_url,
                        job_id=schedules[0]["job_id"],
                        time_zone=timezone,
                    )
            created_resources.setdefault("schedules", []).append(f"{pipeline_name} (schedule created)")
        else:
            job_id = schedules[0]["job_id"]
            update_schedule_for_pipeline(
                dltshr_workspace_url=workspace_url,
                job_id=job_id,
                cron_expression=cron_expr,
            )
            update_timezone_for_schedule(
                dltshr_workspace_url=workspace_url,
                job_id=job_id,
                time_zone=timezone,
            )
            created_resources.setdefault("schedules", []).append(f"{pipeline_name} (schedule updated)")

    source_asset = _resolve_source_asset(pipeline_config, pipeline_name)
    target_asset = pipeline_config.get("target_asset") or source_asset.split(".")[-1]
    db_entry = {
        "action": "updated",
        "share_name": share_name,
        "pipeline_name": pipeline_name,
        "databricks_pipeline_id": pipeline_id,
        "asset_name": target_asset,
        "source_table": source_asset,
        "target_table": target_asset,
        "scd_type": pipeline_config.get("scd_type", "2"),
        "key_columns": pipeline_config.get("key_columns", ""),
        "schedule_type": "CRON" if cron_expr else "CONTINUOUS",
        "cron_expression": cron_expr,
        "timezone": timezone,
        "serverless": pipeline_config.get("serverless", False),
        "tags": pipeline_config.get("tags"),
        "notification_emails": pipeline_config.get("notification", []),
    }

    return db_entry


async def ensure_pipelines(
    workspace_url: str,
    shares_config: List[Dict[str, Any]],
    rollback_list: List[Tuple[str, ...]],
    db_entries: List[Dict[str, Any]],
    created_resources: Optional[Dict[str, List]] = None,
) -> None:
    """
    Ensure all pipelines exist with desired config and schedules (strategy-agnostic).
    Databricks operations only — no DB writes. Populates mutable rollback_list and db_entries.
    On failure, raises without rollback — the orchestrator handles all rollback.

    Raises:
        Exception: On first pipeline create/update failure (orchestrator handles rollback).
    """
    if created_resources is None:
        created_resources = {"pipelines": [], "schedules": []}

    for share_config in shares_config:
        share_name = share_config.get("name", "")
        pipelines = share_config.get("pipelines", [])
        if not pipelines:
            continue

        for pipeline_config in pipelines:
            if not isinstance(pipeline_config, dict):
                continue
            pipeline_name = pipeline_config.get("name_prefix") or pipeline_config.get("name")
            if not pipeline_name:
                continue
            pipeline_name = str(pipeline_name).strip()

            logger.info(f"Ensuring pipeline: {pipeline_name}")

            existing = get_pipeline_by_name(
                dltshr_workspace_url=workspace_url,
                pipeline_name=pipeline_name,
            )

            if existing is None:
                pipeline_id, db_entry = _create_pipeline_and_schedule(
                    workspace_url=workspace_url,
                    share_name=share_name,
                    share_config=share_config,
                    pipeline_config=pipeline_config,
                    pipeline_name=pipeline_name,
                    created_resources=created_resources,
                )
                if pipeline_id:
                    rollback_list.append(("created", workspace_url, pipeline_id, pipeline_name))
                if db_entry:
                    db_entries.append(db_entry)
            else:
                pipeline_id = existing.pipeline_id
                # Capture previous state for rollback if a later step fails
                spec = existing.spec
                prev_config = copy.deepcopy(dict(spec.configuration)) if spec and spec.configuration else {}
                prev_catalog = spec.catalog if spec else None
                prev_target = spec.target if spec else None
                prev_libraries = copy.deepcopy(spec.libraries) if spec and spec.libraries else None
                prev_notifications = (
                    copy.deepcopy(spec.notifications) if spec and getattr(spec, "notifications", None) else None
                )
                prev_tags = None
                if spec and getattr(spec, "clusters", None) and len(spec.clusters) > 0:
                    ct = getattr(spec.clusters[0], "custom_tags", None)
                    prev_tags = dict(ct) if ct else None
                prev_serverless = getattr(spec, "serverless", None) if spec else None
                schedules, _ = list_schedules(
                    dltshr_workspace_url=workspace_url,
                    pipeline_id=pipeline_id,
                )
                prev_job_id = schedules[0]["job_id"] if schedules else None
                prev_cron = ""
                prev_timezone = "UTC"
                if schedules and schedules[0].get("cron_schedule"):
                    cs = schedules[0]["cron_schedule"]
                    prev_cron = cs.get("cron_expression") or ""
                    prev_timezone = cs.get("timezone") or "UTC"
                rollback_list.append(
                    (
                        "updated",
                        workspace_url,
                        pipeline_id,
                        pipeline_name,
                        prev_config,
                        prev_catalog,
                        prev_target,
                        prev_libraries,
                        prev_notifications,
                        prev_tags,
                        prev_serverless,
                        prev_job_id,
                        prev_cron,
                        prev_timezone,
                    )
                )
                db_entry = _update_pipeline_and_schedule(
                    workspace_url=workspace_url,
                    pipeline_name=pipeline_name,
                    pipeline_id=pipeline_id,
                    pipeline_config=pipeline_config,
                    share_config=share_config,
                    share_name=share_name,
                    created_resources=created_resources,
                )
                db_entries.append(db_entry)


async def delete_pipelines_for_removed_assets(
    workspace_url: str,
    share_name: str,
    removed_assets: List[str],
    pipeline_repo: Optional[PipelineRepository] = None,
    ext_catalog_name: Optional[str] = None,
    ext_schema_name: Optional[str] = None,
    share_repo: Optional[Any] = None,
) -> List[str]:
    """Delete DLT pipelines (and their schedules) for assets removed from a share.

    Strategy: DB-first, Databricks API fallback.
    1. Query the DB pipeline table via pipeline_repo to find pipeline records for this
       share + source_table combination — uses the stored databricks_pipeline_id directly.
    2. For any removed assets not found in the DB, fall back to scanning Databricks pipelines
       filtered by source_table AND (if available) ext_catalog_name + ext_schema_name.

    The DB-first approach is preferred: it is fast (indexed query), reliable (no N+1 Databricks
    API calls), and scoped to this share via share_id FK. The Databricks fallback handles cases
    where the pipeline was created outside a share pack (no DB record).

    Args:
        workspace_url: Databricks workspace URL
        share_name: Share name — used to scope the DB lookup to this share only
        removed_assets: Full source asset names being removed (e.g. catalog.schema.table)
        pipeline_repo: PipelineRepository instance for DB-first lookup (optional)
        ext_catalog_name: Share's target catalog — used only for Databricks API fallback scope
        ext_schema_name: Share's target schema — used only for Databricks API fallback scope

    Returns:
        List of pipeline names that were deleted.
    """
    if not removed_assets:
        return []

    {a.strip().lower() for a in removed_assets if a}
    deleted: List[str] = []
    assets_not_in_db: List[str] = list(removed_assets)  # start with all; remove as DB matches found

    # ── Phase 1: DB-first lookup ────────────────────────────────────────────────
    if pipeline_repo is not None:
        try:
            db_pipelines = await pipeline_repo.list_by_share_name(share_name)
        except Exception as db_err:
            logger.warning(f"DB lookup for pipelines failed, will use Databricks fallback: {db_err}")
            db_pipelines = []

        assets_not_in_db = []
        for asset in removed_assets:
            asset_lower = asset.strip().lower()
            matches = [p for p in db_pipelines if (p.get("source_table") or "").strip().lower() == asset_lower]
            if not matches:
                logger.debug(f"No DB record for removed asset '{asset}' in share '{share_name}' — will try Databricks")
                assets_not_in_db.append(asset)
                continue

            for row in matches:
                dbrx_pipeline_id = row.get("databricks_pipeline_id")
                pipeline_name = row.get("pipeline_name") or dbrx_pipeline_id
                if not dbrx_pipeline_id:
                    logger.warning(
                        f"DB record for pipeline '{pipeline_name}' has no databricks_pipeline_id — skipping"
                    )
                    continue

                logger.info(f"Found pipeline '{pipeline_name}' via DB for removed asset '{asset}'")
                await _delete_single_pipeline(
                    workspace_url,
                    dbrx_pipeline_id,
                    pipeline_name,
                    asset,
                    deleted,
                    pipeline_repo=pipeline_repo,
                    current_pipeline_db_id=row.get("pipeline_id"),
                    share_repo=share_repo,
                    current_share_name=share_name,
                )

    # ── Phase 2: Databricks API fallback (for assets not found in DB) ───────────
    if assets_not_in_db:
        if not ext_catalog_name or not ext_schema_name:
            logger.warning(
                f"Cannot find pipelines for {len(assets_not_in_db)} removed asset(s) via Databricks API: "
                "delta_share.ext_catalog_name and ext_schema_name are required to safely scope the search "
                "to this share only. Add them to the share's delta_share config."
            )
        else:
            logger.info(
                f"Databricks fallback: searching for pipelines for {len(assets_not_in_db)} asset(s) "
                f"not found in DB: {assets_not_in_db}"
            )
            matched = find_pipelines_by_source_and_target(
                dltshr_workspace_url=workspace_url,
                source_tables=assets_not_in_db,
                ext_catalog_name=ext_catalog_name,
                ext_schema_name=ext_schema_name,
            )
            for pipeline in matched:
                dbrx_pipeline_id = pipeline.pipeline_id
                pipeline_name = pipeline.name or dbrx_pipeline_id
                source_table = (
                    (pipeline.spec.configuration or {}).get("pipelines.source_table", "unknown")
                    if pipeline.spec
                    else "unknown"
                )
                await _delete_single_pipeline(
                    workspace_url,
                    dbrx_pipeline_id,
                    pipeline_name,
                    source_table,
                    deleted,
                    pipeline_repo=pipeline_repo,
                    share_repo=share_repo,
                    current_share_name=share_name,
                )

    return deleted


async def _delete_single_pipeline(
    workspace_url: str,
    pipeline_id: str,
    pipeline_name: str,
    source_table: str,
    deleted: List[str],
    pipeline_repo: Optional[PipelineRepository] = None,
    current_pipeline_db_id: Optional[Any] = None,
    share_repo: Optional[Any] = None,
    current_share_name: Optional[str] = None,
) -> None:
    """Delete schedule + pipeline for one pipeline; appends name to deleted on success.

    Cross-share protection: checks if any OTHER active DB record references the
    same databricks_pipeline_id.  If so, the Databricks pipeline is kept alive
    and only the current share's DB record is soft-deleted.

    Both paths (cross-share protected AND full delete) always soft-delete the
    DB record for the current share.
    """
    # ── Cross-share protection (databricks_pipeline_id-based) ────────────────
    if pipeline_repo is not None and pipeline_id:
        try:
            all_records = await pipeline_repo.list_by_databricks_pipeline_id(pipeline_id, include_deleted=False)
            # Records belonging to OTHER shares (not the one being updated)
            other_share_records = [rec for rec in all_records if rec.get("pipeline_id") != current_pipeline_db_id]
            if other_share_records:
                logger.info(
                    f"Pipeline '{pipeline_name}': databricks_pipeline_id '{pipeline_id}' "
                    f"is referenced by {len(other_share_records)} other active DB record(s). "
                    "Keeping in Databricks (cross-share protection). "
                    "Soft-deleting DB record for this share only."
                )
                # Soft-delete the current share's DB record
                if current_pipeline_db_id:
                    try:
                        await pipeline_repo.soft_delete(
                            entity_id=current_pipeline_db_id,
                            deleted_by="orchestrator",
                            deletion_reason=f"Asset removed from share '{current_share_name}'",
                            request_source="share_pack",
                        )
                        logger.info(
                            f"Soft-deleted DB record for pipeline '{pipeline_name}' " f"(share '{current_share_name}')"
                        )
                    except Exception as sd_err:
                        logger.warning(f"Failed to soft-delete DB record for pipeline '{pipeline_name}': {sd_err}")
                deleted.append(pipeline_name)
                return
        except Exception as check_err:
            logger.warning(
                f"Cross-share check failed for pipeline '{pipeline_name}': {check_err}. "
                "Skipping Databricks deletion for safety."
            )
            return

    try:
        delete_schedule_for_pipeline(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
        logger.info(f"Deleted schedule(s) for pipeline '{pipeline_name}'")
    except Exception as e:
        logger.warning(f"Could not delete schedule for pipeline '{pipeline_name}': {e}")

    try:
        result = delete_pipeline(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
        if isinstance(result, str):
            logger.warning(f"Pipeline delete warning for '{pipeline_name}': {result}")
        else:
            logger.success(f"Deleted pipeline '{pipeline_name}' (source_table={source_table})")
            deleted.append(pipeline_name)
    except Exception as e:
        logger.error(f"Failed to delete pipeline '{pipeline_name}': {e}")

    # Soft-delete the DB record for this share after Databricks deletion
    if pipeline_repo is not None and current_pipeline_db_id:
        try:
            await pipeline_repo.soft_delete(
                entity_id=current_pipeline_db_id,
                deleted_by="orchestrator",
                deletion_reason=f"Pipeline deleted from share '{current_share_name}'",
                request_source="share_pack",
            )
            logger.info(f"Soft-deleted DB record for pipeline '{pipeline_name}' " f"(share '{current_share_name}')")
        except Exception as sd_err:
            logger.warning(f"Failed to soft-delete DB record for pipeline '{pipeline_name}': {sd_err}")


async def check_and_sync_pipelines_for_added_assets(
    workspace_url: str,
    added_assets_per_share: List[Dict[str, Any]],
    pipeline_db_entries: List[Dict[str, Any]],
    pipeline_repo: Optional[PipelineRepository] = None,
) -> None:
    """Verify that every newly added share asset has a DLT pipeline.

    For each asset in added_assets_per_share:
    1. Skip if already covered by pipeline_db_entries (YAML pipeline config processed
       by ensure_pipelines).
    2. Check the DB (pipeline_repo) for an existing record matching share + source_table.
       If found, the asset is already tracked — log and skip.
    3. Check Databricks API for an existing pipeline (requires ext_catalog_name +
       ext_schema_name for safe scoping). If found, append a minimal entry to
       pipeline_db_entries so the record is created/updated in the DB write step.
    4. If not found anywhere: collect the asset as missing.

    After processing all assets, if any are missing, raises ValueError with a clear
    message listing every share + asset that needs a pipeline config. The caller's
    existing try/except rollback block handles undoing all Databricks changes.

    Raises:
        ValueError: If one or more newly added assets have no pipeline in YAML, DB,
                    or Databricks. Rolling back share/pipeline/recipient changes is the
                    caller's responsibility (handled by the provisioning orchestrators).
    """
    if not added_assets_per_share:
        return

    # Build set of (share_name, source_table_lower) already covered by YAML pipeline config
    covered: set = {
        (e.get("share_name", ""), (e.get("source_table") or "").strip().lower())
        for e in pipeline_db_entries
        if e.get("source_table")
    }

    # missing: {share_name: [asset, ...]}
    missing: Dict[str, List[str]] = {}

    for item in added_assets_per_share:
        share_name = item["share_name"]
        ext_catalog_name = (item.get("ext_catalog_name") or "").strip()
        ext_schema_name = (item.get("ext_schema_name") or "").strip()

        # ── Phase 1 filter: skip assets already covered by YAML pipeline config ──
        assets_to_check = []
        for asset in item["added_assets"]:
            asset_lower = asset.strip().lower()
            if (share_name, asset_lower) in covered:
                logger.debug(
                    f"Asset '{asset}' added to share '{share_name}': "
                    "covered by YAML pipeline config — skipping pipeline check."
                )
            else:
                assets_to_check.append(asset)

        if not assets_to_check:
            continue

        # ── Phase 2: DB lookup — fetch ONCE per share, filter in memory ──────────
        # Avoids one DB round-trip per asset (was previously called inside the per-asset loop).
        db_pipelines: List[Dict[str, Any]] = []
        if pipeline_repo is not None:
            try:
                db_pipelines = await pipeline_repo.list_by_share_name(share_name)
            except Exception as db_err:
                logger.warning(f"DB pipeline list for share '{share_name}': {db_err}")

        db_source_set = {(p.get("source_table") or "").strip().lower() for p in db_pipelines}

        assets_not_in_db: List[str] = []
        for asset in assets_to_check:
            asset_lower = asset.strip().lower()
            if asset_lower in db_source_set:
                match = next(
                    (p for p in db_pipelines if (p.get("source_table") or "").strip().lower() == asset_lower), None
                )
                logger.info(
                    f"Asset '{asset}' added to share '{share_name}': "
                    f"pipeline '{match.get('pipeline_name') if match else '?'}' "
                    "already tracked in DB — no action needed."
                )
            else:
                assets_not_in_db.append(asset)

        if not assets_not_in_db:
            continue

        # ── Phase 3: Databricks API fallback — called ONCE per share with all unresolved
        # assets (not once per asset), to avoid scanning the entire workspace N times.
        # find_pipelines_by_source_and_target lists ALL pipelines in the workspace and
        # calls get() for each — O(workspace_pipeline_count) API calls. Batching this
        # to a single call per share reduces the cost from O(assets × pipelines) to
        # O(pipelines) per share.
        dbrx_found_set: set = set()
        if ext_catalog_name and ext_schema_name:
            logger.info(
                f"Share '{share_name}': checking Databricks for {len(assets_not_in_db)} "
                f"asset(s) not found in DB or YAML: {assets_not_in_db}"
            )
            try:
                matched = find_pipelines_by_source_and_target(
                    dltshr_workspace_url=workspace_url,
                    source_tables=assets_not_in_db,
                    ext_catalog_name=ext_catalog_name,
                    ext_schema_name=ext_schema_name,
                )
                for pipeline in matched:
                    p_name = pipeline.name or pipeline.pipeline_id
                    src_tbl = (
                        (pipeline.spec.configuration or {}).get("pipelines.source_table", "") if pipeline.spec else ""
                    )
                    src_tbl_lower = src_tbl.strip().lower()
                    dbrx_found_set.add(src_tbl_lower)
                    logger.info(
                        f"Asset '{src_tbl}' added to share '{share_name}': "
                        f"found existing Databricks pipeline '{p_name}'. "
                        "Adding minimal DB record for tracking."
                    )
                    pipeline_db_entries.append(
                        {
                            "action": "updated",
                            "pipeline_name": p_name,
                            "pipeline_id": None,
                            "databricks_pipeline_id": pipeline.pipeline_id,
                            "share_name": share_name,
                            "source_table": src_tbl,
                            "asset_name": src_tbl.split(".")[-1] if "." in src_tbl else src_tbl,
                            "target_table": (pipeline.spec.target or "") if pipeline.spec else "",
                            "scd_type": "2",
                            "key_columns": "",
                            "schedule_type": "CRON",
                            "cron_expression": "",
                            "timezone": "UTC",
                            "serverless": bool(pipeline.spec.serverless) if pipeline.spec else False,
                            "tags": {},
                            "notification_emails": [],
                        }
                    )
            except Exception as dbrx_err:
                logger.warning(
                    f"Databricks pipeline check for share '{share_name}' " f"assets {assets_not_in_db}: {dbrx_err}"
                )
        else:
            logger.debug(
                f"Share '{share_name}': skipping Databricks pipeline search for "
                f"{len(assets_not_in_db)} unresolved asset(s) — ext_catalog_name and "
                "ext_schema_name are required in the delta_share config to safely scope the search."
            )

        # ── Phase 4: collect assets not found anywhere ────────────────────────────
        for asset in assets_not_in_db:
            if asset.strip().lower() not in dbrx_found_set:
                missing.setdefault(share_name, []).append(asset)

    if missing:
        lines = [f"  - Share '{sn}': {', '.join(assets)}" for sn, assets in missing.items()]
        raise ValueError(
            "The following assets were added to shares but have no DLT pipeline "
            "configured in the YAML, tracked in the database, or found in Databricks.\n"
            + "\n".join(lines)
            + "\n\nPlease add a 'pipelines' section in the YAML for each asset, or ensure "
            "the pipeline already exists in Databricks (with ext_catalog_name and "
            "ext_schema_name set in the delta_share config for automatic detection).\n"
            "All share/recipient/pipeline changes from this run are being rolled back."
        )


# ---------------------------------------------------------------------------
# Pipeline-first flow: refresh new pipelines, then attach target assets
# ---------------------------------------------------------------------------


async def refresh_and_attach_pipeline_targets(
    workspace_url: str,
    pipeline_db_entries: List[Dict[str, Any]],
    shares_config: List[Dict[str, Any]],
    share_db_entries: List[Dict[str, Any]],
    share_rollback_list: List[Tuple[str, ...]],
    pipeline_refresh_timeout: int = 1800,
    pipeline_poll_interval: int = 30,
) -> List[Dict[str, Any]]:
    """Refresh newly created pipelines, then attach their TARGET assets to shares.

    For pipelines with ``action="created"``: triggers ``pipeline_full_refresh``
    and waits for completion.  For already-existing pipelines (``action`` in
    ``{"updated", "already_exists", "matching"}``): skips refresh (target
    already exists from a previous run).

    After successful refresh (or skip), computes the fully-qualified target
    table name and calls ``add_data_object_to_share()`` to attach it.

    Args:
        workspace_url: Databricks workspace URL.
        pipeline_db_entries: Mutable list of pipeline DB entries from ``ensure_pipelines()``.
        shares_config: Original share configs from the YAML (for delta_share lookup).
        share_db_entries: Mutable list of share DB entries (``share_assets`` will be updated).
        share_rollback_list: Mutable rollback list for shares (appended on asset attachment).
        pipeline_refresh_timeout: Max seconds to wait for each pipeline refresh.
        pipeline_poll_interval: Seconds between state polls.

    Returns:
        List of failure dicts (one per failed pipeline).  Each dict has keys
        ``pipeline_name``, ``share_name``, ``message``.
    """
    if not pipeline_db_entries:
        return []

    # ── 1. Build share config lookup ────────────────────────────────────────
    share_config_lookup: Dict[str, Dict[str, Any]] = {}
    for sc in shares_config:
        share_config_lookup[sc["name"]] = sc

    # ── 2. Classify entries ─────────────────────────────────────────────────
    to_refresh: List[Dict[str, Any]] = []
    skip_refresh: List[Dict[str, Any]] = []
    for entry in pipeline_db_entries:
        if entry.get("action") == "created":
            to_refresh.append(entry)
        else:
            skip_refresh.append(entry)

    logger.info(f"Pipeline refresh: {len(to_refresh)} to refresh, " f"{len(skip_refresh)} to skip (already exist)")

    # ── 3. Trigger refreshes in parallel (bounded concurrency) ──────────────
    failed_pipelines: List[Dict[str, Any]] = []
    refresh_success_set: set = set()  # pipeline_names that refreshed OK

    if to_refresh:
        sem = asyncio.Semaphore(5)

        async def _bounded_refresh(entry: Dict[str, Any]) -> Dict[str, Any]:
            async with sem:
                return await asyncio.to_thread(
                    trigger_and_wait_pipeline_refresh,
                    dltshr_workspace_url=workspace_url,
                    pipeline_id=entry["databricks_pipeline_id"],
                    pipeline_name=entry["pipeline_name"],
                    poll_interval_seconds=pipeline_poll_interval,
                    timeout_seconds=pipeline_refresh_timeout,
                )

        results = await asyncio.gather(
            *[_bounded_refresh(e) for e in to_refresh],
            return_exceptions=True,
        )

        for entry, result in zip(to_refresh, results):
            if isinstance(result, Exception):
                logger.error(f"Pipeline refresh raised exception for '{entry['pipeline_name']}': {result}")
                failed_pipelines.append(
                    {
                        "pipeline_name": entry["pipeline_name"],
                        "share_name": entry.get("share_name", ""),
                        "source_table": entry.get("source_table", ""),
                        "target_table": entry.get("target_table", ""),
                        "message": str(result),
                        "failure_type": "refresh",
                    }
                )
            elif not result.get("success"):
                logger.warning(
                    f"Pipeline refresh failed for '{entry['pipeline_name']}': " f"{result.get('message', 'unknown')}"
                )
                failed_pipelines.append(
                    {
                        "pipeline_name": entry["pipeline_name"],
                        "share_name": entry.get("share_name", ""),
                        "source_table": entry.get("source_table", ""),
                        "target_table": entry.get("target_table", ""),
                        "message": result.get("message", "unknown"),
                        "failure_type": "refresh",
                    }
                )
            else:
                refresh_success_set.add(entry["pipeline_name"])

    # ── 4. Build list of "attachable" entries ───────────────────────────────
    # Includes: skip_refresh entries + successfully refreshed entries
    attachable: List[Dict[str, Any]] = list(skip_refresh)
    for entry in to_refresh:
        if entry["pipeline_name"] in refresh_success_set:
            attachable.append(entry)

    # ── 5. Group attachable entries by share_name ───────────────────────────
    targets_per_share: Dict[str, List[str]] = {}
    for entry in attachable:
        share_name = entry.get("share_name", "")
        if not share_name:
            continue
        sc = share_config_lookup.get(share_name, {})
        delta_share = sc.get("delta_share") or {}

        ext_cat = entry.get("ext_catalog_name") or delta_share.get("ext_catalog_name", "")
        ext_sch = entry.get("ext_schema_name") or delta_share.get("ext_schema_name", "")
        target_table = entry.get("target_table", "")

        if not ext_cat or not ext_sch or not target_table:
            logger.warning(
                f"Skipping target attachment for pipeline '{entry.get('pipeline_name')}' "
                f"in share '{share_name}': missing ext_catalog/ext_schema/target_table "
                f"(cat={ext_cat}, sch={ext_sch}, tbl={target_table})"
            )
            continue

        full_target = f"{ext_cat}.{ext_sch}.{target_table}"
        targets_per_share.setdefault(share_name, []).append(full_target)

    # ── 6. Attach targets to each share ─────────────────────────────────────
    for share_name, target_tables in targets_per_share.items():
        if not target_tables:
            continue

        logger.info(f"Attaching {len(target_tables)} target asset(s) to share '{share_name}': " f"{target_tables}")

        objects_dict = _assets_to_objects_dict(target_tables)
        add_result = add_data_object_to_share(
            dltshr_workspace_url=workspace_url,
            share_name=share_name,
            objects_to_add=objects_dict,
        )
        if isinstance(add_result, str) and "already" not in add_result.lower():
            # Don't raise — record as failure, continue with other shares.
            # Post-refresh failures must NOT trigger rollback.
            logger.error(f"Failed to attach target assets to share '{share_name}': {add_result}")
            for entry in attachable:
                if entry.get("share_name") == share_name:
                    failed_pipelines.append(
                        {
                            "pipeline_name": entry["pipeline_name"],
                            "share_name": share_name,
                            "source_table": entry.get("source_table", ""),
                            "target_table": entry.get("target_table", ""),
                            "message": f"Asset attachment failed: {add_result}",
                            "failure_type": "attachment",
                        }
                    )
            continue

        # Record rollback info so the orchestrator can revoke these objects on failure
        share_rollback_list.append(
            ("updated", share_name, objects_dict, {"tables": [], "views": [], "schemas": []}, [], [])
        )

        logger.success(f"Attached {len(target_tables)} target asset(s) to share '{share_name}'")

    # ── 7. Update share_db_entries with actual target assets ────────────────
    for sde in share_db_entries:
        sn = sde.get("share_name", "")
        if sn in targets_per_share:
            existing_assets = sde.get("share_assets") or []
            sde["share_assets"] = list(set(existing_assets) | set(targets_per_share[sn]))

    return failed_pipelines
