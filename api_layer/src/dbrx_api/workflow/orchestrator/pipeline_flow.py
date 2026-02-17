"""
Unified pipeline provisioning for workflow (strategy-agnostic).

- If pipeline exists: update configuration and schedule; record for rollback (created + updated).
- If pipeline does not exist: create pipeline, create schedule if non-continuous; record for rollback.
- On any failure: roll back all pipeline changes (delete created, restore updated) and raise.
"""

import copy
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple
from uuid import UUID
from uuid import uuid4

from dbrx_api.jobs.dbrx_pipelines import create_pipeline
from dbrx_api.jobs.dbrx_pipelines import delete_pipeline
from dbrx_api.jobs.dbrx_pipelines import get_pipeline_by_name
from dbrx_api.jobs.dbrx_pipelines import list_pipelines_with_search_criteria
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration
from dbrx_api.jobs.dbrx_schedule import create_schedule_for_pipeline
from dbrx_api.jobs.dbrx_schedule import delete_schedule_for_pipeline
from dbrx_api.jobs.dbrx_schedule import list_schedules
from dbrx_api.jobs.dbrx_schedule import update_schedule_for_pipeline
from dbrx_api.jobs.dbrx_schedule import update_timezone_for_schedule
from loguru import logger

_DBG_LOG = "/home/nitinkeshav/jllt-projects/JLLT-EDP-DeltaShare/.cursor/debug.log"


def _dbg(location: str, message: str, data: dict, hypothesis: str = "H1") -> None:  # noqa: D103
    import json  # noqa: E401
    import time

    try:
        with open(_DBG_LOG, "a") as f:
            f.write(
                json.dumps(
                    {
                        "hypothesisId": hypothesis,
                        "location": location,
                        "message": message,
                        "data": {k: str(v) for k, v in data.items()},
                        "timestamp": int(time.time() * 1000),
                    },
                    default=str,
                )
                + "\n"
            )
    except Exception:
        pass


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


async def _create_pipeline_and_schedule(
    workspace_url: str,
    share_name: str,
    share_config: Dict[str, Any],
    pipeline_config: Dict[str, Any],
    pipeline_name: str,
    pipeline_repo: Any,
    share_repo: Any,
    share_pack_id: UUID,
    created_db_records: Dict[str, List],
    created_resources: Dict[str, List],
) -> Optional[str]:
    """
    Create pipeline and optional schedule. Returns databricks pipeline_id or None on skip.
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

    result = create_pipeline(
        dltshr_workspace_url=workspace_url,
        pipeline_name=pipeline_name,
        target_catalog_name=target_catalog,
        target_schema_name=target_schema,
        configuration=configuration,
        notifications_list=pipeline_config.get("notification", []),
        tags=pipeline_config.get("tags", {}),
        serverless=pipeline_config.get("serverless", False),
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

            # Ensure pipeline is recorded in DB even for "already exists" case
            share_records = await share_repo.list_by_share_pack(share_pack_id)
            share_id = None
            for rec in share_records:
                if rec.get("share_name") == share_name:
                    share_id = rec["share_id"]
                    break
            if share_id:
                source_asset = _resolve_source_asset(pipeline_config, pipeline_name)
                target_asset = pipeline_config.get("target_asset") or source_asset.split(".")[-1]
                cron_expr, tz = _extract_cron_timezone(pipeline_config, pipeline_name)
                try:
                    _dbg(
                        "pipeline_flow.py:already_exists",
                        "DB write for already-exists pipeline",
                        {"pipeline_name": pipeline_name, "share_id": share_id},
                        "H1",
                    )
                    await pipeline_repo.upsert_from_config(
                        share_id=share_id,
                        share_pack_id=share_pack_id,
                        pipeline_name=pipeline_name,
                        databricks_pipeline_id=existing_pipeline_id,
                        asset_name=target_asset,
                        source_table=source_asset,
                        target_table=target_asset,
                        scd_type=pipeline_config.get("scd_type", "2"),
                        key_columns=pipeline_config.get("key_columns", ""),
                        schedule_type="CRON" if cron_expr else "CONTINUOUS",
                        cron_expression=cron_expr,
                        timezone=tz,
                        serverless=pipeline_config.get("serverless", False),
                        tags=pipeline_config.get("tags"),
                        notification_emails=pipeline_config.get("notification", []),
                        created_by="orchestrator",
                    )
                    _dbg(
                        "pipeline_flow.py:already_exists",
                        "DB write SUCCESS for already-exists pipeline",
                        {"pipeline_name": pipeline_name},
                        "H1",
                    )
                    logger.info(f"Ensured pipeline '{pipeline_name}' in DB (already exists)")
                except Exception as db_err:
                    _dbg(
                        "pipeline_flow.py:already_exists",
                        "DB write FAILED for already-exists pipeline",
                        {"pipeline_name": pipeline_name, "error": str(db_err)},
                        "H1",
                    )
                    logger.warning(f"Failed to ensure pipeline '{pipeline_name}' in DB (already exists): {db_err}")
            else:
                _dbg(
                    "pipeline_flow.py:already_exists",
                    "DB write SKIPPED - no share_id found",
                    {"pipeline_name": pipeline_name, "share_name": share_name},
                    "H1",
                )
                logger.warning(
                    f"Pipeline DB write skipped for '{pipeline_name}' (already exists): "
                    f"no share_id found for share_name={share_name}"
                )

            return existing_pipeline_id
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

    share_records = await share_repo.list_by_share_pack(share_pack_id)
    share_id = None
    for rec in share_records:
        if rec.get("share_name") == share_name:
            share_id = rec["share_id"]
            break
    if share_id:
        schedule_type = "CRON" if cron_expr else "CONTINUOUS"
        pipeline_id_db = uuid4()
        try:
            _dbg(
                "pipeline_flow.py:created",
                "DB write for new pipeline",
                {"pipeline_name": pipeline_name, "share_id": share_id, "share_pack_id": share_pack_id},
                "H1",
            )
            await pipeline_repo.create_from_config(
                pipeline_id=pipeline_id_db,
                share_id=share_id,
                share_pack_id=share_pack_id,
                pipeline_name=pipeline_name,
                databricks_pipeline_id=pipeline_id,
                asset_name=target_asset,
                source_table=source_asset,
                target_table=target_asset,
                scd_type=pipeline_config.get("scd_type", "2"),
                key_columns=pipeline_config.get("key_columns", ""),
                schedule_type=schedule_type,
                cron_expression=cron_expr,
                timezone=timezone,
                serverless=pipeline_config.get("serverless", False),
                tags=pipeline_config.get("tags", {}),
                notification_emails=pipeline_config.get("notification", []),
                created_by="orchestrator",
            )
            _dbg(
                "pipeline_flow.py:created", "DB write SUCCESS for new pipeline", {"pipeline_name": pipeline_name}, "H1"
            )
        except Exception as db_err:
            _dbg(
                "pipeline_flow.py:created",
                "DB write FAILED for new pipeline",
                {"pipeline_name": pipeline_name, "error": str(db_err)},
                "H1",
            )
            logger.warning(f"Failed to log pipeline {pipeline_name} in database: {db_err}")
        created_db_records["pipelines"].append(pipeline_id_db)
    else:
        _dbg(
            "pipeline_flow.py:created",
            "DB write SKIPPED - no share_id found",
            {"pipeline_name": pipeline_name, "share_name": share_name},
            "H2",
        )
        logger.warning(f"Pipeline DB write skipped: no share_id found for share_name={share_name}")

    return pipeline_id


async def _update_pipeline_and_schedule(
    workspace_url: str,
    pipeline_name: str,
    pipeline_id: str,
    pipeline_config: Dict[str, Any],
    share_config: Dict[str, Any],
    pipeline_repo: Any,
    share_repo: Any,
    share_pack_id: UUID,
    share_name: str,
    created_db_records: Dict[str, List],
    created_resources: Dict[str, List],
) -> None:
    """Update existing pipeline configuration and schedule; log to DB."""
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
    notifications_list = pipeline_config.get("notification", [])
    notifications = None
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

    result = update_pipeline_target_configuration(
        dltshr_workspace_url=workspace_url,
        pipeline_id=pipeline_id,
        pipeline_name=pipeline_name,
        configuration=configuration,
        catalog=ext_catalog,
        target=ext_schema,
        libraries=libraries,
        notifications=notifications,
        tags=pipeline_config.get("tags"),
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

    share_records = await share_repo.list_by_share_pack(share_pack_id)
    share_id = None
    for rec in share_records:
        if rec.get("share_name") == share_name:
            share_id = rec["share_id"]
            break
    if share_id:
        source_asset = _resolve_source_asset(pipeline_config, pipeline_name)
        target_asset = pipeline_config.get("target_asset") or source_asset.split(".")[-1]
        try:
            _dbg(
                "pipeline_flow.py:updated",
                "DB write for updated pipeline",
                {"pipeline_name": pipeline_name, "share_id": share_id, "share_pack_id": share_pack_id},
                "H2",
            )
            pipeline_uuid = await pipeline_repo.upsert_from_config(
                share_id=share_id,
                share_pack_id=share_pack_id,
                pipeline_name=pipeline_name,
                databricks_pipeline_id=pipeline_id,
                asset_name=target_asset,
                source_table=source_asset,
                target_table=target_asset,
                scd_type=pipeline_config.get("scd_type", "2"),
                key_columns=pipeline_config.get("key_columns", ""),
                schedule_type="CRON" if cron_expr else "CONTINUOUS",
                cron_expression=cron_expr,
                timezone=timezone,
                serverless=pipeline_config.get("serverless", False),
                tags=pipeline_config.get("tags"),
                notification_emails=pipeline_config.get("notification", []),
                created_by="orchestrator",
            )
            _dbg(
                "pipeline_flow.py:updated",
                "DB write SUCCESS for updated pipeline",
                {"pipeline_name": pipeline_name, "pipeline_uuid": pipeline_uuid},
                "H2",
            )
            created_db_records["pipelines"].append(pipeline_uuid)
        except Exception as db_err:
            _dbg(
                "pipeline_flow.py:updated",
                "DB write FAILED for updated pipeline",
                {"pipeline_name": pipeline_name, "error": str(db_err)},
                "H2",
            )
            logger.warning(f"Failed to log pipeline update {pipeline_name} in database: {db_err}")
    else:
        _dbg(
            "pipeline_flow.py:updated",
            "DB write SKIPPED - no share_id found",
            {"pipeline_name": pipeline_name, "share_name": share_name},
            "H2",
        )
        logger.warning(
            f"Pipeline DB write skipped for '{pipeline_name}' (update): "
            f"no share_id found for share_name={share_name} in share_pack={share_pack_id}"
        )


async def ensure_pipelines(
    workspace_url: str,
    shares_config: List[Dict[str, Any]],
    share_pack_id: UUID,
    share_repo: Any,
    pipeline_repo: Any,
    created_db_records: Dict[str, List],
    created_resources: Optional[Dict[str, List]] = None,
) -> List[Tuple[str, ...]]:
    """
    Ensure all pipelines exist with desired config and schedules (strategy-agnostic).

    - If pipeline does not exist: create pipeline and schedule; record for rollback.
    - If pipeline exists: update configuration and schedule; no rollback (updates not reverted).
    - On any failure: roll back created pipelines/schedules and raise with exact error.

    Args:
        workspace_url: Databricks workspace URL
        shares_config: List of share config dicts (each may have pipelines)
        share_pack_id: Share pack UUID
        share_repo: ShareRepository instance
        pipeline_repo: PipelineRepository instance
        created_db_records: Dict with "pipelines" list (append share_id or pipeline_id for tracking)
        created_resources: Optional dict with "pipelines" and "schedules" lists

    Returns:
        rollback_list: Tuples ("created", workspace_url, pipeline_id, pipeline_name) for rollback

    Raises:
        Exception: On first pipeline create/update failure, after rolling back created pipelines.
    """
    if created_resources is None:
        created_resources = {"pipelines": [], "schedules": []}
    rollback_list: List[Tuple[str, ...]] = []

    try:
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
                    pipeline_id = await _create_pipeline_and_schedule(
                        workspace_url=workspace_url,
                        share_name=share_name,
                        share_config=share_config,
                        pipeline_config=pipeline_config,
                        pipeline_name=pipeline_name,
                        pipeline_repo=pipeline_repo,
                        share_repo=share_repo,
                        share_pack_id=share_pack_id,
                        created_db_records=created_db_records,
                        created_resources=created_resources,
                    )
                    if pipeline_id:
                        rollback_list.append(("created", workspace_url, pipeline_id, pipeline_name))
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
                    await _update_pipeline_and_schedule(
                        workspace_url=workspace_url,
                        pipeline_name=pipeline_name,
                        pipeline_id=pipeline_id,
                        pipeline_config=pipeline_config,
                        share_config=share_config,
                        pipeline_repo=pipeline_repo,
                        share_repo=share_repo,
                        share_pack_id=share_pack_id,
                        share_name=share_name,
                        created_db_records=created_db_records,
                        created_resources=created_resources,
                    )

        return rollback_list
    except Exception:
        _rollback_pipelines(rollback_list, workspace_url)
        raise
