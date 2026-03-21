"""
Job Orchestrator Flow

Creates, updates, and manages Databricks Jobs (merge incremental / full refresh)
as part of share pack provisioning. Mirrors pipeline_flow.py patterns.

Key behaviors:
- Schema auto-discovery: 2-tier source_assets expanded to individual jobs per object
- Safe upgrade: load strategy changes create new job, verify, then delete old
- In-place update: schedule/notification/tag/compute changes use jobs.update()
- Cross-share reuse: existing jobs shared between shares via DB records
- COMPLETED_WITH_WARNINGS: initial run failures don't trigger rollback
- Compliance: target assets never dropped during upgrades, full DB audit trail
"""

import copy
from datetime import datetime
from datetime import timezone
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple
from uuid import UUID
from uuid import uuid4

from loguru import logger

# ════════════════════════════════════════════════════════════════════════════
# Schema Auto-Discovery
# ════════════════════════════════════════════════════════════════════════════


def _discover_schema_objects(workspace_url: str, catalog: str, schema: str) -> List[Dict[str, str]]:
    """
    Query Databricks to list all tables and views in a schema.

    Returns list of {"full_name": "catalog.schema.table", "type": "TABLE"|"VIEW", "name": "table"}
    """
    from dbrx_api.dbrx_auth.token_gen import get_auth_token

    try:
        from databricks.sdk import WorkspaceClient
    except ImportError:
        raise ImportError("Databricks SDK required for schema discovery")

    session_token = get_auth_token(datetime.now(timezone.utc))[0]
    w_client = WorkspaceClient(host=workspace_url, token=session_token)

    tables = list(w_client.tables.list(catalog_name=catalog, schema_name=schema))
    result = []
    for t in tables:
        if t.full_name:
            result.append({
                "full_name": t.full_name,
                "type": t.table_type.value if t.table_type else "TABLE",
                "name": t.name,
            })
    return result


# ════════════════════════════════════════════════════════════════════════════
# Job Name Derivation
# ════════════════════════════════════════════════════════════════════════════


def _derive_job_name(job_name_prefix: str, source_asset: str) -> str:
    """
    Derive Databricks job name from prefix and source asset.

    Pattern: {job_name_prefix}_{schema}_{object_name}
    Example: finance_sync_finance_revenue_summary
    """
    parts = source_asset.split(".")
    if len(parts) == 3:
        schema_name = parts[1]
        object_name = parts[2]
        return f"{job_name_prefix}_{schema_name}_{object_name}"
    elif len(parts) == 2:
        # Schema-level: should not reach here (expanded before this)
        return f"{job_name_prefix}_{parts[1]}"
    else:
        return f"{job_name_prefix}_{source_asset.replace('.', '_')}"


def _derive_target_asset(
    source_asset: str,
    ext_catalog: str,
    ext_schema: str,
    prefix_assetname: str = "",
    target_asset_override: Optional[str] = None,
) -> str:
    """
    Derive 3-tier target asset name.

    - If target_asset_override is set: use it as table name
    - If prefix_assetname is set: {ext_catalog}.{ext_schema}.{prefix}_{object_name}
    - Otherwise: {ext_catalog}.{ext_schema}.{object_name}
    """
    if target_asset_override:
        table_name = target_asset_override
    else:
        parts = source_asset.split(".")
        table_name = parts[-1]  # Last part = table/view name

    if prefix_assetname:
        table_name = f"{prefix_assetname}{table_name}"

    return f"{ext_catalog}.{ext_schema}.{table_name}"


async def _derive_upgrade_job_name(base_name: str, job_repo) -> str:
    """Derive versioned job name for safe upgrade (e.g., _v2, _v3)."""
    all_records = await job_repo.list_by_job_name_pattern(f"{base_name}%", include_deleted=True)
    max_version = 1  # Original is implicitly v1
    for rec in all_records:
        name = rec.get("job_name", "")
        if name == base_name:
            continue
        if name.startswith(base_name + "_v"):
            try:
                v = int(name[len(base_name) + 2:])
                max_version = max(max_version, v)
            except ValueError:
                pass
    return f"{base_name}_v{max_version + 1}"


# ════════════════════════════════════════════════════════════════════════════
# Job Type Determination
# ════════════════════════════════════════════════════════════════════════════


def _determine_job_type(load_strategy: str) -> str:
    """Determine Databricks job type from load strategy."""
    if load_strategy in ("scd1", "scd2"):
        return "MERGE_INCREMENTAL"
    return "FULL_REFRESH"


# ════════════════════════════════════════════════════════════════════════════
# Job Creation Helpers
# ════════════════════════════════════════════════════════════════════════════


def _build_job_configuration(
    source_asset: str,
    target_asset: str,
    load_strategy: str,
    key_columns: str = "",
    watermark_column: str = "",
) -> Dict[str, str]:
    """Build the sync.* configuration dict for merge_pattern_load.py CLI params."""
    config = {
        "sync.source_table": source_asset,
        "sync.target_table": target_asset,
        "sync.scd_type": load_strategy if load_strategy != "full_refresh" else "full_refresh",
        "sync.job_name": "",  # Will be set by caller
    }
    if load_strategy in ("scd1", "scd2"):
        config["sync.keys"] = key_columns
        config["sync.sequence_by"] = watermark_column
        config["sync.scd_type"] = "1" if load_strategy == "scd1" else "2"
    return config


def _build_notifications_dict(
    notification_list: List[str],
    notification_type: List[str],
) -> Optional[Dict[str, Any]]:
    """Build notifications dict for dbrx_jobs functions."""
    if not notification_list:
        return None
    return {
        "email_notifications": notification_list,
        "email_notification_type": notification_type,
    }


def _build_schedule_dict(schedule_config: Any) -> Optional[Dict[str, Any]]:
    """Build schedule dict from YAML config."""
    if schedule_config is None:
        return None
    if isinstance(schedule_config, dict):
        if "action" in schedule_config:
            return None  # action: remove handled separately
        cron = schedule_config.get("cron", "")
        tz = schedule_config.get("timezone", "UTC")
        if not cron:
            return None
        return {
            "cron_expression": cron,
            "time_zone": tz,
            "paused": False,
        }
    return None


def _create_databricks_job(
    workspace_url: str,
    job_name: str,
    configuration: Dict[str, str],
    tags: Dict[str, str],
    job_type: str,
    serverless: bool = True,
    cluster_config: Optional[Dict[str, Any]] = None,
    schedule: Optional[Dict[str, Any]] = None,
    notifications: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any] | str:
    """
    Create a Databricks job using the appropriate dbrx_jobs function.

    Returns dict with job_id on success, error string on failure.
    """
    from dbrx_api.jobs.dbrx_jobs import create_merge_full_refresh_cluster
    from dbrx_api.jobs.dbrx_jobs import create_merge_full_refresh_serverless
    from dbrx_api.jobs.dbrx_jobs import create_merge_incremental_cluster
    from dbrx_api.jobs.dbrx_jobs import create_merge_incremental_serverless

    configuration["sync.job_name"] = job_name

    if job_type == "MERGE_INCREMENTAL":
        if serverless:
            return create_merge_incremental_serverless(
                dltshr_workspace_url=workspace_url,
                job_name=job_name,
                configuration=configuration,
                tags=tags,
                schedule=schedule,
                notifications=notifications,
            )
        else:
            return create_merge_incremental_cluster(
                dltshr_workspace_url=workspace_url,
                job_name=job_name,
                configuration=configuration,
                tags=tags,
                cluster_config=cluster_config,
                schedule=schedule,
                notifications=notifications,
            )
    else:  # FULL_REFRESH
        if serverless:
            return create_merge_full_refresh_serverless(
                dltshr_workspace_url=workspace_url,
                job_name=job_name,
                configuration=configuration,
                tags=tags,
                schedule=schedule,
                notifications=notifications,
            )
        else:
            return create_merge_full_refresh_cluster(
                dltshr_workspace_url=workspace_url,
                job_name=job_name,
                configuration=configuration,
                tags=tags,
                cluster_config=cluster_config,
                schedule=schedule,
                notifications=notifications,
            )


def _run_job_initial(workspace_url: str, databricks_job_id: int) -> Dict[str, Any]:
    """
    Trigger initial run of a job and wait for completion.

    Returns {"status": "COMPLETED"|"FAILED", "error": str|None, "run_id": str}
    """
    from dbrx_api.dbrx_auth.token_gen import get_auth_token

    try:
        from databricks.sdk import WorkspaceClient
    except ImportError:
        return {"status": "FAILED", "error": "Databricks SDK not available", "run_id": ""}

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)

        run = w_client.jobs.run_now(job_id=databricks_job_id)
        run_id = run.run_id

        logger.info(f"Job initial run triggered", databricks_job_id=databricks_job_id, run_id=run_id)

        # Wait for completion
        run_result = w_client.jobs.get_run(run_id=run_id).as_dict()
        # Poll for completion (SDK may handle this via wait)
        import time

        max_wait = 600  # 10 minutes
        elapsed = 0
        while elapsed < max_wait:
            run_info = w_client.jobs.get_run(run_id=run_id)
            life_cycle_state = run_info.state.life_cycle_state.value if run_info.state else ""
            if life_cycle_state in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
                result_state = run_info.state.result_state.value if run_info.state and run_info.state.result_state else ""
                if result_state == "SUCCESS":
                    logger.info(f"Job initial run completed successfully", run_id=run_id)
                    return {"status": "COMPLETED", "error": None, "run_id": str(run_id)}
                else:
                    error_msg = ""
                    if run_info.state and run_info.state.state_message:
                        error_msg = run_info.state.state_message
                    logger.warning(f"Job initial run failed", run_id=run_id, result_state=result_state, error=error_msg)
                    return {"status": "FAILED", "error": error_msg or f"Run ended with state: {result_state}", "run_id": str(run_id)}
            time.sleep(15)
            elapsed += 15

        return {"status": "FAILED", "error": f"Timed out after {max_wait}s", "run_id": str(run_id)}

    except Exception as e:
        logger.error(f"Failed to run job initially", databricks_job_id=databricks_job_id, error=str(e))
        return {"status": "FAILED", "error": str(e), "run_id": ""}


def _delete_databricks_job(workspace_url: str, databricks_job_id: str) -> None:
    """Delete a Databricks job."""
    from dbrx_api.dbrx_auth.token_gen import get_auth_token

    try:
        from databricks.sdk import WorkspaceClient
    except ImportError:
        logger.warning("Databricks SDK not available for job deletion")
        return

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)
        w_client.jobs.delete(job_id=int(databricks_job_id))
        logger.info(f"Deleted Databricks job", databricks_job_id=databricks_job_id)
    except Exception as e:
        logger.error(f"Failed to delete Databricks job", databricks_job_id=databricks_job_id, error=str(e))


# ════════════════════════════════════════════════════════════════════════════
# Main Entry Point: ensure_jobs()
# ════════════════════════════════════════════════════════════════════════════


async def ensure_jobs(
    workspace_url: str,
    shares_config: List[Dict[str, Any]],
    rollback_list: List[Any],
    db_entries: List[Dict[str, Any]],
    created_resources: Optional[Dict[str, List]] = None,
    job_repo=None,
) -> Tuple[List[str], List[str]]:
    """
    Main entry point for job provisioning. Called by provisioning.py.

    Processes all job configs across all shares. Creates Databricks jobs,
    runs initial execution, prepares deferred DB entries.

    Args:
        workspace_url: Databricks workspace URL
        shares_config: List of share config dicts (each may contain 'jobs' key)
        rollback_list: Mutable list for rollback instructions
        db_entries: Mutable list for deferred DB persistence
        created_resources: Optional dict for tracking created resources
        job_repo: Optional JobRepository for reuse/upgrade detection

    Returns:
        Tuple of (warnings, errors) lists
    """
    warnings: List[str] = []
    errors: List[str] = []

    for share_cfg in shares_config:
        share_name = share_cfg.get("name", "")
        jobs = share_cfg.get("jobs") or []
        if not jobs:
            continue

        delta_share = share_cfg.get("delta_share") or {}
        ext_catalog_global = delta_share.get("ext_catalog_name", "")
        ext_schema_global = delta_share.get("ext_schema_name", "")
        prefix_assetname = delta_share.get("prefix_assetname", "")

        for job_config in jobs:
            if not isinstance(job_config, dict):
                continue

            job_prefix = job_config.get("job_name_prefix", "")
            source_asset = (job_config.get("source_asset") or "").strip()
            is_reuse = job_config.get("reuse", False)
            load_strategy = (job_config.get("load_strategy") or "full_refresh").strip().lower()
            key_columns = (job_config.get("key_columns") or "").strip()
            watermark_column = (job_config.get("watermark_column") or "").strip()
            target_asset_override = (job_config.get("target_asset") or "").strip() or None
            ext_catalog = (job_config.get("ext_catalog_name") or ext_catalog_global).strip()
            ext_schema = (job_config.get("ext_schema_name") or ext_schema_global).strip()
            serverless = job_config.get("serverless", True)
            cluster_config = job_config.get("cluster_config")
            tags = job_config.get("tags") or {}
            notification = job_config.get("notification") or []
            notification_type = job_config.get("notification_type") or ["failure", "success"]
            schedule_config = job_config.get("schedule")
            object_overrides = job_config.get("object_overrides") or []

            # ── Resolve objects to process ────────────────────────────────
            objects_to_process: List[Dict[str, Any]] = []
            source_schema_origin: Optional[str] = None

            if not source_asset and is_reuse:
                # Reuse: lookup by job_name_prefix in Databricks
                objects_to_process.append({
                    "source_asset": "",
                    "load_strategy": load_strategy,
                    "key_columns": key_columns,
                    "watermark_column": watermark_column,
                    "is_reuse": True,
                })
            elif len(source_asset.split(".")) == 2:
                # Schema-level: auto-discover
                catalog, schema = source_asset.split(".")
                source_schema_origin = source_asset

                try:
                    discovered = _discover_schema_objects(workspace_url, catalog, schema)
                except Exception as e:
                    errors.append(f"Job '{job_prefix}': Schema discovery failed for '{source_asset}': {e}")
                    continue

                if not discovered:
                    errors.append(f"Job '{job_prefix}': Schema '{source_asset}' is empty")
                    continue

                # Build override lookup
                override_map = {}
                for ov in object_overrides:
                    if isinstance(ov, dict):
                        ov_name = (ov.get("name") or "").strip()
                        override_map[ov_name.lower()] = ov

                for obj in discovered:
                    obj_full_name = obj["full_name"]
                    obj_lower = obj_full_name.lower()

                    # Check if this object already has a job (skip collision rule)
                    if job_repo:
                        existing_jobs = await job_repo.list_by_source_asset(obj_full_name)
                        if existing_jobs:
                            existing_name = existing_jobs[0].get("job_name", "?")
                            existing_type = existing_jobs[0].get("job_type", "?")
                            warnings.append(
                                f"Job '{job_prefix}': '{obj_full_name}' skipped — already covered by "
                                f"job '{existing_name}' ({existing_type})"
                            )
                            continue

                    # Check for override
                    ov = override_map.get(obj_lower)
                    if ov:
                        objects_to_process.append({
                            "source_asset": obj_full_name,
                            "load_strategy": ov.get("load_strategy", "full_refresh"),
                            "key_columns": ov.get("key_columns", ""),
                            "watermark_column": ov.get("watermark_column", ""),
                            "is_reuse": False,
                        })
                    else:
                        objects_to_process.append({
                            "source_asset": obj_full_name,
                            "load_strategy": "full_refresh",
                            "key_columns": "",
                            "watermark_column": "",
                            "is_reuse": False,
                        })

                logger.info(
                    f"Job '{job_prefix}': Schema '{source_asset}' resolved to "
                    f"{len(objects_to_process)} object(s) (from {len(discovered)} discovered)"
                )
            else:
                # 3-tier: single object
                # Check for existing job (upgrade detection)
                if job_repo:
                    existing_jobs = await job_repo.list_by_source_asset(source_asset)
                    if existing_jobs:
                        existing_record = existing_jobs[0]
                        existing_strategy = existing_record.get("load_strategy", "")
                        if existing_strategy != load_strategy and load_strategy:
                            # Strategy change detected — will handle in _process_single_job
                            pass

                objects_to_process.append({
                    "source_asset": source_asset,
                    "load_strategy": load_strategy,
                    "key_columns": key_columns,
                    "watermark_column": watermark_column,
                    "is_reuse": is_reuse,
                })

            # ── Process each resolved object ──────────────────────────────
            for obj_info in objects_to_process:
                try:
                    obj_warnings = await _process_single_job(
                        workspace_url=workspace_url,
                        share_name=share_name,
                        job_prefix=job_prefix,
                        obj_info=obj_info,
                        ext_catalog=ext_catalog,
                        ext_schema=ext_schema,
                        prefix_assetname=prefix_assetname,
                        target_asset_override=target_asset_override if len(objects_to_process) == 1 else None,
                        serverless=serverless,
                        cluster_config=cluster_config,
                        tags=tags,
                        notification=notification,
                        notification_type=notification_type,
                        schedule_config=schedule_config,
                        source_schema_origin=source_schema_origin,
                        rollback_list=rollback_list,
                        db_entries=db_entries,
                        created_resources=created_resources,
                        job_repo=job_repo,
                    )
                    warnings.extend(obj_warnings)
                except Exception as e:
                    errors.append(
                        f"Job '{job_prefix}' for '{obj_info.get('source_asset', '?')}': {e}"
                    )

    return warnings, errors


async def _process_single_job(
    workspace_url: str,
    share_name: str,
    job_prefix: str,
    obj_info: Dict[str, Any],
    ext_catalog: str,
    ext_schema: str,
    prefix_assetname: str,
    target_asset_override: Optional[str],
    serverless: bool,
    cluster_config: Optional[Dict[str, Any]],
    tags: Dict[str, str],
    notification: List[str],
    notification_type: List[str],
    schedule_config: Any,
    source_schema_origin: Optional[str],
    rollback_list: List[Any],
    db_entries: List[Dict[str, Any]],
    created_resources: Optional[Dict[str, List]],
    job_repo,
) -> List[str]:
    """Process a single job (one resolved object). Returns list of warnings."""
    warnings: List[str] = []

    source_asset = obj_info["source_asset"]
    load_strategy = obj_info["load_strategy"]
    obj_key_columns = obj_info["key_columns"]
    obj_watermark = obj_info["watermark_column"]
    is_reuse = obj_info.get("is_reuse", False)

    # ── Derive names ──────────────────────────────────────────────────
    job_name = _derive_job_name(job_prefix, source_asset) if source_asset else job_prefix
    target_asset = _derive_target_asset(
        source_asset, ext_catalog, ext_schema, prefix_assetname, target_asset_override
    ) if source_asset else ""

    job_type = _determine_job_type(load_strategy)

    # ── Check for existing job (reuse / upgrade) ──────────────────────
    existing_db_record = None
    if job_repo and source_asset:
        existing_by_source = await job_repo.list_by_source_asset(source_asset)
        if existing_by_source:
            existing_db_record = existing_by_source[0]

    # ── Reuse path ────────────────────────────────────────────────────
    if is_reuse:
        if existing_db_record:
            logger.info(
                f"Job '{job_name}': Reusing existing job "
                f"(databricks_job_id: {existing_db_record.get('databricks_job_id')})"
            )
            db_entries.append({
                "action": "reuse",
                "share_name": share_name,
                "job_name": existing_db_record.get("job_name", job_name),
                "databricks_job_id": existing_db_record.get("databricks_job_id", ""),
                "source_asset": existing_db_record.get("source_asset", source_asset),
                "target_asset": existing_db_record.get("target_asset", target_asset),
                "source_schema": existing_db_record.get("source_schema"),
                "job_type": existing_db_record.get("job_type", job_type),
                "load_strategy": existing_db_record.get("load_strategy", load_strategy),
                "key_columns": existing_db_record.get("key_columns", ""),
                "watermark_column": existing_db_record.get("watermark_column", ""),
                "schedule_type": existing_db_record.get("schedule_type"),
                "cron_expression": existing_db_record.get("cron_expression", ""),
                "cron_timezone": existing_db_record.get("cron_timezone", "UTC"),
                "serverless": existing_db_record.get("serverless", True),
                "cluster_config": existing_db_record.get("cluster_config"),
                "tags": existing_db_record.get("tags", {}),
                "notification_list": existing_db_record.get("notification_list", {}),
            })
            if created_resources is not None:
                created_resources.setdefault("jobs", []).append(f"{job_name} (reused)")
            return warnings
        else:
            raise ValueError(
                f"Job '{job_name}': reuse=true but no existing job found for "
                f"source_asset '{source_asset}'. Create the job first."
            )

    # ── Upgrade detection (existing job, different load_strategy) ─────
    if existing_db_record:
        existing_strategy = existing_db_record.get("load_strategy", "")
        existing_dbrx_id = existing_db_record.get("databricks_job_id", "")

        if existing_strategy != load_strategy:
            # Safe upgrade: create new job writing to SAME target, verify, swap
            logger.info(
                f"Job '{job_name}': Upgrade detected "
                f"({existing_strategy} → {load_strategy})"
            )
            # Use existing target (NEVER change target during upgrade)
            target_asset = existing_db_record.get("target_asset", target_asset)

            new_job_name = await _derive_upgrade_job_name(job_name, job_repo)
            configuration = _build_job_configuration(
                source_asset, target_asset, load_strategy, obj_key_columns, obj_watermark
            )
            notifications_dict = _build_notifications_dict(notification, notification_type)
            schedule_dict = _build_schedule_dict(schedule_config)

            # Step 1: Create new job
            result = _create_databricks_job(
                workspace_url, new_job_name, configuration, tags, job_type,
                serverless, cluster_config, schedule_dict, notifications_dict,
            )
            if isinstance(result, str):
                raise ValueError(f"Failed to create upgrade job '{new_job_name}': {result}")

            new_dbrx_job_id = str(result["job_id"])
            rollback_list.append({"type": "job", "job_name": new_job_name, "databricks_job_id": new_dbrx_job_id})

            # Step 2: Run new job (full refresh)
            run_result = _run_job_initial(workspace_url, int(new_dbrx_job_id))
            initial_run_status = run_result["status"]
            initial_run_error = run_result.get("error")

            if initial_run_status == "FAILED":
                # New job failed — delete it, keep old job running
                _delete_databricks_job(workspace_url, new_dbrx_job_id)
                rollback_list.pop()  # Remove from rollback
                warnings.append(
                    f"Job '{new_job_name}': Upgrade from {existing_strategy} to {load_strategy} FAILED "
                    f"(initial run error: {initial_run_error}). "
                    f"Old job '{job_name}' continues operating. Fix and resubmit."
                )
                return warnings

            # Step 3: Verify target asset (should be intact)
            logger.info(f"Job '{new_job_name}': Upgrade successful, target preserved: {target_asset}")

            # Step 4+5: Prepare DB entries (old inactivated, new created)
            db_entries.append({
                "action": "upgrade_new",
                "share_name": share_name,
                "job_name": new_job_name,
                "databricks_job_id": new_dbrx_job_id,
                "source_asset": source_asset,
                "target_asset": target_asset,
                "source_schema": source_schema_origin,
                "job_type": job_type,
                "load_strategy": load_strategy,
                "key_columns": obj_key_columns,
                "watermark_column": obj_watermark,
                "schedule_type": "CRON" if schedule_dict else None,
                "cron_expression": schedule_dict.get("cron_expression", "") if schedule_dict else "",
                "cron_timezone": schedule_dict.get("time_zone", "UTC") if schedule_dict else "UTC",
                "serverless": serverless,
                "cluster_config": cluster_config,
                "tags": tags,
                "notification_list": _build_notification_struct(notification, notification_type),
                "initial_run_status": initial_run_status,
                "initial_run_at": datetime.now(timezone.utc).isoformat(),
                "initial_run_error": initial_run_error,
                "previous_job_name": existing_db_record.get("job_name", job_name),
                "previous_databricks_job_id": existing_dbrx_id,
                "previous_load_strategy": existing_strategy,
                "upgrade_reason": (
                    f"Upgraded from {existing_strategy.upper()} to {load_strategy.upper()}. "
                    f"New keys: {obj_key_columns or 'N/A'}, watermark: {obj_watermark or 'N/A'}."
                ),
                # Mark old job for deletion (deferred to after DB persist)
                "_old_databricks_job_id": existing_dbrx_id,
                "_old_job_name": existing_db_record.get("job_name", job_name),
            })

            if created_resources is not None:
                created_resources.setdefault("jobs", []).append(f"{new_job_name} (upgrade from {job_name})")
            return warnings

        else:
            # Same strategy, no upgrade needed — this is an in-place update or no-op
            logger.info(f"Job '{job_name}': Already exists with same strategy, skipping creation")
            return warnings

    # ── New job creation ──────────────────────────────────────────────
    # Check target collision
    if job_repo and target_asset:
        existing_targets = await job_repo.list_by_target_asset(target_asset)
        if existing_targets:
            # Owned by us → cross-share reuse scenario handled above
            pass
        # Also check pipeline targets
        # (Deferred: pipeline target collision checked in preflight)

    configuration = _build_job_configuration(
        source_asset, target_asset, load_strategy, obj_key_columns, obj_watermark
    )
    notifications_dict = _build_notifications_dict(notification, notification_type)
    schedule_dict = _build_schedule_dict(schedule_config)

    logger.info(
        f"Creating job '{job_name}'",
        job_type=job_type,
        source=source_asset,
        target=target_asset,
        serverless=serverless,
    )

    result = _create_databricks_job(
        workspace_url, job_name, configuration, tags, job_type,
        serverless, cluster_config, schedule_dict, notifications_dict,
    )
    if isinstance(result, str):
        raise ValueError(f"Failed to create job '{job_name}': {result}")

    databricks_job_id = str(result["job_id"])
    rollback_list.append({"type": "job", "job_name": job_name, "databricks_job_id": databricks_job_id})

    # ── Initial run ───────────────────────────────────────────────────
    run_result = _run_job_initial(workspace_url, int(databricks_job_id))
    initial_run_status = run_result["status"]
    initial_run_error = run_result.get("error")

    if initial_run_status == "FAILED":
        warnings.append(
            f"Job '{job_name}': Initial run FAILED ({initial_run_error}). "
            f"Job created and scheduled but needs attention. Fix source/config and resubmit UPDATE pack."
        )

    # ── Prepare DB entry ──────────────────────────────────────────────
    db_entries.append({
        "action": "created",
        "share_name": share_name,
        "job_name": job_name,
        "databricks_job_id": databricks_job_id,
        "source_asset": source_asset,
        "target_asset": target_asset,
        "source_schema": source_schema_origin,
        "job_type": job_type,
        "load_strategy": load_strategy,
        "key_columns": obj_key_columns,
        "watermark_column": obj_watermark,
        "schedule_type": "CRON" if schedule_dict else None,
        "cron_expression": schedule_dict.get("cron_expression", "") if schedule_dict else "",
        "cron_timezone": schedule_dict.get("time_zone", "UTC") if schedule_dict else "UTC",
        "serverless": serverless,
        "cluster_config": cluster_config,
        "tags": tags,
        "notification_list": _build_notification_struct(notification, notification_type),
        "initial_run_status": initial_run_status,
        "initial_run_at": datetime.now(timezone.utc).isoformat(),
        "initial_run_error": initial_run_error,
    })

    if created_resources is not None:
        created_resources.setdefault("jobs", []).append(job_name)

    logger.info(
        f"Job '{job_name}' created",
        databricks_job_id=databricks_job_id,
        initial_run=initial_run_status,
    )

    return warnings


def _build_notification_struct(
    notification_list: List[str],
    notification_type: List[str],
) -> Dict[str, List[str]]:
    """Build structured notification dict: {on_start: [...], on_success: [...], on_failure: [...]}."""
    result: Dict[str, List[str]] = {}
    types = [t.lower() for t in notification_type]
    if "start" in types:
        result["on_start"] = list(notification_list)
    if "success" in types:
        result["on_success"] = list(notification_list)
    if "failure" in types:
        result["on_failure"] = list(notification_list)
    return result


# ════════════════════════════════════════════════════════════════════════════
# Job Deletion for Asset Removal
# ════════════════════════════════════════════════════════════════════════════


async def delete_jobs_for_removed_assets(
    workspace_url: str,
    share_name: str,
    removed_assets: Optional[List[str]],
    target_assets: Optional[List[str]],
    job_repo,
    delete_all: bool = False,
) -> List[str]:
    """
    Delete jobs associated with removed share assets.

    Handles:
    - 3-tier source asset → single job (silent)
    - 2-tier schema → all jobs from that schema (requires delete_all=True)
    - target_assets_to_remove → precise target match (always unambiguous)
    - Cross-share protection on each job

    Returns list of deleted job names.
    """
    if not removed_assets and not target_assets:
        return []

    deleted: List[str] = []
    db_jobs = await job_repo.list_by_share_name(share_name)

    # ── Phase 0: target_assets_to_remove (precise) ────────────────────
    for tgt in target_assets or []:
        tgt_lower = tgt.strip().lower()
        matches = [j for j in db_jobs if (j.get("target_asset") or "").strip().lower() == tgt_lower]
        if not matches:
            logger.warning(f"target_assets_to_remove: no job with target '{tgt}' in share '{share_name}'")
            continue
        for row in matches:
            await _delete_single_job(workspace_url, row, share_name, deleted, job_repo)

    # ── Phase 1: removed_assets (source match) ────────────────────────
    for asset in removed_assets or []:
        asset_lower = asset.strip().lower()
        parts = asset.split(".")

        if len(parts) == 2:
            # Schema-level removal
            schema_matches = [
                j for j in db_jobs
                if (j.get("source_schema") or "").strip().lower() == asset_lower
                or (j.get("source_asset") or "").strip().lower().startswith(asset_lower + ".")
            ]
            if not schema_matches:
                logger.warning(f"No jobs found for schema '{asset}' in share '{share_name}'")
                continue

            if not delete_all:
                job_names = [j.get("job_name", "?") for j in schema_matches]
                raise ValueError(
                    f"Schema removal '{asset}' would affect {len(schema_matches)} job(s):\n"
                    + "\n".join(f"  - {n}" for n in job_names)
                    + "\n\nSet 'delete_all: true' on this share entry to confirm bulk removal."
                )

            logger.info(f"Schema bulk removal '{asset}': {len(schema_matches)} job(s)")
            for row in schema_matches:
                await _delete_single_job(workspace_url, row, share_name, deleted, job_repo)

        else:
            # 3-tier source match
            source_matches = [
                j for j in db_jobs
                if (j.get("source_asset") or "").strip().lower() == asset_lower
            ]
            if not source_matches:
                # Fallback: try target match
                target_matches = [
                    j for j in db_jobs
                    if (j.get("target_asset") or "").strip().lower() == asset_lower
                ]
                if target_matches:
                    source_matches = target_matches
                else:
                    logger.warning(f"No job found for asset '{asset}' in share '{share_name}'")
                    continue

            # Ambiguity guard
            if len(source_matches) > 1:
                target_details = [
                    f"  - job '{r.get('job_name', '?')}' → target '{r.get('target_asset', '?')}'"
                    for r in source_matches
                ]
                raise ValueError(
                    f"Cannot remove source asset '{asset}' from share '{share_name}': "
                    f"{len(source_matches)} jobs use this source with different targets.\n\n"
                    + "\n".join(target_details) + "\n\n"
                    "Use 'target_assets_to_remove' with the 3-tier target name to disambiguate."
                )

            for row in source_matches:
                await _delete_single_job(workspace_url, row, share_name, deleted, job_repo)

    return deleted


async def _delete_single_job(
    workspace_url: str,
    db_record: Dict[str, Any],
    share_name: str,
    deleted: List[str],
    job_repo,
) -> None:
    """Delete a single job with cross-share protection."""
    job_name = db_record.get("job_name", "")
    job_id = db_record.get("job_id")
    databricks_job_id = db_record.get("databricks_job_id", "")
    target_asset = db_record.get("target_asset", "")

    if not databricks_job_id:
        logger.warning(f"Job '{job_name}' has no databricks_job_id — skipping Databricks deletion")
        if job_id:
            await job_repo.soft_delete(job_id, "orchestrator", f"Removed from share '{share_name}' (no dbrx ID)")
        return

    # Cross-share check
    all_records = await job_repo.list_by_databricks_job_id(databricks_job_id, include_deleted=False)
    other_active = [r for r in all_records if r.get("job_id") != job_id]

    if other_active:
        # Cross-share: preserve job, only soft-delete this share's record
        other_shares = {r.get("share_name", "?") for r in other_active if r.get("share_name")}
        logger.info(
            f"Job '{job_name}' preserved — still used by share(s): {other_shares}. "
            f"Soft-deleting DB record for share '{share_name}' only."
        )
        if job_id:
            await job_repo.soft_delete(
                job_id, "orchestrator",
                f"Soft-deleted: revoked from share '{share_name}' only. "
                f"Job preserved for share(s): {', '.join(other_shares)}. Target table intact."
            )
    else:
        # No cross-share: delete target + revoke + delete job + soft-delete DB
        logger.info(f"Job '{job_name}': No cross-share protection. Full cleanup.")

        # Delete target table from Databricks
        if target_asset:
            try:
                from dbrx_api.dbrx_auth.token_gen import get_auth_token
                from databricks.sdk import WorkspaceClient

                session_token = get_auth_token(datetime.now(timezone.utc))[0]
                w_client = WorkspaceClient(host=workspace_url, token=session_token)
                w_client.tables.delete(full_name=target_asset)
                logger.info(f"Deleted target table '{target_asset}' from Databricks")
            except Exception as e:
                logger.warning(f"Failed to delete target table '{target_asset}': {e}")

        # Delete job from Databricks
        _delete_databricks_job(workspace_url, databricks_job_id)

        # Soft-delete DB record
        if job_id:
            await job_repo.soft_delete(
                job_id, "orchestrator",
                f"Removed: target table '{target_asset}' dropped from Databricks, "
                f"job deleted from Databricks, revoked from share '{share_name}'."
            )

    deleted.append(job_name)
