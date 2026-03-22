"""
Job Orchestrator Flow.

Creates, updates, and manages Databricks Jobs (merge incremental / full refresh)
as part of share pack provisioning. Mirrors pipeline_flow.py patterns.

Key behaviors:
- Two-phase processing: create+persist first, then run+poll+update in batches
- Schema auto-discovery: 2-tier source_assets expanded to individual jobs per object
- Safe upgrade: load strategy changes create new job, verify, then delete old
- In-place update: schedule/notification/tag/compute changes use jobs.update()
- Cross-share reuse: existing jobs shared between shares via DB records
- COMPLETED_WITH_WARNINGS: initial run failures don't trigger rollback
- Compliance: target assets never dropped during upgrades, full DB audit trail
"""

import asyncio
from datetime import datetime
from datetime import timezone
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Set
from typing import Tuple
from uuid import UUID

from loguru import logger

# Default batch size for parallel job initial runs
JOB_BATCH_SIZE = 5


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
            result.append(
                {
                    "full_name": t.full_name,
                    "type": t.table_type.value if t.table_type else "TABLE",
                    "name": t.name,
                }
            )
    return result


# ════════════════════════════════════════════════════════════════════════════
# Job Name Derivation
# ════════════════════════════════════════════════════════════════════════════


def _derive_job_name(job_name_prefix: str, source_asset: str, is_schema_expanded: bool = False) -> str:
    """
    Derive Databricks job name from prefix and source asset.

    - 3-tier direct: job_name_prefix IS the job name (e.g., 'job1')
    - 2-tier schema-expanded: {prefix}_{schema}_{object} (e.g., 'finance_sync_finance_revenue')
    """
    parts = source_asset.split(".")
    if is_schema_expanded and len(parts) == 3:
        # Schema-expanded object: concatenate to avoid collisions
        return f"{job_name_prefix}_{parts[1]}_{parts[2]}"
    elif len(parts) == 3:
        # 3-tier direct: prefix IS the job name
        return job_name_prefix
    elif len(parts) == 2:
        # Schema-level: should not reach here (expanded before this)
        return f"{job_name_prefix}_{parts[1]}"
    else:
        return job_name_prefix


def _derive_target_asset(
    source_asset: str,
    ext_catalog: str,
    ext_schema: str,
    prefix_assetname: str = "",
    target_asset_override: Optional[str] = None,
    is_schema_expanded: bool = False,
) -> str:
    """
    Derive 3-tier target asset name.

    - If target_asset_override is set: use it AS-IS (no prefix applied)
    - 3-tier direct: {ext_catalog}.{ext_schema}.{prefix}{source_schema}_{object}
    - Schema-expanded: {ext_catalog}.{ext_schema}.{prefix}{object} (object only)
    """
    ext_catalog = ext_catalog.strip()
    ext_schema = ext_schema.strip()
    prefix_assetname = prefix_assetname.strip() if prefix_assetname else ""

    if target_asset_override:
        return f"{ext_catalog}.{ext_schema}.{target_asset_override.strip()}"

    parts = source_asset.split(".")
    if len(parts) == 3 and not is_schema_expanded:
        # 3-tier direct: include source schema in target name for disambiguation
        table_name = f"{parts[1].strip()}_{parts[2].strip()}"
    else:
        # Schema-expanded or fallback: object name only
        table_name = parts[-1].strip()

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
                v = int(name[len(base_name) + 2 :])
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
    """Create a Databricks job. Returns dict with job_id on success, error string on failure."""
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


# ════════════════════════════════════════════════════════════════════════════
# Job Run Helpers (async for batch polling)
# ════════════════════════════════════════════════════════════════════════════


def _trigger_job_run(workspace_url: str, databricks_job_id: int) -> Dict[str, Any]:
    """Trigger a job run (non-blocking). Returns {"run_id": int} or {"error": str}."""
    from dbrx_api.dbrx_auth.token_gen import get_auth_token

    try:
        from databricks.sdk import WorkspaceClient
    except ImportError:
        return {"error": "Databricks SDK not available"}

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)
        run = w_client.jobs.run_now(job_id=databricks_job_id)
        logger.info("Job initial run triggered", databricks_job_id=databricks_job_id, run_id=run.run_id)
        return {"run_id": run.run_id}
    except Exception as e:
        logger.error("Failed to trigger job run", databricks_job_id=databricks_job_id, error=str(e))
        return {"error": str(e)}


async def _poll_single_run(workspace_url: str, run_id: int, max_wait: int = 3600) -> Dict[str, Any]:
    """Poll a single job run until completion. Returns {"status": ..., "error": ..., "run_id": ...}."""
    from dbrx_api.dbrx_auth.token_gen import get_auth_token

    try:
        from databricks.sdk import WorkspaceClient
    except ImportError:
        return {"status": "FAILED", "error": "Databricks SDK not available", "run_id": str(run_id)}

    try:
        elapsed = 0
        while elapsed < max_wait:
            session_token = get_auth_token(datetime.now(timezone.utc))[0]
            w_client = WorkspaceClient(host=workspace_url, token=session_token)
            run_info = w_client.jobs.get_run(run_id=run_id)
            life_cycle_state = run_info.state.life_cycle_state.value if run_info.state else ""

            if life_cycle_state in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
                result_state = (
                    run_info.state.result_state.value if run_info.state and run_info.state.result_state else ""
                )
                if result_state == "SUCCESS":
                    logger.info("Job initial run completed successfully", run_id=run_id)
                    return {"status": "COMPLETED", "error": None, "run_id": str(run_id)}
                else:
                    error_msg = ""
                    if run_info.state and run_info.state.state_message:
                        error_msg = run_info.state.state_message
                    logger.warning("Job initial run failed", run_id=run_id, result_state=result_state, error=error_msg)
                    return {
                        "status": "FAILED",
                        "error": error_msg or f"Run ended with state: {result_state}",
                        "run_id": str(run_id),
                    }
            await asyncio.sleep(120)
            elapsed += 120

        return {"status": "FAILED", "error": f"Timed out after {max_wait}s", "run_id": str(run_id)}

    except Exception as e:
        logger.error("Failed polling job run", run_id=run_id, error=str(e))
        return {"status": "FAILED", "error": str(e), "run_id": str(run_id)}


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
        logger.info("Deleted Databricks job", databricks_job_id=databricks_job_id)
    except Exception as e:
        logger.error("Failed to delete Databricks job", databricks_job_id=databricks_job_id, error=str(e))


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
# Phase 1: ensure_jobs() — Create Databricks jobs (NO initial run)
# ════════════════════════════════════════════════════════════════════════════


async def ensure_jobs(
    workspace_url: str,
    shares_config: List[Dict[str, Any]],
    rollback_list: List[Any],
    db_entries: List[Dict[str, Any]],
    created_resources: Optional[Dict[str, List]] = None,
    job_repo=None,
) -> Tuple[List[str], List[str]]:
    """Create all Databricks jobs (no initial run). Called by provisioning.py.

    Phase 1 only: prepare specs, create Databricks jobs, build db_entries.
    DB persistence happens immediately after this returns (like pipelines).
    Initial runs are triggered separately via run_and_poll_jobs().

    Returns (warnings, errors).
    """
    warnings: List[str] = []
    errors: List[str] = []

    # ── Prepare all job specs ─────────────────────────────────────────
    pending_specs: List[Dict[str, Any]] = []

    for share_cfg in shares_config:
        share_name = share_cfg.get("name", "")
        jobs = share_cfg.get("jobs") or []
        if not jobs:
            continue

        delta_share = share_cfg.get("delta_share") or {}
        ext_catalog_global = (delta_share.get("ext_catalog_name") or "").strip()
        ext_schema_global = (delta_share.get("ext_schema_name") or "").strip()
        prefix_assetname = (delta_share.get("prefix_assetname") or "").strip()

        for job_config in jobs:
            if not isinstance(job_config, dict):
                continue

            specs, spec_warnings, spec_errors = await _prepare_job_specs(
                workspace_url=workspace_url,
                share_name=share_name,
                job_config=job_config,
                ext_catalog_global=ext_catalog_global,
                ext_schema_global=ext_schema_global,
                prefix_assetname=prefix_assetname,
                job_repo=job_repo,
            )
            warnings.extend(spec_warnings)
            errors.extend(spec_errors)

            for spec in specs:
                if spec.get("_skip"):
                    if spec.get("_db_entry"):
                        db_entries.append(spec["_db_entry"])
                    if created_resources is not None and spec.get("_resource_label"):
                        created_resources.setdefault("jobs", []).append(spec["_resource_label"])
                else:
                    pending_specs.append(spec)

    if errors:
        return warnings, errors

    # ── Create Databricks jobs (no initial run) ───────────────────────
    total = len(pending_specs)
    if total > 0:
        logger.info(f"Creating {total} Databricks job(s)")

    # Separate update-in-place specs from new-creation specs
    update_specs = [s for s in pending_specs if s.get("_is_update")]
    create_specs = [s for s in pending_specs if not s.get("_is_update")]

    # ── In-place updates (no new job, no initial run) ─────────────────
    if update_specs:
        logger.info(f"Updating {len(update_specs)} existing job(s) in-place")
    for spec in update_specs:
        try:
            update_warnings = await _update_existing_job(
                workspace_url=workspace_url,
                spec=spec,
                db_entries=db_entries,
                created_resources=created_resources,
                job_repo=job_repo,
            )
            warnings.extend(update_warnings)
        except Exception as e:
            warnings.append(f"Job '{spec.get('job_name', '?')}': in-place update failed — {e}")

    # ── New job creation ──────────────────────────────────────────────
    if create_specs:
        logger.info(f"Creating {len(create_specs)} Databricks job(s)")

    for spec in create_specs:
        job_name = spec["job_name"]
        source_asset = spec["source_asset"]
        target_asset = spec["target_asset"]
        job_type = spec["job_type"]
        load_strategy = spec["load_strategy"]
        key_columns = spec.get("key_columns", "")
        watermark_column = spec.get("watermark_column", "")
        serverless = spec.get("serverless", True)
        cluster_config = spec.get("cluster_config")
        tags = spec.get("tags", {})
        notification = spec.get("notification", [])
        notification_type = spec.get("notification_type", ["failure", "success"])
        schedule_config = spec.get("schedule_config")
        is_upgrade = spec.get("_is_upgrade", False)

        configuration = _build_job_configuration(
            source_asset, target_asset, load_strategy, key_columns, watermark_column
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
            workspace_url,
            job_name,
            configuration,
            tags,
            job_type,
            serverless,
            cluster_config,
            schedule_dict,
            notifications_dict,
        )
        if isinstance(result, str):
            warnings.append(f"Job '{job_name}': Creation failed — {result}")
            continue

        databricks_job_id = str(result["job_id"])
        rollback_list.append({"type": "job", "job_name": job_name, "databricks_job_id": databricks_job_id})

        # Build DB entry (initial_run fields set to PENDING — updated after run)
        entry = {
            "action": "upgrade_new" if is_upgrade else "created",
            "share_name": spec["share_name"],
            "job_name": job_name,
            "databricks_job_id": databricks_job_id,
            "source_asset": source_asset,
            "target_asset": target_asset,
            "source_schema": spec.get("source_schema"),
            "job_type": job_type,
            "load_strategy": load_strategy,
            "key_columns": key_columns,
            "watermark_column": watermark_column,
            "schedule_type": "CRON" if schedule_dict else None,
            "cron_expression": schedule_dict.get("cron_expression", "") if schedule_dict else "",
            "cron_timezone": schedule_dict.get("time_zone", "UTC") if schedule_dict else "UTC",
            "serverless": serverless,
            "cluster_config": cluster_config,
            "tags": tags,
            "notification_list": _build_notification_struct(notification, notification_type),
            "initial_run_status": "PENDING",
            "initial_run_at": None,
            "initial_run_error": None,
        }

        if is_upgrade:
            entry["previous_job_name"] = spec.get("_old_job_name")
            entry["previous_databricks_job_id"] = spec.get("_old_databricks_job_id")
            entry["previous_load_strategy"] = spec.get("_old_load_strategy")
            entry["upgrade_reason"] = (
                f"Upgraded from {spec.get('_old_load_strategy', '?').upper()} to {load_strategy.upper()}. "
                f"New keys: {key_columns or 'N/A'}, watermark: {watermark_column or 'N/A'}."
            )
            entry["_old_databricks_job_id"] = spec.get("_old_databricks_job_id")
            entry["_old_job_name"] = spec.get("_old_job_name")

        db_entries.append(entry)

        if created_resources is not None:
            label = job_name
            if is_upgrade:
                label = f"{job_name} (upgrade from {spec.get('_old_job_name', '?')})"
            created_resources.setdefault("jobs", []).append(label)

        logger.info(f"Job '{job_name}' created in Databricks", databricks_job_id=databricks_job_id)

    return warnings, errors


# ════════════════════════════════════════════════════════════════════════════
# In-Place Job Update (no new job, no initial run)
# ════════════════════════════════════════════════════════════════════════════


async def _update_existing_job(
    workspace_url: str,
    spec: Dict[str, Any],
    db_entries: List[Dict[str, Any]],
    created_resources: Optional[Dict[str, List]],
    job_repo=None,
) -> List[str]:
    """Update an existing Databricks job in-place (compute, schedule, notifications, tags).

    No new job is created. No initial run is triggered.
    Returns list of warnings.
    """
    from dbrx_api.dbrx_auth.token_gen import get_auth_token

    warnings: List[str] = []
    job_name = spec["job_name"]
    dbrx_job_id = spec["_existing_databricks_job_id"]
    existing_rec = spec["_existing_db_record"]
    schedule_config = spec.get("schedule_config")
    tags = spec.get("tags", {})
    tags_to_remove = spec.get("tags_to_remove", [])
    notification = spec.get("notification", [])
    notification_type = spec.get("notification_type", ["failure", "success"])
    notification_to_add = spec.get("notification_to_add")
    notification_to_remove = spec.get("notification_to_remove")
    serverless = spec.get("serverless", True)
    cluster_config = spec.get("cluster_config")

    try:
        from databricks.sdk import WorkspaceClient

        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)

        # Read current job settings
        current_job = w_client.jobs.get(job_id=int(dbrx_job_id))
        if not current_job or not current_job.settings:
            warnings.append(f"Job '{job_name}': could not read current settings from Databricks")
            return warnings

        changes_made: List[str] = []

        # ── Build single merged settings dict, apply all mutations, one reset ──
        if not hasattr(current_job.settings, "as_dict"):
            _msg = f"Job '{job_name}': cannot serialize current settings — skipping in-place update"
            logger.error(_msg)
            warnings.append(_msg)
            return warnings

        import json as _json_mod

        _job_dict = current_job.settings.as_dict()
        _needs_reset = False

        # ── Compute switch (serverless ↔ cluster) ────────────────────
        _old_serverless = existing_rec.get("serverless", True)
        if serverless != _old_serverless:
            if serverless:
                for _t in _job_dict.get("tasks", []):
                    _t.pop("job_cluster_key", None)
                    _t.pop("new_cluster", None)
                    _t["environment_key"] = "default"
                _job_dict["job_clusters"] = []
                _job_dict["environments"] = [{"environment_key": "default", "spec": {"client": "1"}}]
            else:
                _cc = cluster_config or {
                    "spark_version": "15.4.x-scala2.12",
                    "node_type_id": "Standard_D4s_v3",
                    "driver_node_type_id": "Standard_D4s_v3",
                    "autoscale": {"min_workers": 1, "max_workers": 5},
                }
                for _t in _job_dict.get("tasks", []):
                    _t.pop("environment_key", None)
                    _t["job_cluster_key"] = "default"
                _job_dict["job_clusters"] = [{"job_cluster_key": "default", "new_cluster": _cc}]
                _job_dict.pop("environments", None)
            _needs_reset = True
            changes_made.append(f"compute: {'serverless' if serverless else 'cluster'}")

        # ── Schedule ─────────────────────────────────────────────────
        schedule_dict = _build_schedule_dict(schedule_config)
        if schedule_config and isinstance(schedule_config, dict) and schedule_config.get("action") == "remove":
            _job_dict.pop("schedule", None)
            _needs_reset = True
            changes_made.append("schedule: removed")
        elif schedule_dict:
            _db_cron = existing_rec.get("cron_expression", "")
            _db_tz = existing_rec.get("cron_timezone", "UTC")
            _new_cron = schedule_dict.get("cron_expression", "")
            _new_tz = schedule_dict.get("time_zone", "UTC")
            if _new_cron != _db_cron or _new_tz != _db_tz:
                _job_dict["schedule"] = {
                    "quartz_cron_expression": _new_cron,
                    "timezone_id": _new_tz,
                    "pause_status": "UNPAUSED",
                }
                _needs_reset = True
                changes_made.append(f"schedule: cron={_new_cron}, tz={_new_tz}")

        # ── Tags (append-only + explicit removal) ────────────────────
        existing_tags = existing_rec.get("tags") or {}
        if not isinstance(existing_tags, dict):
            try:
                existing_tags = _json_mod.loads(str(existing_tags)) if existing_tags else {}
            except Exception:
                existing_tags = {}
        if not isinstance(existing_tags, dict):
            existing_tags = {}
        effective_tags = {**existing_tags}
        if tags:
            effective_tags.update(tags)
        for k in tags_to_remove:
            effective_tags.pop(k, None)
        if effective_tags != existing_tags:
            _job_dict["tags"] = effective_tags
            _needs_reset = True
            changes_made.append("tags updated")

        # ── Single reset with all mutations applied ──────────────────
        if _needs_reset:
            w_client.jobs.reset(job_id=int(dbrx_job_id), new_settings=_job_dict)
        else:
            logger.info(f"Job '{job_name}': no Databricks settings changes needed")

        # ── Notifications (separate API — not part of jobs.reset) ────
        if notification_to_add:
            try:
                from dbrx_api.jobs.dbrx_jobs import add_job_notifications

                add_result = add_job_notifications(
                    dltshr_workspace_url=workspace_url,
                    job_name=job_name,
                    email_notifications=notification_to_add,
                    email_notification_type=notification_type,
                )
                if isinstance(add_result, str):
                    logger.warning(f"Job '{job_name}': notification add issue: {add_result}")
                else:
                    changes_made.append(f"notifications added: {notification_to_add}")
            except Exception as notif_err:
                logger.warning(f"Job '{job_name}': failed to add notifications: {notif_err}")

        if notification_to_remove:
            try:
                from dbrx_api.jobs.dbrx_jobs import remove_job_notifications

                remove_result = remove_job_notifications(
                    dltshr_workspace_url=workspace_url,
                    job_name=job_name,
                    email_notifications_to_remove=notification_to_remove,
                )
                if isinstance(remove_result, str):
                    logger.warning(f"Job '{job_name}': notification remove issue: {remove_result}")
                else:
                    changes_made.append(f"notifications removed")
            except Exception as notif_err:
                logger.warning(f"Job '{job_name}': failed to remove notifications: {notif_err}")

        if changes_made:
            logger.info(f"Job '{job_name}': updated in-place — {', '.join(changes_made)}")
        else:
            logger.info(f"Job '{job_name}': no Databricks changes needed")

        # Build DB entry for the update
        _notif_struct = _build_notification_struct(notification, notification_type)
        entry = {
            "action": "updated",
            "share_name": spec["share_name"],
            "job_name": job_name,
            "databricks_job_id": dbrx_job_id,
            "source_asset": spec.get("source_asset", ""),
            "target_asset": spec.get("target_asset", ""),
            "source_schema": spec.get("source_schema"),
            "job_type": spec.get("job_type", existing_rec.get("job_type", "FULL_REFRESH")),
            "load_strategy": spec.get("load_strategy", existing_rec.get("load_strategy", "full_refresh")),
            "key_columns": spec.get("key_columns", existing_rec.get("key_columns", "")),
            "watermark_column": spec.get("watermark_column", existing_rec.get("watermark_column", "")),
            "schedule_type": "CRON" if schedule_dict else existing_rec.get("schedule_type"),
            "cron_expression": (
                schedule_dict.get("cron_expression", "") if schedule_dict else existing_rec.get("cron_expression", "")
            ),
            "cron_timezone": (
                schedule_dict.get("time_zone", "UTC") if schedule_dict else existing_rec.get("cron_timezone", "UTC")
            ),
            "serverless": serverless,
            "cluster_config": cluster_config if not serverless else None,
            "tags": effective_tags,
            "notification_list": _notif_struct if notification else existing_rec.get("notification_list"),
            "initial_run_status": existing_rec.get("initial_run_status"),
            "initial_run_at": existing_rec.get("initial_run_at"),
            "initial_run_error": existing_rec.get("initial_run_error"),
        }
        db_entries.append(entry)

        if created_resources is not None:
            created_resources.setdefault("jobs", []).append(f"{job_name} (updated)")

    except Exception as e:
        logger.opt(exception=True).warning(f"Job '{job_name}': in-place update failed: {e}")
        warnings.append(f"Job '{job_name}': in-place update failed — {e}")

    return warnings


# ════════════════════════════════════════════════════════════════════════════
# Phase 2: run_and_poll_jobs() — Trigger + poll + update DB in batches
# ════════════════════════════════════════════════════════════════════════════


async def run_and_poll_jobs(
    workspace_url: str,
    job_db_entries: List[Dict[str, Any]],
    job_repo=None,
    rollback_list: Optional[List[Any]] = None,
) -> Tuple[List[str], List[Dict[str, Any]]]:
    """Trigger initial runs, poll in batches of JOB_BATCH_SIZE, update DB per batch.

    Called by provisioning.py AFTER ensure_jobs + persist_jobs_to_db.
    DB records already exist with initial_run_status=PENDING.

    For each batch of 5:
      1. Trigger all runs
      2. Poll all concurrently (asyncio.gather, 2-min interval, 60-min max)
      3. Update each job's DB record with run result
      4. Handle upgrade failures (delete new job, keep old)

    Returns (warnings, failed_jobs).
    """
    # Filter to entries that need an initial run:
    # - Newly created or upgraded jobs with PENDING status
    # - Updated jobs whose prior run FAILED (target likely missing — retry)
    runnable = [
        e
        for e in job_db_entries
        if e.get("databricks_job_id")
        and (
            (e.get("action") in ("created", "upgrade_new") and e.get("initial_run_status") == "PENDING")
            or (e.get("action") == "updated" and e.get("initial_run_status") == "FAILED")
        )
    ]

    if not runnable:
        return [], []

    warnings: List[str] = []
    failed_jobs: List[Dict[str, Any]] = []
    total = len(runnable)
    logger.info(
        f"Running initial jobs: {total} job(s)"
        + (f" in batches of {JOB_BATCH_SIZE}" if total > JOB_BATCH_SIZE else "")
    )

    for batch_start in range(0, total, JOB_BATCH_SIZE):
        batch = runnable[batch_start : batch_start + JOB_BATCH_SIZE]
        batch_num = (batch_start // JOB_BATCH_SIZE) + 1
        total_batches = (total + JOB_BATCH_SIZE - 1) // JOB_BATCH_SIZE
        logger.info(f"Job run batch {batch_num}/{total_batches}: Triggering {len(batch)} job(s)")

        # ── Trigger all runs in this batch ────────────────────────────
        run_map: Dict[int, Dict[str, Any]] = {}  # batch-index -> entry with run_id
        for idx, entry in enumerate(batch):
            dbrx_id = int(entry["databricks_job_id"])
            trigger_result = _trigger_job_run(workspace_url, dbrx_id)
            if "error" in trigger_result:
                entry["initial_run_status"] = "FAILED"
                entry["initial_run_error"] = trigger_result["error"]
                entry["initial_run_at"] = datetime.now(timezone.utc)
            else:
                entry["_run_id"] = trigger_result["run_id"]
                run_map[idx] = entry

        # ── Poll all running jobs concurrently ────────────────────────
        if run_map:
            logger.info(f"Polling {len(run_map)} job run(s) concurrently")
            ordered_indices = list(run_map.keys())
            poll_coros = [_poll_single_run(workspace_url, run_map[idx]["_run_id"]) for idx in ordered_indices]
            poll_results = await asyncio.gather(*poll_coros, return_exceptions=True)

            for idx, poll_result in zip(ordered_indices, poll_results):
                entry = run_map[idx]
                if isinstance(poll_result, Exception):
                    entry["initial_run_status"] = "FAILED"
                    entry["initial_run_error"] = str(poll_result)
                else:
                    entry["initial_run_status"] = poll_result["status"]
                    entry["initial_run_error"] = poll_result.get("error")
                entry["initial_run_at"] = datetime.now(timezone.utc)

        # ── Update DB records + handle failures per batch ─────────────
        for entry in batch:
            job_name = entry["job_name"]
            run_status = entry.get("initial_run_status", "FAILED")
            run_error = entry.get("initial_run_error")
            run_at = entry.get("initial_run_at", datetime.now(timezone.utc))
            is_upgrade = entry.get("action") == "upgrade_new"

            if run_status == "FAILED" and is_upgrade:
                # Upgrade failed — delete new job, keep old running
                _delete_databricks_job(workspace_url, entry["databricks_job_id"])
                if rollback_list is not None:
                    rollback_list[:] = [
                        r
                        for r in rollback_list
                        if not (isinstance(r, dict) and r.get("databricks_job_id") == entry["databricks_job_id"])
                    ]
                old_name = entry.get("_old_job_name", "?")
                old_strategy = entry.get("previous_load_strategy", "?")
                warnings.append(
                    f"Job '{job_name}': Upgrade from {old_strategy} to {entry.get('load_strategy', '?')} FAILED "
                    f"(initial run error: {run_error}). "
                    f"Old job '{old_name}' continues operating. Fix and resubmit."
                )
                failed_jobs.append({"job_name": job_name, "share_name": entry.get("share_name"), "message": run_error})
                # Soft-delete the DB record we just created
                if job_repo:
                    try:
                        existing = await job_repo.list_by_job_name(job_name)
                        for rec in existing:
                            await job_repo.soft_delete(
                                rec["job_id"],
                                "orchestrator",
                                f"Upgrade failed: initial run error. Old job '{old_name}' preserved.",
                            )
                    except Exception as del_err:
                        logger.warning(f"Failed to soft-delete failed upgrade job '{job_name}': {del_err}")
                continue

            if run_status == "FAILED":
                warnings.append(
                    f"Job '{job_name}': Initial run FAILED ({run_error}). "
                    f"Job created and scheduled but needs attention. Fix source/config and resubmit UPDATE pack."
                )
                failed_jobs.append({"job_name": job_name, "share_name": entry.get("share_name"), "message": run_error})

            # Update DB record with run status
            if job_repo:
                try:
                    existing = await job_repo.list_by_job_name(job_name)
                    if existing:
                        rec = existing[0]
                        await job_repo.upsert_from_config(
                            share_id=rec["share_id"],
                            share_pack_id=rec["share_pack_id"],
                            job_name=job_name,
                            databricks_job_id=entry["databricks_job_id"],
                            source_asset=rec.get("source_asset", ""),
                            target_asset=rec.get("target_asset", ""),
                            job_type=rec.get("job_type", "FULL_REFRESH"),
                            load_strategy=rec.get("load_strategy", "full_refresh"),
                            key_columns=rec.get("key_columns", ""),
                            watermark_column=rec.get("watermark_column", ""),
                            schedule_type=rec.get("schedule_type"),
                            cron_expression=rec.get("cron_expression", ""),
                            cron_timezone=rec.get("cron_timezone", "UTC"),
                            serverless=rec.get("serverless", True),
                            cluster_config=rec.get("cluster_config"),
                            tags=rec.get("tags"),
                            notification_list=rec.get("notification_list"),
                            source_schema=rec.get("source_schema"),
                            initial_run_status=run_status,
                            initial_run_at=run_at,
                            initial_run_error=run_error,
                            previous_job_name=rec.get("previous_job_name"),
                            previous_databricks_job_id=rec.get("previous_databricks_job_id"),
                            previous_load_strategy=rec.get("previous_load_strategy"),
                            upgrade_reason=rec.get("upgrade_reason"),
                            created_by="orchestrator",
                            job_id=rec["job_id"],
                        )
                        logger.info(f"Updated job '{job_name}' DB record: initial_run_status={run_status}")
                except Exception as db_err:
                    logger.warning(f"Failed to update run status for job '{job_name}': {db_err}")

            logger.info(f"Job '{job_name}' initial run: {run_status}", databricks_job_id=entry["databricks_job_id"])

        logger.info(f"Job run batch {batch_num}/{total_batches} complete")

    return warnings, failed_jobs


# ════════════════════════════════════════════════════════════════════════════
# Phase 3: attach_job_targets_to_shares() — Attach target assets to shares
# ════════════════════════════════════════════════════════════════════════════


async def attach_job_targets_to_shares(
    workspace_url: str,
    job_db_entries: List[Dict[str, Any]],
    share_db_entries: List[Dict[str, Any]],
    share_rollback_list: List[Any],
    job_repo=None,
) -> List[Dict[str, Any]]:
    """Attach job target assets to their respective Databricks shares.

    Called AFTER run_and_poll_jobs — only attaches targets for jobs whose
    initial run completed (COMPLETED or FAILED with job preserved).

    Also updates share_db_entries with the attached assets so the DB
    share records include the job targets in share_assets.

    Returns list of failures (job_name, share_name, message).
    """
    from dbrx_api.dltshr.share import add_data_object_to_share
    from dbrx_api.workflow.orchestrator.share_flow import _assets_to_objects_dict

    if not job_db_entries:
        return []

    failures: List[Dict[str, Any]] = []
    attached: Dict[str, List[str]] = {}  # share_name -> [target_assets]

    # Index share_db_entries by name for updating share_assets
    share_entry_by_name: Dict[str, Dict[str, Any]] = {}
    for se in share_db_entries:
        share_entry_by_name[se.get("share_name", "")] = se

    for entry in job_db_entries:
        action = entry.get("action", "")
        if action not in ("created", "upgrade_new", "updated"):
            continue

        target_asset = entry.get("target_asset", "").strip()
        share_name = entry.get("share_name", "").strip()
        job_name = entry.get("job_name", "")
        run_status = entry.get("initial_run_status", "PENDING")

        if not target_asset or not share_name:
            continue

        # Only attach if the target table likely exists (run completed or failed but job stayed)
        if run_status == "PENDING":
            logger.debug(f"Job '{job_name}': skipping target attach — initial run not yet complete")
            continue

        # Verify target table exists in Databricks before attaching
        _target_exists = False
        try:
            from databricks.sdk import WorkspaceClient
            from dbrx_api.dbrx_auth.token_gen import get_auth_token

            session_token = get_auth_token(datetime.now(timezone.utc))[0]
            w_client = WorkspaceClient(host=workspace_url, token=session_token)
            w_client.tables.get(full_name=target_asset)
            _target_exists = True
        except Exception:
            _target_exists = False

        # Target missing — retry: re-trigger the job once, poll, then check again
        if not _target_exists:
            dbrx_job_id = entry.get("databricks_job_id", "")
            if dbrx_job_id:
                load_strategy = entry.get("load_strategy", "")
                logger.info(
                    f"Job '{job_name}': target '{target_asset}' not found — " f"re-triggering job (retry once)"
                )

                # Clean __sync_state for incremental jobs so re-run starts fresh
                if load_strategy in ("scd1", "scd2"):
                    _target_parts = target_asset.split(".")
                    if len(_target_parts) == 3:
                        try:
                            w_client.statement_execution.execute_statement(
                                warehouse_id="",
                                statement=(
                                    f"DELETE FROM {_target_parts[0]}.{_target_parts[1]}.__sync_state "
                                    f"WHERE job_name = '{job_name}'"
                                ),
                                catalog=_target_parts[0],
                                schema=_target_parts[1],
                            )
                            logger.info(f"Job '{job_name}': cleaned __sync_state before retry")
                        except Exception:
                            pass

                # Re-trigger and poll
                retry_result = await _poll_single_run(
                    workspace_url,
                    _trigger_job_run(workspace_url, int(dbrx_job_id)).get("run_id", 0),
                )
                if retry_result.get("status") == "COMPLETED":
                    # Check target again
                    try:
                        session_token = get_auth_token(datetime.now(timezone.utc))[0]
                        w_client = WorkspaceClient(host=workspace_url, token=session_token)
                        w_client.tables.get(full_name=target_asset)
                        _target_exists = True
                        logger.info(f"Job '{job_name}': target '{target_asset}' created on retry")
                    except Exception:
                        pass

        if not _target_exists:
            load_strategy = entry.get("load_strategy", "")
            is_incremental = load_strategy in ("scd1", "scd2")
            logger.warning(
                f"Job '{job_name}': target '{target_asset}' still missing after retry. "
                + (
                    f"Source likely has no data for {load_strategy.upper()} merge. "
                    f"Ensure source has data and resubmit YAML."
                    if is_incremental
                    else "Target not found after job run + retry."
                )
            )
            failures.append(
                {
                    "job_name": job_name,
                    "share_name": share_name,
                    "message": (
                        f"Target '{target_asset}' not created after retry. "
                        + (
                            f"Source has no data for {load_strategy.upper()} merge."
                            if is_incremental
                            else "Target not found."
                        )
                    ),
                }
            )
            continue

        # Attach target to share
        single_obj = _assets_to_objects_dict([target_asset])
        add_result = add_data_object_to_share(
            dltshr_workspace_url=workspace_url,
            share_name=share_name,
            objects_to_add=single_obj,
        )

        if isinstance(add_result, str) and "already" not in add_result.lower():
            logger.error(f"Job '{job_name}': failed to attach '{target_asset}' to share '{share_name}': {add_result}")
            failures.append(
                {
                    "job_name": job_name,
                    "share_name": share_name,
                    "message": f"Asset attachment failed: {add_result}",
                }
            )
            continue

        attached.setdefault(share_name, []).append(target_asset)
        share_rollback_list.append(
            ("updated", share_name, single_obj, {"tables": [], "views": [], "schemas": []}, [], [])
        )
        logger.success(f"Job '{job_name}': attached '{target_asset}' to share '{share_name}'")

        # Update share_db_entry with the new asset
        if share_name in share_entry_by_name:
            se = share_entry_by_name[share_name]
            existing_assets = se.get("share_assets") or []
            if target_asset not in existing_assets:
                existing_assets.append(target_asset)
                se["share_assets"] = existing_assets

    total_attached = sum(len(v) for v in attached.values())
    if total_attached > 0:
        logger.info(f"Attached {total_attached} job target(s) to shares: {dict(attached)}")

    # ── Second pass: recover unattached targets from prior runs ───────
    # For jobs that were skipped (already exist in DB from prior run),
    # their targets may not be attached if the prior run's attach phase failed.
    if job_repo:
        share_names = {se.get("share_name", "") for se in share_db_entries if se.get("share_name")}
        for sname in share_names:
            try:
                from dbrx_api.dltshr.share import get_shares

                share_info = get_shares(share_name=sname, dltshr_workspace_url=workspace_url)
                current_share_objects: set = set()
                if share_info and hasattr(share_info, "objects") and share_info.objects:
                    for obj in share_info.objects:
                        if hasattr(obj, "name") and obj.name:
                            current_share_objects.add(obj.name)

                db_jobs = await job_repo.list_by_share_name(sname, include_deleted=False)
                for job_rec in db_jobs:
                    _tgt = (job_rec.get("target_asset") or "").strip()
                    _jname = job_rec.get("job_name", "?")
                    if not _tgt or _tgt in current_share_objects or _tgt in attached.get(sname, []):
                        continue

                    # Target not in share — check if it exists in Databricks
                    try:
                        from databricks.sdk import WorkspaceClient
                        from dbrx_api.dbrx_auth.token_gen import get_auth_token

                        _token = get_auth_token(datetime.now(timezone.utc))[0]
                        _wc = WorkspaceClient(host=workspace_url, token=_token)
                        _wc.tables.get(full_name=_tgt)
                    except Exception:
                        continue  # Target doesn't exist in Databricks — can't attach

                    # Target exists but not in share — attach it (recovery)
                    _single = _assets_to_objects_dict([_tgt])
                    _add_res = add_data_object_to_share(
                        dltshr_workspace_url=workspace_url,
                        share_name=sname,
                        objects_to_add=_single,
                    )
                    if isinstance(_add_res, str) and "already" not in _add_res.lower():
                        logger.warning(f"Recovery: failed to attach '{_tgt}' to share '{sname}': {_add_res}")
                    else:
                        attached.setdefault(sname, []).append(_tgt)
                        logger.info(
                            f"Recovery: attached previously unattached target '{_tgt}' to share '{sname}' (job '{_jname}')"
                        )
                        if sname in share_entry_by_name:
                            _se = share_entry_by_name[sname]
                            _ea = _se.get("share_assets") or []
                            if _tgt not in _ea:
                                _ea.append(_tgt)
                                _se["share_assets"] = _ea
            except Exception as recovery_err:
                logger.debug(f"Recovery pass for share '{sname}' skipped: {recovery_err}")

    return failures


# ════════════════════════════════════════════════════════════════════════════
# Job Spec Preparation
# ════════════════════════════════════════════════════════════════════════════


async def _prepare_job_specs(
    workspace_url: str,
    share_name: str,
    job_config: Dict[str, Any],
    ext_catalog_global: str,
    ext_schema_global: str,
    prefix_assetname: str,
    job_repo,
) -> Tuple[List[Dict[str, Any]], List[str], List[str]]:
    """
    Prepare job specs from a single job_config entry.

    Returns (specs, warnings, errors).
    Each spec is a dict with all info needed to create a job.
    Specs marked _skip=True are reuse/no-op entries.
    """
    specs: List[Dict[str, Any]] = []
    warnings: List[str] = []
    errors: List[str] = []

    job_prefix = job_config.get("job_name_prefix", "")
    source_asset = (job_config.get("source_asset") or "").strip()
    is_reuse = job_config.get("reuse", False)
    _raw_scd = (job_config.get("scd_type") or job_config.get("load_strategy") or "full_refresh").strip().lower()
    load_strategy = {"1": "scd1", "2": "scd2", "scd1": "scd1", "scd2": "scd2"}.get(_raw_scd, "full_refresh")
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
    notification_to_add = job_config.get("notification_to_add")
    notification_to_remove = job_config.get("notification_to_remove")
    schedule_config = job_config.get("schedule")
    object_overrides = job_config.get("object_overrides") or []
    tags_to_remove = job_config.get("tags_to_remove") or []

    # Common params shared across all objects from this job_config
    common = {
        "share_name": share_name,
        "job_prefix": job_prefix,
        "ext_catalog": ext_catalog,
        "ext_schema": ext_schema,
        "prefix_assetname": prefix_assetname,
        "serverless": serverless,
        "cluster_config": cluster_config,
        "tags": tags,
        "tags_to_remove": tags_to_remove,
        "notification": notification,
        "notification_type": notification_type,
        "notification_to_add": notification_to_add,
        "notification_to_remove": notification_to_remove,
        "schedule_config": schedule_config,
    }

    # ── Resolve objects to process ────────────────────────────────────
    objects_to_process: List[Dict[str, Any]] = []
    source_schema_origin: Optional[str] = None

    if not source_asset and is_reuse:
        objects_to_process.append(
            {
                "source_asset": "",
                "load_strategy": load_strategy,
                "key_columns": key_columns,
                "watermark_column": watermark_column,
                "is_reuse": True,
            }
        )
    elif source_asset and len(source_asset.split(".")) == 2:
        # Schema-level: auto-discover
        catalog, schema = source_asset.split(".")
        source_schema_origin = source_asset

        try:
            discovered = _discover_schema_objects(workspace_url, catalog, schema)
        except Exception as e:
            errors.append(f"Job '{job_prefix}': Schema discovery failed for '{source_asset}': {e}")
            return specs, warnings, errors

        if not discovered:
            errors.append(f"Job '{job_prefix}': Schema '{source_asset}' is empty")
            return specs, warnings, errors

        override_map = {}
        for ov in object_overrides:
            if isinstance(ov, dict):
                ov_name = (ov.get("name") or "").strip()
                override_map[ov_name.lower()] = ov

        for obj in discovered:
            obj_full_name = obj["full_name"]
            obj_lower = obj_full_name.lower()

            if job_repo:
                existing_jobs = await job_repo.list_by_source_asset(obj_full_name)
                if existing_jobs:
                    existing_name = existing_jobs[0].get("job_name", "?")
                    existing_type = existing_jobs[0].get("job_type", "?")
                    logger.debug(
                        f"Job '{job_prefix}': '{obj_full_name}' skipped — already covered by "
                        f"job '{existing_name}' ({existing_type})"
                    )
                    continue

            ov = override_map.get(obj_lower)
            if ov:
                _ov_scd = (ov.get("scd_type") or ov.get("load_strategy") or "full_refresh").strip().lower()
                _ov_load = {"1": "scd1", "2": "scd2", "scd1": "scd1", "scd2": "scd2"}.get(_ov_scd, "full_refresh")
                objects_to_process.append(
                    {
                        "source_asset": obj_full_name,
                        "load_strategy": _ov_load,
                        "key_columns": ov.get("key_columns", ""),
                        "watermark_column": ov.get("watermark_column", ""),
                        "is_reuse": False,
                    }
                )
            else:
                objects_to_process.append(
                    {
                        "source_asset": obj_full_name,
                        "load_strategy": "full_refresh",
                        "key_columns": "",
                        "watermark_column": "",
                        "is_reuse": False,
                    }
                )

        logger.info(
            f"Job '{job_prefix}': Schema '{source_asset}' resolved to "
            f"{len(objects_to_process)} object(s) (from {len(discovered)} discovered)"
        )
    else:
        objects_to_process.append(
            {
                "source_asset": source_asset,
                "load_strategy": load_strategy,
                "key_columns": key_columns,
                "watermark_column": watermark_column,
                "is_reuse": is_reuse,
            }
        )

    # ── Build a spec for each resolved object ─────────────────────────
    is_single_object = len(objects_to_process) == 1

    for obj_info in objects_to_process:
        obj_source = obj_info["source_asset"]
        obj_load = obj_info["load_strategy"]
        obj_keys = obj_info["key_columns"]
        obj_wm = obj_info["watermark_column"]
        obj_reuse = obj_info.get("is_reuse", False)

        _from_schema = source_schema_origin is not None
        job_name = (
            _derive_job_name(job_prefix, obj_source, is_schema_expanded=_from_schema) if obj_source else job_prefix
        )
        tgt_override = target_asset_override if is_single_object else None
        logger.debug(
            f"Deriving target for job '{job_prefix}': prefix_assetname={prefix_assetname!r}, "
            f"ext_catalog={ext_catalog!r}, ext_schema={ext_schema!r}, obj_source={obj_source!r}, "
            f"schema_expanded={_from_schema}"
        )
        target_asset = (
            _derive_target_asset(
                obj_source, ext_catalog, ext_schema, prefix_assetname, tgt_override, is_schema_expanded=_from_schema
            )
            if obj_source
            else ""
        )
        job_type = _determine_job_type(obj_load)

        # ── Check for existing job (reuse / upgrade / no-op) ──────────
        existing_db_record = None
        if job_repo and obj_source:
            existing_by_source = await job_repo.list_by_source_asset(obj_source)
            if existing_by_source:
                existing_db_record = existing_by_source[0]

        # Reuse path
        if obj_reuse:
            if existing_db_record:
                logger.info(
                    f"Job '{job_name}': Reusing existing job "
                    f"(databricks_job_id: {existing_db_record.get('databricks_job_id')})"
                )
                specs.append(
                    {
                        "_skip": True,
                        "_db_entry": {
                            "action": "reuse",
                            "share_name": share_name,
                            "job_name": existing_db_record.get("job_name", job_name),
                            "databricks_job_id": existing_db_record.get("databricks_job_id", ""),
                            "source_asset": existing_db_record.get("source_asset", obj_source),
                            "target_asset": existing_db_record.get("target_asset", target_asset),
                            "source_schema": existing_db_record.get("source_schema"),
                            "job_type": existing_db_record.get("job_type", job_type),
                            "load_strategy": existing_db_record.get("load_strategy", obj_load),
                            "key_columns": existing_db_record.get("key_columns", ""),
                            "watermark_column": existing_db_record.get("watermark_column", ""),
                            "schedule_type": existing_db_record.get("schedule_type"),
                            "cron_expression": existing_db_record.get("cron_expression", ""),
                            "cron_timezone": existing_db_record.get("cron_timezone", "UTC"),
                            "serverless": existing_db_record.get("serverless", True),
                            "cluster_config": existing_db_record.get("cluster_config"),
                            "tags": existing_db_record.get("tags", {}),
                            "notification_list": existing_db_record.get("notification_list", {}),
                        },
                        "_resource_label": f"{job_name} (reused)",
                    }
                )
            else:
                errors.append(
                    f"Job '{job_name}': reuse=true but no existing job found for "
                    f"source_asset '{obj_source}'. Create the job first."
                )
            continue

        # Upgrade detection
        if existing_db_record:
            existing_strategy = existing_db_record.get("load_strategy", "")
            if existing_strategy != obj_load:
                new_job_name = await _derive_upgrade_job_name(job_name, job_repo)
                target_asset = existing_db_record.get("target_asset", target_asset)
                existing_dbrx_id = existing_db_record.get("databricks_job_id", "")

                specs.append(
                    {
                        **common,
                        "job_name": new_job_name,
                        "source_asset": obj_source,
                        "target_asset": target_asset,
                        "source_schema": source_schema_origin,
                        "load_strategy": obj_load,
                        "key_columns": obj_keys,
                        "watermark_column": obj_wm,
                        "job_type": job_type,
                        "_is_upgrade": True,
                        "_old_job_name": existing_db_record.get("job_name", job_name),
                        "_old_databricks_job_id": existing_dbrx_id,
                        "_old_load_strategy": existing_strategy,
                    }
                )
            else:
                # Same load_strategy — check for in-place field changes
                _existing_dbrx_id = existing_db_record.get("databricks_job_id", "")
                _existing_job_name = existing_db_record.get("job_name", job_name)
                _has_changes = False

                # Compute change
                if serverless != existing_db_record.get("serverless", True):
                    _has_changes = True
                # Schedule change
                _yaml_sched = _build_schedule_dict(schedule_config)
                _db_cron = existing_db_record.get("cron_expression", "")
                _db_tz = existing_db_record.get("cron_timezone", "UTC")
                if _yaml_sched:
                    if (
                        _yaml_sched.get("cron_expression", "") != _db_cron
                        or _yaml_sched.get("time_zone", "UTC") != _db_tz
                    ):
                        _has_changes = True
                elif (
                    schedule_config and isinstance(schedule_config, dict) and schedule_config.get("action") == "remove"
                ):
                    if _db_cron:
                        _has_changes = True
                # Notification changes
                if notification_to_add or notification_to_remove:
                    _has_changes = True
                if notification:
                    # Compare normalized: YAML list → struct, then compare to DB struct
                    _yaml_notif = _build_notification_struct(notification, notification_type)
                    _db_notif = existing_db_record.get("notification_list") or {}
                    if isinstance(_db_notif, str):
                        import json as _json

                        try:
                            _db_notif = _json.loads(_db_notif)
                        except Exception:
                            _db_notif = {}
                    if _yaml_notif != _db_notif:
                        _has_changes = True
                # Tag changes
                _db_tags = existing_db_record.get("tags") or {}
                if isinstance(_db_tags, str):
                    import json as _json

                    try:
                        _db_tags = _json.loads(_db_tags)
                    except Exception:
                        _db_tags = {}
                if tags and tags != _db_tags:
                    _has_changes = True
                if tags_to_remove:
                    _has_changes = True
                # Cluster config change
                _db_cc = existing_db_record.get("cluster_config") or {}
                if isinstance(_db_cc, str):
                    import json as _json

                    try:
                        _db_cc = _json.loads(_db_cc)
                    except Exception:
                        _db_cc = {}
                if cluster_config and cluster_config != _db_cc:
                    _has_changes = True

                if _has_changes:
                    logger.info(f"Job '{_existing_job_name}': in-place update detected (same strategy, field changes)")
                    specs.append(
                        {
                            **common,
                            "job_name": _existing_job_name,
                            "source_asset": obj_source,
                            "target_asset": existing_db_record.get("target_asset", target_asset),
                            "source_schema": source_schema_origin,
                            "load_strategy": obj_load,
                            "key_columns": obj_keys,
                            "watermark_column": obj_wm,
                            "job_type": job_type,
                            "_is_update": True,
                            "_is_upgrade": False,
                            "_existing_databricks_job_id": _existing_dbrx_id,
                            "_existing_db_record": existing_db_record,
                        }
                    )
                else:
                    logger.info(f"Job '{_existing_job_name}': no changes detected, skipping")
                    specs.append({"_skip": True})
            continue

        # New job creation
        specs.append(
            {
                **common,
                "job_name": job_name,
                "source_asset": obj_source,
                "target_asset": target_asset,
                "source_schema": source_schema_origin,
                "load_strategy": obj_load,
                "key_columns": obj_keys,
                "watermark_column": obj_wm,
                "job_type": job_type,
                "_is_upgrade": False,
            }
        )

    return specs, warnings, errors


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
    - 3-tier source asset -> single job (silent)
    - 2-tier schema -> all jobs from that schema (requires delete_all=True)
    - target_assets_to_remove -> precise target match (always unambiguous)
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
            schema_matches = [
                j
                for j in db_jobs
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
            source_matches = [j for j in db_jobs if (j.get("source_asset") or "").strip().lower() == asset_lower]
            if not source_matches:
                target_matches = [j for j in db_jobs if (j.get("target_asset") or "").strip().lower() == asset_lower]
                if target_matches:
                    source_matches = target_matches
                else:
                    logger.warning(f"No job found for asset '{asset}' in share '{share_name}'")
                    continue

            if len(source_matches) > 1:
                target_details = [
                    f"  - job '{r.get('job_name', '?')}' -> target '{r.get('target_asset', '?')}'"
                    for r in source_matches
                ]
                raise ValueError(
                    f"Cannot remove source asset '{asset}' from share '{share_name}': "
                    f"{len(source_matches)} jobs use this source with different targets.\n\n"
                    + "\n".join(target_details)
                    + "\n\n"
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
    share_ids_being_deleted: Optional[Set[UUID]] = None,
) -> None:
    """Delete a single job with cross-share protection.

    Args:
        workspace_url: Databricks workspace URL.
        db_record: Job row from the domain DB.
        share_name: Share the job is being removed from (revoke uses this share).
        deleted: Output list; successful paths append ``job_name``.
        job_repo: Job repository.
        share_ids_being_deleted: When set (e.g. DELETE strategy batch), job rows whose
            ``share_id`` is in this set are ignored for cross-share protection so that
            multiple shares removed in one pack still allow full Databricks cleanup once
            no outside share needs the job.
    """
    job_name = db_record.get("job_name", "")
    job_id = db_record.get("job_id")
    databricks_job_id = db_record.get("databricks_job_id", "")
    target_asset = db_record.get("target_asset", "")

    if not databricks_job_id:
        logger.warning(f"Job '{job_name}' has no databricks_job_id — skipping Databricks deletion")
        # Still revoke target from share if it exists
        if target_asset:
            try:
                from dbrx_api.dltshr.share import revoke_data_object_from_share
                from dbrx_api.workflow.orchestrator.share_flow import _assets_to_objects_dict

                revoke_obj = _assets_to_objects_dict([target_asset])
                revoke_data_object_from_share(
                    dltshr_workspace_url=workspace_url,
                    share_name=share_name,
                    objects_to_revoke=revoke_obj,
                )
                logger.info(f"Revoked target '{target_asset}' from share '{share_name}' (no dbrx ID)")
            except Exception as revoke_err:
                logger.warning(f"Failed to revoke '{target_asset}' from share '{share_name}': {revoke_err}")
        if job_id:
            await job_repo.soft_delete(job_id, "orchestrator", f"Removed from share '{share_name}' (no dbrx ID)")
        return

    all_records = await job_repo.list_by_databricks_job_id(databricks_job_id, include_deleted=False)
    other_active = [r for r in all_records if r.get("job_id") != job_id]
    if share_ids_being_deleted:
        other_active = [r for r in other_active if r.get("share_id") not in share_ids_being_deleted]

    # Revoke target asset from share (both cross-share and full cleanup)
    if target_asset:
        try:
            from dbrx_api.dltshr.share import revoke_data_object_from_share
            from dbrx_api.workflow.orchestrator.share_flow import _assets_to_objects_dict

            revoke_obj = _assets_to_objects_dict([target_asset])
            revoke_result = revoke_data_object_from_share(
                dltshr_workspace_url=workspace_url,
                share_name=share_name,
                objects_to_revoke=revoke_obj,
            )
            if isinstance(revoke_result, str) and "not found" not in revoke_result.lower():
                logger.warning(f"Failed to revoke '{target_asset}' from share '{share_name}': {revoke_result}")
            else:
                logger.info(f"Revoked target '{target_asset}' from share '{share_name}'")
        except Exception as revoke_err:
            logger.warning(f"Failed to revoke '{target_asset}' from share '{share_name}': {revoke_err}")

    if other_active:
        other_shares = {r.get("share_name", "?") for r in other_active if r.get("share_name")}
        logger.info(
            f"Job '{job_name}' preserved — still used by share(s): {other_shares}. "
            f"Soft-deleting DB record for share '{share_name}' only."
        )
        if job_id:
            await job_repo.soft_delete(
                job_id,
                "orchestrator",
                f"Soft-deleted: revoked from share '{share_name}' only. "
                f"Job preserved for share(s): {', '.join(other_shares)}. Target table intact.",
            )
    else:
        logger.info(f"Job '{job_name}': No cross-share protection. Full cleanup.")

        # Drop target table from Databricks
        if target_asset:
            try:
                from databricks.sdk import WorkspaceClient
                from dbrx_api.dbrx_auth.token_gen import get_auth_token

                session_token = get_auth_token(datetime.now(timezone.utc))[0]
                w_client = WorkspaceClient(host=workspace_url, token=session_token)
                w_client.tables.delete(full_name=target_asset)
                logger.info(f"Deleted target table '{target_asset}' from Databricks")
            except Exception as e:
                logger.warning(f"Failed to delete target table '{target_asset}': {e}")

        # Delete Databricks job
        _delete_databricks_job(workspace_url, databricks_job_id)

        if job_id:
            await job_repo.soft_delete(
                job_id,
                "orchestrator",
                f"Removed: target '{target_asset}' revoked from share, dropped from Databricks, "
                f"job deleted from Databricks. (share: '{share_name}')",
            )

    deleted.append(job_name)
