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
- Removed-share guard: a soft-deleted job row cannot be revived unless the source is listed
  in ``share_assets`` or ``share_assets_to_add``; updates must go through a share with an
  active row (mutable fields still sync to sibling rows via persist)
- Job removal on UPDATE: prefer ``share_id``-scoped listing so asset removals only match rows
  for that domain share; sibling rows and the Databricks job stay protected (re-check before
  full cleanup if the first peer query missed siblings)
- COMPLETED_WITH_WARNINGS: initial run failures don't trigger rollback
- Compliance: target assets never dropped during upgrades, full DB audit trail
"""

import asyncio
import json
import re
from datetime import datetime
from datetime import timezone
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Set
from typing import Tuple
from uuid import UUID
from uuid import uuid4

from dbrx_api.jobs.email_notification_types import normalize_email_notification_types
from dbrx_api.monitoring.structured_log import get_module_logger
from dbrx_api.workflow.orchestrator.uc_target_guard import UcTargetDeleteRunContext
from dbrx_api.workflow.orchestrator.uc_target_guard import delete_uc_target_table_if_allowed

logger = get_module_logger(__name__)

# Default batch size for parallel job initial runs
JOB_BATCH_SIZE = 5

# User-visible: job YAML schedule.action remove/pause only pauses the Databricks trigger.
JOB_SCHEDULE_PAUSE_YAML_NOTICE = (
    "Share pack job schedule: YAML schedule.action remove or pause only pauses the Databricks job schedule; "
    "the cron trigger is not deleted. Cron expression and timezone in the database were retained."
)


def _job_schedule_yaml_pause_or_remove(schedule_config: Any) -> bool:
    """True when YAML requests schedule pause or remove (both map to Databricks pause)."""
    if not schedule_config or not isinstance(schedule_config, dict):
        return False
    action = str(schedule_config.get("action") or "").strip().lower()
    return action in ("remove", "pause")


def _coerce_job_serverless(value: Any) -> bool:
    """Normalize serverless flag from YAML/JSON/Excel (bool, str, int) to bool."""
    if isinstance(value, bool):
        return value
    if value is None:
        return True
    s = str(value).strip().lower()
    if s in ("true", "1", "yes", "y"):
        return True
    if s in ("false", "0", "no", "n"):
        return False
    return bool(value)


def _job_row_is_deleted(row: Dict[str, Any]) -> bool:
    """Check whether a normalized jobs table row is soft-deleted."""
    val = row.get("is_deleted")
    if isinstance(val, bool):
        return val
    if val is None:
        return False
    s = str(val).strip().lower()
    return s in ("true", "1", "t", "yes")


def _share_yaml_resubscribes_source_asset(share_cfg: Dict[str, Any], source_asset: str) -> bool:
    """Check if share YAML lists the source (``share_assets`` or ``share_assets_to_add``, case-insensitive).

    A 2-tier ``catalog.schema`` entry matches any 3-tier table under that schema (schema-expanded jobs).
    """
    src = (source_asset or "").strip()
    if not src:
        return False
    src_lower = src.lower()
    src_parts = src_lower.split(".")
    for key in ("share_assets", "share_assets_to_add"):
        for item in share_cfg.get(key) or []:
            if not isinstance(item, str):
                continue
            raw = item.strip()
            if not raw:
                continue
            item_lower = raw.lower()
            if item_lower == src_lower:
                return True
            if len(item_lower.split(".")) == 2 and len(src_parts) >= 3 and src_lower.startswith(f"{item_lower}."):
                return True
    return False


async def _collect_deleted_job_names_for_share(job_repo: Any, share_name: str) -> Set[str]:
    """Collect current soft-deleted ``job_name`` values for the share."""
    if not job_repo or not (share_name or "").strip():
        return set()
    rows = await job_repo.list_by_share_name(share_name, include_deleted=True)
    out: Set[str] = set()
    for row in rows:
        if not _job_row_is_deleted(row):
            continue
        jn = (row.get("job_name") or "").strip()
        if jn:
            out.add(jn)
    return out


def _error_if_deleted_job_blocked(
    share_name: str,
    share_cfg: Dict[str, Any],
    spec: Dict[str, Any],
    deleted_job_names_for_share: Set[str],
) -> Optional[str]:
    """Return an error message when a removed job would be revived without YAML resubscription."""
    if spec.get("_is_update") or spec.get("_is_upgrade"):
        return None
    job_name = (spec.get("job_name") or "").strip()
    if not job_name or job_name not in deleted_job_names_for_share:
        return None
    source_asset = (spec.get("source_asset") or "").strip()
    if _share_yaml_resubscribes_source_asset(share_cfg, source_asset):
        return None
    return (
        f"Share '{share_name}', job '{job_name}': this job was removed for this share. "
        f"Add source '{source_asset}' to 'share_assets' or 'share_assets_to_add' to reactivate, "
        f"or submit job changes from a share that still has an active job row "
        f"(one Databricks job may have one domain row per share; updates sync across active rows)."
    )


def _infer_serverless_from_job_settings_dict(job_dict: Dict[str, Any]) -> Optional[bool]:
    """Infer whether current Databricks job settings use serverless compute.

    Compares **actual** job JSON (e.g. ``settings.as_dict()``), not our DB row.
    DB can show ``serverless: true`` while the remote job still uses ``job_clusters``;
    without this, in-place updates would skip the compute migration.

    Returns:
        True if tasks use serverless (``environment_key``) and no job cluster.
        False if any task or job uses classic clusters.
        None if there are no tasks or the shape cannot be inferred.
    """
    tasks = job_dict.get("tasks") or []
    if not tasks:
        return None
    clusters = job_dict.get("job_clusters")
    if isinstance(clusters, list) and len(clusters) > 0:
        return False
    for t in tasks:
        if not isinstance(t, dict):
            continue
        if t.get("job_cluster_key") or t.get("new_cluster"):
            return False
    for t in tasks:
        if isinstance(t, dict) and t.get("environment_key"):
            return True
    return None


def _notification_dict_from_api_result(payload: Dict[str, Any]) -> Dict[str, List[str]]:
    """Keep only Databricks email notification lists (drop job_id, job_name, message)."""
    out: Dict[str, List[str]] = {}
    for k in ("on_start", "on_success", "on_failure"):
        if k not in payload:
            continue
        v = payload.get(k)
        if v is None:
            continue
        out[k] = list(v)
    return out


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
    - 3-tier direct: {ext_catalog}.{ext_schema}.{prefix}{object}
    - Schema-expanded: {ext_catalog}.{ext_schema}.{prefix}{object}
    """
    ext_catalog = ext_catalog.strip()
    ext_schema = ext_schema.strip()
    prefix_assetname = prefix_assetname.strip() if prefix_assetname else ""

    if target_asset_override:
        return f"{ext_catalog}.{ext_schema}.{target_asset_override.strip()}"

    parts = source_asset.split(".")
    # Always use object name only (last part) — no source schema in target
    table_name = parts[-1].strip()

    if prefix_assetname:
        table_name = f"{prefix_assetname}{table_name}"

    return f"{ext_catalog}.{ext_schema}.{table_name}"


def _yaml_job_resolved_catalog_schema(
    job: Dict[str, Any],
    ext_catalog_global: str,
    ext_schema_global: str,
) -> Tuple[Optional[str], Optional[str]]:
    """Return per-job or share-level external catalog/schema, or (None, None) if unusable."""
    ext_catalog = (job.get("ext_catalog_name") or ext_catalog_global or "").strip()
    ext_schema = (job.get("ext_schema_name") or ext_schema_global or "").strip()
    if not ext_catalog or not ext_schema:
        return None, None
    return ext_catalog, ext_schema


def _targets_from_object_overrides_for_schema_job(
    asset_stripped: str,
    asset_lower: str,
    overrides: Any,
    ext_catalog: str,
    ext_schema: str,
    prefix: str,
    target_override: Optional[str],
) -> Set[str]:
    """Lowercase target FQNs from ``object_overrides`` entries matching ``asset_lower``."""
    out: Set[str] = set()
    for ov in overrides:
        if not isinstance(ov, dict):
            continue
        if (ov.get("name") or "").strip().lower() != asset_lower:
            continue
        tgt = _derive_target_asset(
            asset_stripped,
            ext_catalog,
            ext_schema,
            prefix,
            target_override,
            is_schema_expanded=True,
        )
        out.add(tgt.lower())
    return out


def _yaml_schema_job_targets_for_table(
    asset_stripped: str,
    asset_lower: str,
    job: Dict[str, Any],
    ext_catalog: str,
    ext_schema: str,
    prefix: str,
) -> Set[str]:
    """Targets (lowercase FQN) from a 2-tier YAML schema job for one 3-tier table under that schema."""
    out: Set[str] = set()
    src = (job.get("source_asset") or "").strip()
    if not src or len(src.split(".")) != 2:
        return out
    src_lower = src.lower()
    if not asset_lower.startswith(f"{src_lower}."):
        return out
    target_override = (job.get("target_asset") or "").strip() or None
    overrides: Any = job.get("object_overrides") or []
    if overrides:
        return _targets_from_object_overrides_for_schema_job(
            asset_stripped,
            asset_lower,
            overrides,
            ext_catalog,
            ext_schema,
            prefix,
            target_override,
        )
    tgt = _derive_target_asset(
        asset_stripped,
        ext_catalog,
        ext_schema,
        prefix,
        target_override,
        is_schema_expanded=True,
    )
    out.add(tgt.lower())
    return out


def _yaml_direct_job_target_for_table(
    asset_stripped: str,
    asset_lower: str,
    job: Dict[str, Any],
    ext_catalog: str,
    ext_schema: str,
    prefix: str,
) -> Set[str]:
    """Single target (lowercase FQN) from a 3-tier YAML job when source matches ``asset_lower``."""
    out: Set[str] = set()
    src = (job.get("source_asset") or "").strip()
    if not src or len(src.split(".")) == 2:
        return out
    if src.lower() != asset_lower:
        return out
    target_override = (job.get("target_asset") or "").strip() or None
    tgt = _derive_target_asset(
        asset_stripped,
        ext_catalog,
        ext_schema,
        prefix,
        target_override,
        is_schema_expanded=False,
    )
    out.add(tgt.lower())
    return out


def _expected_targets_from_one_yaml_job_for_source(
    job: Dict[str, Any],
    asset_stripped: str,
    asset_lower: str,
    ext_catalog_global: str,
    ext_schema_global: str,
    prefix: str,
) -> Set[str]:
    """Contribution of one YAML job row toward targets for ``source_asset``."""
    if not isinstance(job, dict) or not (job.get("source_asset") or "").strip():
        return set()
    ext_cat, ext_sch = _yaml_job_resolved_catalog_schema(job, ext_catalog_global, ext_schema_global)
    if not ext_cat or not ext_sch:
        return set()
    job_src = (job.get("source_asset") or "").strip()
    if len(job_src.split(".")) == 2:
        return _yaml_schema_job_targets_for_table(asset_stripped, asset_lower, job, ext_cat, ext_sch, prefix)
    return _yaml_direct_job_target_for_table(asset_stripped, asset_lower, job, ext_cat, ext_sch, prefix)


def _expected_targets_from_yaml_jobs_for_source(
    source_asset: str,
    yaml_jobs: List[Dict[str, Any]],
    ext_catalog_global: str,
    ext_schema_global: str,
    prefix_assetname: str,
) -> Set[str]:
    """Lowercase target FQNs from YAML jobs applicable to ``source_asset`` (removal disambiguation)."""
    asset_stripped = source_asset.strip()
    asset_lower = asset_stripped.lower()
    if not asset_lower or not yaml_jobs:
        return set()

    prefix = (prefix_assetname or "").strip()
    targets: Set[str] = set()
    for job in yaml_jobs:
        targets |= _expected_targets_from_one_yaml_job_for_source(
            job,
            asset_stripped,
            asset_lower,
            ext_catalog_global,
            ext_schema_global,
            prefix,
        )
    return targets


def _job_name_version_root(name: str) -> tuple[str, int]:
    """Split ``job_v2`` → (``job``, 2); plain ``job`` → (``job``, 1)."""
    m = re.match(r"^(.*)_v(\d+)$", name)
    if m:
        return m.group(1), int(m.group(2))
    return name, 1


async def _derive_upgrade_job_name(base_name: str, job_repo) -> str:
    """Derive next versioned job name: ``job`` → ``job_v2``, ``job_v2`` → ``job_v3`` (never ``job_v2_v2``)."""
    root, parsed_n = _job_name_version_root(base_name)
    all_records = await job_repo.list_by_job_name_pattern(f"{root}%", include_deleted=True)
    max_n = parsed_n
    root_re = re.escape(root)
    for rec in all_records:
        name = rec.get("job_name", "")
        if name == root:
            max_n = max(max_n, 1)
            continue
        m = re.match(rf"^{root_re}_v(\d+)$", name)
        if m:
            try:
                max_n = max(max_n, int(m.group(1)))
            except ValueError:
                pass
    return f"{root}_v{max_n + 1}"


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


def _notification_struct_to_create_payload(nl: Any) -> Optional[Dict[str, Any]]:
    """Map DB ``notification_list`` shape to dbrx_jobs create payload (per-channel lists).

    Args:
        nl: Dict with optional on_start / on_success / on_failure list[str], or JSON string.

    Returns:
        Dict with non-empty channel keys only, or None if no recipients.
    """
    if nl is None:
        return None
    if isinstance(nl, str):
        try:
            nl = json.loads(nl)
        except (json.JSONDecodeError, TypeError, ValueError):
            return None
    if not isinstance(nl, dict):
        return None
    out: Dict[str, Any] = {}
    for key in ("on_start", "on_success", "on_failure"):
        raw = nl.get(key)
        if raw is None:
            continue
        if isinstance(raw, list):
            cleaned = [str(x) for x in raw if x]
            if cleaned:
                out[key] = cleaned
        elif str(raw).strip():
            out[key] = [str(raw).strip()]
    return out or None


def _build_schedule_dict(schedule_config: Any) -> Optional[Dict[str, Any]]:
    """Build schedule dict from YAML config. Accepts dict or Pydantic model."""
    if schedule_config is None:
        return None
    if isinstance(schedule_config, dict):
        if "action" in schedule_config:
            return None  # action: remove / pause handled separately
        cron = schedule_config.get("cron", "")
        tz = schedule_config.get("timezone", "UTC")
        if not cron:
            return None
        return {
            "cron_expression": cron,
            "time_zone": tz,
            "paused": False,
        }
    # Handle Pydantic model or object with attributes
    if hasattr(schedule_config, "cron"):
        cron = getattr(schedule_config, "cron", "")
        tz = getattr(schedule_config, "timezone", "UTC")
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
            await asyncio.sleep(60)
            elapsed += 60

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


def _clean_sync_state(workspace_url: str, entry: Dict[str, Any]) -> None:
    """Clean _sync_state entry for a job before (re)run.

    Works for all load strategies — removes stale tracking state
    that could prevent target table creation.
    Requires a running (or auto-startable) SQL warehouse in the workspace.
    """
    from dbrx_api.dbrx_auth.token_gen import get_auth_token

    job_name = entry.get("job_name", "")
    if not job_name:
        return
    try:
        from databricks.sdk import WorkspaceClient

        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)

        # Find a SQL warehouse (prefer running, fall back to smallest stopped)
        warehouses = list(w_client.warehouses.list())
        if not warehouses:
            logger.debug(f"Job '{job_name}': no SQL warehouse available for _sync_state cleanup")
            return

        running = [w for w in warehouses if w.state and w.state.value == "RUNNING"]
        if running:
            wh_id = running[0].id
        else:
            size_order = {
                "2X-Small": 1,
                "X-Small": 2,
                "Small": 3,
                "Medium": 4,
                "Large": 5,
                "X-Large": 6,
                "2X-Large": 7,
                "3X-Large": 8,
                "4X-Large": 9,
            }
            sorted_wh = sorted(warehouses, key=lambda w: size_order.get(w.cluster_size, 99) if w.cluster_size else 99)
            wh_id = sorted_wh[0].id

        w_client.statement_execution.execute_statement(
            warehouse_id=wh_id,
            statement=f"DELETE FROM dltshr.operations._sync_state WHERE job_name = '{job_name}'",
            catalog="dltshr",
            schema="operations",
        )
        logger.info(f"Job '{job_name}': cleaned dltshr.operations._sync_state")
    except Exception as e:
        # _sync_state may not exist yet (first run) or table not found — that's fine
        logger.debug(f"Job '{job_name}': _sync_state cleanup skipped: {e}")


def _build_notification_struct(
    notification_list: List[str],
    notification_type: List[str],
) -> Dict[str, List[str]]:
    """Build structured notification dict: {on_start: [...], on_success: [...], on_failure: [...]}."""
    result: Dict[str, List[str]] = {}
    types = normalize_email_notification_types(notification_type)
    nlist = list(notification_list)
    if "on_start" in types:
        result["on_start"] = nlist
    if "on_success" in types:
        result["on_success"] = nlist
    if "on_failure" in types:
        result["on_failure"] = nlist
    return result


_NOTIF_CHANNELS: Tuple[str, ...] = ("on_start", "on_success", "on_failure")


def _coerce_notif_channel_list(raw: Any) -> List[str]:
    """Normalize one notification channel value to a list of email strings."""
    if isinstance(raw, list):
        return [str(x) for x in raw if str(x).strip()]
    if raw is not None and str(raw).strip():
        return [str(raw).strip()]
    return []


def _normalize_notification_struct_lists(nl: Any) -> Dict[str, List[str]]:
    """Parse DB/API notification shape into mutable per-channel lists."""
    out: Dict[str, List[str]] = {"on_start": [], "on_success": [], "on_failure": []}
    if nl is None:
        return out
    if isinstance(nl, str):
        try:
            nl = json.loads(nl)
        except (json.JSONDecodeError, TypeError, ValueError):
            return out
    if not isinstance(nl, dict):
        return out
    for key in _NOTIF_CHANNELS:
        out[key] = _coerce_notif_channel_list(nl.get(key))
    return out


def _dedupe_extend_channel(ch: List[str], emails: List[str]) -> None:
    """Append emails to ch preserving order, skipping duplicates."""
    seen = set(ch)
    for e in emails:
        es = str(e).strip()
        if es and es not in seen:
            ch.append(es)
            seen.add(es)


def _extend_notif_channels_for_types(
    base: Dict[str, List[str]],
    types: List[str],
    emails: List[str],
) -> None:
    """Append emails to every channel listed in ``types``."""
    if not emails:
        return
    for ch in _NOTIF_CHANNELS:
        if ch in types:
            _dedupe_extend_channel(base[ch], emails)


def _remove_from_notif_channel(ch: List[str], to_drop: List[str]) -> None:
    drop_l = {str(x).strip().lower() for x in to_drop if str(x).strip()}
    if not drop_l:
        return
    ch[:] = [x for x in ch if x.lower() not in drop_l]


def _remove_notif_channels_for_types(
    base: Dict[str, List[str]],
    types: List[str],
    emails: List[str],
) -> None:
    if not emails:
        return
    for ch in _NOTIF_CHANNELS:
        if ch in types:
            _remove_from_notif_channel(base[ch], emails)


def _merge_notif_add_one_dict_entry(base: Dict[str, List[str]], event_key: str, emails: Any) -> None:
    if not emails:
        return
    try:
        add_types = normalize_email_notification_types([str(event_key)])
    except ValueError:
        return
    elist = [str(x).strip() for x in emails if str(x).strip()]
    _extend_notif_channels_for_types(base, add_types, elist)


def _merge_notif_remove_one_dict_entry(base: Dict[str, List[str]], event_key: str, emails: Any) -> None:
    if not emails:
        return
    try:
        rm_types = normalize_email_notification_types([str(event_key)])
    except ValueError:
        return
    elist = [str(x).strip() for x in emails if str(x).strip()]
    for ch in _NOTIF_CHANNELS:
        if ch in rm_types:
            _remove_from_notif_channel(base[ch], elist)


def _merge_notifications_apply_add(
    base: Dict[str, List[str]],
    types: List[str],
    notification_to_add: Any,
) -> None:
    if not notification_to_add:
        return
    if isinstance(notification_to_add, dict):
        for event_key, emails in notification_to_add.items():
            _merge_notif_add_one_dict_entry(base, str(event_key), emails)
        return
    if isinstance(notification_to_add, list):
        elist = [str(x).strip() for x in notification_to_add if str(x).strip()]
        _extend_notif_channels_for_types(base, types, elist)


def _merge_notifications_apply_remove(
    base: Dict[str, List[str]],
    types: List[str],
    notification_to_remove: Any,
) -> None:
    if not notification_to_remove:
        return
    if isinstance(notification_to_remove, dict):
        for event_key, emails in notification_to_remove.items():
            _merge_notif_remove_one_dict_entry(base, str(event_key), emails)
        return
    if isinstance(notification_to_remove, list):
        elist = [str(x).strip() for x in notification_to_remove if str(x).strip()]
        _remove_notif_channels_for_types(base, types, elist)


def _merge_notifications_for_versioned_job(
    existing_db_notif: Any,
    notification: List[str],
    notification_type: List[str],
    notification_to_add: Any,
    notification_to_remove: Any,
) -> Dict[str, List[str]]:
    """Merge YAML notification fields for a new versioned job (same run as load-strategy upgrade).

    Semantics align with in-place updates: append flat ``notification`` and ``notification_to_add``,
    then apply ``notification_to_remove``. Persist all three channel keys (possibly empty lists).
    """
    base = _normalize_notification_struct_lists(existing_db_notif)
    types = normalize_email_notification_types(notification_type)

    if notification:
        nlist = [str(x).strip() for x in notification if str(x).strip()]
        _extend_notif_channels_for_types(base, types, nlist)

    _merge_notifications_apply_add(base, types, notification_to_add)
    _merge_notifications_apply_remove(base, types, notification_to_remove)

    return {
        "on_start": list(base["on_start"]),
        "on_success": list(base["on_success"]),
        "on_failure": list(base["on_failure"]),
    }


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
    skipped_sources_by_share: Optional[Dict[str, Set[str]]] = None,
    share_name_to_id: Optional[Dict[str, Any]] = None,
) -> Tuple[List[str], List[str]]:
    """Create all Databricks jobs (no initial run). Called by provisioning.py.

    Phase 1 only: prepare specs, create Databricks jobs, build db_entries.
    DB persistence happens immediately after this returns (like pipelines).
    Initial runs are triggered separately via run_and_poll_jobs().

    Args:
        skipped_sources_by_share: Per share name, source FQNs listed in ``share_assets_to_remove``
            for this run. Jobs whose ``source_asset`` matches are skipped so a removed line is not
            recreated because the ``jobs:`` block still exists in YAML (UPDATE strategy).
        share_name_to_id: Maps share name to domain ``share_id`` so job prep does not pick another
            share's row when ``list_by_source_asset`` returns multiple shares (cross-share reuse).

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

        _removed_sources: Set[str] = set()
        _removed_sources_lower: Set[str] = set()
        if skipped_sources_by_share and share_name:
            _removed_sources = {s.strip() for s in skipped_sources_by_share.get(share_name, set()) if s.strip()}
            _removed_sources_lower = {s.lower() for s in _removed_sources}

        def _job_source_removed_in_yaml(src: str) -> bool:
            st = (src or "").strip()
            if not st or not _removed_sources_lower:
                return False
            return st in _removed_sources or st.lower() in _removed_sources_lower

        delta_share = share_cfg.get("delta_share") or {}
        ext_catalog_global = (delta_share.get("ext_catalog_name") or "").strip()
        ext_schema_global = (delta_share.get("ext_schema_name") or "").strip()
        prefix_assetname = (delta_share.get("prefix_assetname") or "").strip()

        deleted_job_names_for_share = await _collect_deleted_job_names_for_share(job_repo, share_name)

        _share_scope_id: Optional[UUID] = None
        if share_name_to_id and share_name:
            _raw_sid = share_name_to_id.get(share_name)
            if _raw_sid is not None:
                _share_scope_id = _raw_sid if isinstance(_raw_sid, UUID) else UUID(str(_raw_sid))

        # Collect pipeline source_assets for this share so schema jobs
        # can auto-skip objects already covered by a pipeline.
        _pipeline_sources_lower: Set[str] = set()
        for _pc in share_cfg.get("pipelines") or []:
            _psa = (_pc.get("source_asset") or "").strip().lower()
            if _psa:
                _pipeline_sources_lower.add(_psa)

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
                share_id=_share_scope_id,
                pipeline_source_assets=_pipeline_sources_lower,
            )
            warnings.extend(spec_warnings)
            errors.extend(spec_errors)

            for spec in specs:
                _spec_src = (spec.get("source_asset") or spec.get("_db_entry", {}).get("source_asset") or "").strip()
                if _spec_src and _job_source_removed_in_yaml(_spec_src):
                    logger.info(
                        f"Share '{share_name}': skipping job '{spec.get('job_name', spec.get('_db_entry', {}).get('job_name', '?'))}' "
                        f"— source_asset '{_spec_src}' is listed in share_assets_to_remove (not reprovisioning)"
                    )
                    continue
                if spec.get("_skip"):
                    if spec.get("_db_entry"):
                        db_entries.append(spec["_db_entry"])
                    if created_resources is not None and spec.get("_resource_label"):
                        created_resources.setdefault("jobs", []).append(spec["_resource_label"])
                else:
                    if deleted_job_names_for_share:
                        _blocked = _error_if_deleted_job_blocked(
                            share_name,
                            share_cfg,
                            spec,
                            deleted_job_names_for_share,
                        )
                        if _blocked:
                            errors.append(_blocked)
                            continue
                    pending_specs.append(spec)

    # ── Dedup specs by (share, target) — 3-tier wins over schema-expanded ──
    # Key includes share_name: two shares may legitimately target the same table (cross-share).
    # Only dedup new-creation specs; _is_update/_is_upgrade specs are never dropped.
    _seen_targets: Dict[Tuple[str, str], int] = {}  # (share_lower, target_lower) -> index
    _to_remove: Set[int] = set()
    for idx, spec in enumerate(pending_specs):
        tgt = (spec.get("target_asset") or "").strip().lower()
        shr = (spec.get("share_name") or "").strip().lower()
        if not tgt:
            continue
        _key = (shr, tgt)
        if _key in _seen_targets:
            prev_idx = _seen_targets[_key]
            prev_spec = pending_specs[prev_idx]

            # Skip dedup if either spec is an update/upgrade (preserve existing job mutations)
            if (
                spec.get("_is_update")
                or spec.get("_is_upgrade")
                or prev_spec.get("_is_update")
                or prev_spec.get("_is_upgrade")
            ):
                continue

            prev_from_schema = bool(prev_spec.get("source_schema"))
            curr_from_schema = bool(spec.get("source_schema"))
            if prev_from_schema and not curr_from_schema:
                _to_remove.add(prev_idx)
                _seen_targets[_key] = idx
                logger.info(
                    f"Dedup: target '{tgt}' in share '{shr}' — keeping 3-tier job "
                    f"'{spec.get('job_name')}', dropping schema-expanded '{prev_spec.get('job_name')}'"
                )
            elif not prev_from_schema and curr_from_schema:
                _to_remove.add(idx)
                logger.info(
                    f"Dedup: target '{tgt}' in share '{shr}' — keeping 3-tier job "
                    f"'{prev_spec.get('job_name')}', dropping schema-expanded '{spec.get('job_name')}'"
                )
            else:
                errors.append(
                    f"Target collision within YAML: jobs '{prev_spec.get('job_name')}' and "
                    f"'{spec.get('job_name')}' both target '{tgt}' in share '{shr}'. "
                    f"Use 'target_asset' on one to disambiguate."
                )
        else:
            _seen_targets[_key] = idx

    if _to_remove:
        pending_specs = [s for idx, s in enumerate(pending_specs) if idx not in _to_remove]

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
        is_upgrade = spec.get("_is_upgrade", False)
        serverless = _coerce_job_serverless(spec.get("serverless", True))
        cluster_config = spec.get("cluster_config")
        _raw_tags = spec.get("tags")
        tags = _raw_tags if isinstance(_raw_tags, dict) else {}
        notification = spec.get("notification", [])
        notification_type = normalize_email_notification_types(spec.get("notification_type") or ["failure", "success"])
        schedule_config = spec.get("schedule_config")

        configuration = _build_job_configuration(
            source_asset, target_asset, load_strategy, key_columns, watermark_column
        )
        # Upgrade: carry merged notification_list to Databricks (YAML may omit flat ``notification``).
        notifications_dict: Optional[Dict[str, Any]] = None
        if is_upgrade and spec.get("notification_list") is not None:
            notifications_dict = _notification_struct_to_create_payload(spec.get("notification_list"))
        if notifications_dict is None:
            notifications_dict = _build_notifications_dict(notification, notification_type)
        if spec.get("_is_upgrade"):
            schedule_dict = _build_schedule_dict(spec.get("_create_schedule_source"))
        else:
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
            "schedule_type": "CRON" if schedule_dict else "NO_SCHEDULE",
            "cron_expression": schedule_dict.get("cron_expression", "") if schedule_dict else "",
            "cron_timezone": schedule_dict.get("time_zone", "UTC") if schedule_dict else "UTC",
            "serverless": serverless,
            "cluster_config": cluster_config,
            "tags": tags,
            "notification_list": (
                spec.get("notification_list", _build_notification_struct(notification, notification_type))
                if is_upgrade
                else _build_notification_struct(notification, notification_type)
            ),
            "initial_run_status": "PENDING",
            "initial_run_at": None,
            "initial_run_error": None,
        }

        if spec.get("_post_create_pause_job_schedule"):
            from dbrx_api.jobs.dbrx_schedule import pause_schedule

            _pr = pause_schedule(
                dltshr_workspace_url=workspace_url,
                job_id=str(databricks_job_id),
                paused=True,
            )
            if isinstance(_pr, str):
                warnings.append(
                    f"Job '{job_name}': schedule.action remove/pause — could not pause Databricks schedule: {_pr}"
                )
            else:
                entry["schedule_type"] = "PAUSED"
                warnings.append(JOB_SCHEDULE_PAUSE_YAML_NOTICE)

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
    notification_type = normalize_email_notification_types(spec.get("notification_type") or ["failure", "success"])
    notification_to_add = spec.get("notification_to_add")
    notification_to_remove = spec.get("notification_to_remove")
    serverless = _coerce_job_serverless(spec.get("serverless", True))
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

        import copy
        import json as _json_mod

        # Deep copy: as_dict() may share nested refs with SDK objects; we mutate tasks/clusters in place.
        _job_dict = copy.deepcopy(current_job.settings.as_dict())
        _needs_reset = False

        # ── Compute switch (serverless ↔ cluster) ────────────────────
        # Prefer **Databricks** state over DB: share_pack / jobs row can already say serverless
        # while the remote job still has job_clusters (e.g. after a failed reset or manual drift).
        _db_serverless = _coerce_job_serverless(existing_rec.get("serverless", True))
        _actual_dbx_serverless = _infer_serverless_from_job_settings_dict(_job_dict)
        _old_serverless = _actual_dbx_serverless if _actual_dbx_serverless is not None else _db_serverless
        if _actual_dbx_serverless is not None and _actual_dbx_serverless != _db_serverless:
            logger.debug(
                f"Job '{job_name}': compute mode drift — DB serverless={_db_serverless}, "
                f"Databricks inferred serverless={_actual_dbx_serverless}; using Databricks for in-place update"
            )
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

        # ── Schedule (cron edits via reset; pause/remove YAML after reset — see below) ──
        schedule_dict = _build_schedule_dict(schedule_config)
        _pause_remove_yaml = _job_schedule_yaml_pause_or_remove(schedule_config)
        _pause_remove_ok = False
        if not _pause_remove_yaml and schedule_dict:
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
        # SDK jobs.reset() requires JobSettings (it calls new_settings.as_dict()); plain dict raises.
        if _needs_reset:
            from databricks.sdk.service.jobs import JobSettings

            try:
                _new_settings = JobSettings.from_dict(_job_dict)
                w_client.jobs.reset(job_id=int(dbrx_job_id), new_settings=_new_settings)
            except Exception as reset_err:
                _msg = (
                    f"Job '{job_name}': jobs.reset failed (JobSettings.from_dict or API): {reset_err}. "
                    "If you see 'dict' object has no attribute as_dict', ensure new_settings is JobSettings, not dict."
                )
                logger.opt(exception=True).warning(_msg)
                warnings.append(_msg)
                return warnings
        else:
            logger.info(f"Job '{job_name}': no Databricks settings changes needed")

        # Pause/remove YAML: run after jobs.reset so compute/cron reset does not overwrite pause_status.
        if _pause_remove_yaml:
            from dbrx_api.jobs.dbrx_schedule import pause_schedule

            pr = pause_schedule(
                dltshr_workspace_url=workspace_url,
                job_id=str(dbrx_job_id),
                paused=True,
            )
            if isinstance(pr, str):
                warnings.append(
                    f"Job '{job_name}': schedule.action remove/pause — could not pause Databricks schedule: {pr}"
                )
            else:
                _pause_remove_ok = True
                changes_made.append("schedule: paused (YAML remove/pause; trigger not deleted)")
            if _pause_remove_ok:
                warnings.append(JOB_SCHEDULE_PAUSE_YAML_NOTICE)

        # ── Notifications (separate API — not part of jobs.reset) ────
        # Base `notification` is APPEND-ONLY (same as pipelines):
        # merge with existing, never replace. Use notification_to_add/remove for explicit ops.
        _notif_changed = False
        _last_api_notif: Optional[Dict[str, Any]] = None  # Last successful API return

        # Treat base `notification` as notification_to_add (append-only)
        # notification_to_add can be List[str] or Dict[str, List[str]]
        _effective_add: List[str] = []
        _add_type_override: Optional[List[str]] = None  # If dict format, use per-type adding

        if notification_to_add:
            if isinstance(notification_to_add, dict):
                # Dict format: {on_success: [...], on_failure: [...]} or short keys
                _add_types_set: set[str] = set()
                for _event_key, _emails in notification_to_add.items():
                    if _emails:
                        _effective_add.extend(_emails)
                        try:
                            for _canon in normalize_email_notification_types([str(_event_key)]):
                                _add_types_set.add(_canon)
                        except ValueError:
                            continue
                _effective_add = list(dict.fromkeys(_effective_add))
                if _add_types_set:
                    _add_type_override = normalize_email_notification_types(list(_add_types_set))
            elif isinstance(notification_to_add, list):
                _effective_add = list(notification_to_add)

        if notification:
            _effective_add = list(dict.fromkeys(_effective_add + notification))

        if _effective_add:
            try:
                from dbrx_api.jobs.dbrx_jobs import add_job_notifications

                add_result = add_job_notifications(
                    dltshr_workspace_url=workspace_url,
                    job_name=job_name,
                    email_notifications=_effective_add,
                    email_notification_type=_add_type_override or notification_type,
                )
                if isinstance(add_result, str):
                    logger.warning(f"Job '{job_name}': notification add issue: {add_result}")
                elif isinstance(add_result, dict):
                    _notif_changed = True
                    _last_api_notif = add_result
                    changes_made.append(f"notifications added: {_effective_add}")
            except Exception as notif_err:
                logger.warning(f"Job '{job_name}': failed to add notifications: {notif_err}")

        if notification_to_remove:
            try:
                from dbrx_api.jobs.dbrx_jobs import remove_job_notifications

                if isinstance(notification_to_remove, dict):
                    # Dict format: event-type keys (short or on_*)
                    for _event_key, _emails in notification_to_remove.items():
                        if not _emails:
                            continue
                        try:
                            _rm_types = normalize_email_notification_types([str(_event_key)])
                        except ValueError:
                            logger.warning(
                                f"Job '{job_name}': skip notification_to_remove — invalid event key {_event_key!r}"
                            )
                            continue
                        remove_result = remove_job_notifications(
                            dltshr_workspace_url=workspace_url,
                            job_name=job_name,
                            email_notifications=_emails,
                            email_notification_type=_rm_types,
                        )
                        if isinstance(remove_result, str):
                            logger.warning(f"Job '{job_name}': notification remove ({_event_key}): {remove_result}")
                        elif isinstance(remove_result, dict):
                            _notif_changed = True
                            _last_api_notif = remove_result
                elif isinstance(notification_to_remove, list):
                    # List format: flat email list, uses notification_type
                    remove_result = remove_job_notifications(
                        dltshr_workspace_url=workspace_url,
                        job_name=job_name,
                        email_notifications=notification_to_remove,
                        email_notification_type=notification_type,
                    )
                    if isinstance(remove_result, str):
                        logger.warning(f"Job '{job_name}': notification remove: {remove_result}")
                    elif isinstance(remove_result, dict):
                        _notif_changed = True
                        _last_api_notif = remove_result
                if _notif_changed:
                    changes_made.append("notifications updated")
            except Exception as notif_err:
                logger.warning(f"Job '{job_name}': failed to remove notifications: {notif_err}")

        if changes_made:
            logger.info(f"Job '{job_name}': updated in-place — {', '.join(changes_made)}")
        else:
            logger.info(f"Job '{job_name}': no Databricks changes needed")

        # Build effective notification state for DB:
        # Priority: API return → re-read from Databricks → existing DB record
        _effective_notif = existing_rec.get("notification_list") or {}
        if _notif_changed:
            _from_api: Dict[str, List[str]] = {}
            if isinstance(_last_api_notif, dict):
                _from_api = _notification_dict_from_api_result(_last_api_notif)
            if _from_api:
                _effective_notif = _from_api
            else:
                # Fallback: re-read from Databricks
                try:
                    _refreshed_job = w_client.jobs.get(job_id=int(dbrx_job_id))
                    if _refreshed_job and _refreshed_job.settings:
                        _en = _refreshed_job.settings.email_notifications
                        if _en:
                            _effective_notif = {}
                            if getattr(_en, "on_start", None):
                                _effective_notif["on_start"] = list(_en.on_start)
                            if getattr(_en, "on_success", None):
                                _effective_notif["on_success"] = list(_en.on_success)
                            if getattr(_en, "on_failure", None):
                                _effective_notif["on_failure"] = list(_en.on_failure)
                        else:
                            _effective_notif = {}
                except Exception as _refresh_err:
                    logger.warning(
                        f"Job '{job_name}': failed to re-read notifications from Databricks: {_refresh_err}. "
                        f"DB will use existing notification state."
                    )

        # Build DB entry for the update — include job_id from existing record
        # so persist_jobs_to_db doesn't need to resolve it
        if _pause_remove_yaml and _pause_remove_ok:
            _entry_schedule_type = "PAUSED"
            _entry_cron = existing_rec.get("cron_expression", "") or ""
            _entry_cron_tz = existing_rec.get("cron_timezone", "UTC") or "UTC"
        elif _pause_remove_yaml and not _pause_remove_ok:
            _entry_schedule_type = existing_rec.get("schedule_type") or "CRON"
            _entry_cron = existing_rec.get("cron_expression", "") or ""
            _entry_cron_tz = existing_rec.get("cron_timezone", "UTC") or "UTC"
        elif schedule_dict:
            _entry_schedule_type = "CRON"
            _entry_cron = schedule_dict.get("cron_expression", "")
            _entry_cron_tz = schedule_dict.get("time_zone", "UTC")
        else:
            _entry_schedule_type = existing_rec.get("schedule_type")
            _entry_cron = existing_rec.get("cron_expression", "") or ""
            _entry_cron_tz = existing_rec.get("cron_timezone", "UTC") or "UTC"

        entry = {
            "action": "updated",
            "job_id": existing_rec.get("job_id"),
            "share_name": spec["share_name"],
            "job_name": job_name,
            "databricks_job_id": dbrx_job_id,
            "source_asset": spec.get("source_asset", ""),
            "target_asset": spec.get("target_asset", ""),
            "source_schema": spec.get("source_schema"),
            "job_type": spec.get("job_type", existing_rec.get("job_type", "FULL_REFRESH")),
            "load_strategy": spec.get("load_strategy", existing_rec.get("load_strategy", "full_refresh")),
            "key_columns": spec.get("key_columns") or existing_rec.get("key_columns", ""),
            "watermark_column": spec.get("watermark_column") or existing_rec.get("watermark_column", ""),
            "schedule_type": _entry_schedule_type,
            "cron_expression": _entry_cron,
            "cron_timezone": _entry_cron_tz,
            "serverless": serverless,
            "cluster_config": (
                (
                    cluster_config
                    or {
                        "spark_version": "15.4.x-scala2.12",
                        "node_type_id": "Standard_D4s_v3",
                        "driver_node_type_id": "Standard_D4s_v3",
                        "autoscale": {"min_workers": 1, "max_workers": 5},
                    }
                )
                if not serverless
                else None
            ),
            "tags": effective_tags,
            "notification_list": _effective_notif,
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

        # ── Clean _sync_state before first run ──────────────────────
        for entry in batch:
            _clean_sync_state(workspace_url, entry)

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

            # Update DB record with run status (in-place: no SCD2 version for polling only)
            if job_repo:
                try:
                    existing = await job_repo.list_by_job_name(job_name)
                    if existing:
                        # Prefer row matching this entry's job_id (set during persist)
                        _entry_jid = entry.get("job_id")
                        rec = next(
                            (r for r in existing if _entry_jid and r.get("job_id") == _entry_jid),
                            existing[0],
                        )
                        await job_repo.update_initial_run_status_in_place(
                            rec["job_id"],
                            run_status,
                            run_at,
                            run_error,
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
        if action not in ("created", "upgrade_new", "updated", "reuse"):
            continue

        target_asset = entry.get("target_asset", "").strip()
        share_name = entry.get("share_name", "").strip()
        job_name = entry.get("job_name", "")
        run_status = entry.get("initial_run_status", "PENDING")
        dbrx_job_id = entry.get("databricks_job_id", "")

        if not target_asset or not share_name:
            continue

        # Reuse: target already exists from original job — skip run status check
        # but only attach if original job ran successfully
        if action == "reuse":
            _orig_run_status = entry.get("initial_run_status", "")
            if _orig_run_status == "FAILED":
                logger.warning(
                    f"Job '{job_name}': reuse skipped — original job's initial run FAILED. "
                    f"Fix and rerun the original job first."
                )
                continue
            if _orig_run_status == "PENDING" or not _orig_run_status:
                logger.warning(
                    f"Job '{job_name}': reuse skipped — original job's initial run "
                    f"{'still PENDING' if _orig_run_status == 'PENDING' else 'status unknown'}. "
                    f"Wait for the original job to complete, then resubmit."
                )
                continue
        elif run_status == "PENDING":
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
            if dbrx_job_id:
                logger.info(
                    f"Job '{job_name}': target '{target_asset}' not found — "
                    f"cleaning _sync_state and re-triggering (retry 1)"
                )
                _clean_sync_state(workspace_url, entry)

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

        # ── Second retry: clean _sync_state again and retrigger ─────
        if not _target_exists and dbrx_job_id:
            logger.info(
                f"Job '{job_name}': target still missing after retry 1 — "
                f"cleaning _sync_state and retrying once more (retry 2)"
            )
            _clean_sync_state(workspace_url, entry)
            retry2_result = await _poll_single_run(
                workspace_url,
                _trigger_job_run(workspace_url, int(dbrx_job_id)).get("run_id", 0),
            )
            if retry2_result.get("status") == "COMPLETED":
                try:
                    session_token = get_auth_token(datetime.now(timezone.utc))[0]
                    w_client = WorkspaceClient(host=workspace_url, token=session_token)
                    w_client.tables.get(full_name=target_asset)
                    _target_exists = True
                    logger.info(f"Job '{job_name}': target '{target_asset}' created on retry 2")
                except Exception:
                    pass

        if not _target_exists:
            load_strategy = entry.get("load_strategy", "")
            is_incremental = load_strategy in ("scd1", "scd2")
            logger.warning(
                f"Job '{job_name}': target '{target_asset}' still missing after 2 retries. "
                + (
                    f"Source likely has no data for {load_strategy.upper()} merge. "
                    f"Ensure source has data and resubmit YAML."
                    if is_incremental
                    else "Target not found after job run + 2 retries."
                )
            )
            failures.append(
                {
                    "job_name": job_name,
                    "share_name": share_name,
                    "message": (
                        f"Target '{target_asset}' not created after 2 retries. "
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
                            # Also add data_object_full_name for 3-tier matching
                            if hasattr(obj, "data_object") and obj.data_object:
                                _do = obj.data_object
                                if hasattr(_do, "name") and _do.name:
                                    current_share_objects.add(_do.name)
                                if hasattr(_do, "shared_as") and _do.shared_as and hasattr(_do, "name") and _do.name:
                                    current_share_objects.add(_do.shared_as)

                db_jobs = await job_repo.list_by_share_name(sname, include_deleted=False)
                for job_rec in db_jobs:
                    _tgt = (job_rec.get("target_asset") or "").strip()
                    _jname = job_rec.get("job_name", "?")
                    # Check both full 3-tier name and short schema.table name (Databricks returns short)
                    _tgt_short = ".".join(_tgt.split(".")[-2:]) if "." in _tgt else _tgt
                    if (
                        not _tgt
                        or _tgt in current_share_objects
                        or _tgt_short in current_share_objects
                        or _tgt in attached.get(sname, [])
                    ):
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
    share_id: Optional[UUID] = None,
    pipeline_source_assets: Optional[Set[str]] = None,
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
    serverless = _coerce_job_serverless(job_config.get("serverless", True))
    cluster_config = job_config.get("cluster_config")
    tags = job_config.get("tags") or {}
    notification = job_config.get("notification") or []
    notification_type = normalize_email_notification_types(
        job_config.get("notification_type") or ["failure", "success"]
    )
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

        # Auto-skip objects already covered by a pipeline in this share
        if pipeline_source_assets:
            _before_count = len(discovered)
            _skipped_names = [o["full_name"] for o in discovered if o["full_name"].lower() in pipeline_source_assets]
            if _skipped_names:
                discovered = [o for o in discovered if o["full_name"].lower() not in pipeline_source_assets]
                logger.info(
                    f"Job '{job_prefix}': auto-skipped {len(_skipped_names)} object(s) "
                    f"in schema '{source_asset}' already covered by pipeline: {_skipped_names}"
                )
                warnings.append(
                    f"Job '{job_prefix}': auto-skipped {len(_skipped_names)} pipeline-covered "
                    f"object(s): {_skipped_names}"
                )
            if not discovered:
                errors.append(
                    f"Job '{job_prefix}': all {_before_count} object(s) in schema "
                    f"'{source_asset}' are already covered by pipelines — no objects left"
                )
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
                if share_id is not None:
                    existing_jobs = [r for r in existing_jobs if r.get("share_id") == share_id]
                if existing_jobs:
                    existing_name = existing_jobs[0].get("job_name", "?")
                    existing_type = existing_jobs[0].get("job_type", "?")
                    # If the existing job is from this same schema prefix, allow it
                    # through so field changes (schedule/tags/notifications/compute)
                    # can be detected and applied as in-place updates.
                    _is_own_schema_job = str(existing_name).lower().startswith(job_prefix.lower())
                    if not _is_own_schema_job:
                        # Different prefix — truly covered by another standalone job
                        logger.debug(
                            f"Job '{job_prefix}': '{obj_full_name}' skipped — already covered by "
                            f"job '{existing_name}' ({existing_type})"
                        )
                        continue
                    # Own schema job — let it flow through to update detection
                    logger.debug(
                        f"Job '{job_prefix}': '{obj_full_name}' — existing job '{existing_name}' "
                        f"from same prefix, checking for field updates"
                    )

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
            # Cross-share reuse: do not filter to current share so we can find the canonical row.
            if share_id is not None and not obj_reuse:
                existing_by_source = [r for r in existing_by_source if r.get("share_id") == share_id]
            if existing_by_source:
                # Prefer exact job_name match, then prefix match, then any row
                _exact = [r for r in existing_by_source if r.get("job_name") == job_name]
                if _exact:
                    if obj_reuse and len(_exact) > 1:
                        _tgt_norm = target_asset.strip().lower()
                        _chosen: Optional[Dict[str, Any]] = None
                        if share_id is not None:
                            _on_share = [r for r in _exact if r.get("share_id") == share_id]
                            if len(_on_share) == 1:
                                _chosen = _on_share[0]
                            elif len(_on_share) > 1:
                                _by_t = [
                                    r for r in _on_share if (r.get("target_asset") or "").strip().lower() == _tgt_norm
                                ]
                                if len(_by_t) == 1:
                                    _chosen = _by_t[0]
                        if _chosen is None:
                            _by_t = [r for r in _exact if (r.get("target_asset") or "").strip().lower() == _tgt_norm]
                            if len(_by_t) == 1:
                                _chosen = _by_t[0]
                        if _chosen is None:
                            errors.append(
                                f"Job '{job_name}': reuse=true is ambiguous — {len(_exact)} jobs match "
                                f"source_asset '{obj_source}' and job_name '{job_name}'. "
                                "Use a unique target_asset or ensure only one job exists for this source/name."
                            )
                            continue
                        existing_db_record = _chosen
                    else:
                        existing_db_record = _exact[0]
                else:
                    _prefix_match = [r for r in existing_by_source if r.get("job_name", "").startswith(job_prefix)]
                    _candidate = _prefix_match[0] if _prefix_match else existing_by_source[0]
                    # If candidate is a DIFFERENT job with a different target,
                    # this is a new job for the same source — not an update
                    _cand_target = (_candidate.get("target_asset") or "").strip().lower()
                    _this_target = target_asset.strip().lower()
                    if _candidate.get("job_name") != job_name and _cand_target != _this_target:
                        existing_db_record = None  # New job creation
                    else:
                        existing_db_record = _candidate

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
                            "job_id": uuid4(),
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
                            "initial_run_status": existing_db_record.get("initial_run_status"),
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

        # Upgrade detection: load_strategy change OR key_columns/watermark change
        if existing_db_record:
            existing_strategy = existing_db_record.get("load_strategy", "")
            existing_keys = (existing_db_record.get("key_columns") or "").strip()
            existing_wm = (existing_db_record.get("watermark_column") or "").strip()
            _needs_upgrade = (
                existing_strategy != obj_load
                or (obj_keys and obj_keys != existing_keys)
                or (obj_wm and obj_wm != existing_wm)
            )
            if _needs_upgrade:
                existing_dbrx_id = existing_db_record.get("databricks_job_id", "")

                # ── Block upgrade if job is reused by other shares (compliance) ──
                if existing_dbrx_id and job_repo:
                    _cross_rows = await job_repo.list_by_databricks_job_id(existing_dbrx_id, include_deleted=False)
                    _other_rows = [r for r in _cross_rows if r.get("job_id") != existing_db_record.get("job_id")]
                    if _other_rows:
                        _target = existing_db_record.get("target_asset", "?")
                        _other_ids = [str(r.get("share_id", "?")) for r in _other_rows]
                        errors.append(
                            f"Job '{job_name}': cannot upgrade (load strategy change) — "
                            f"target '{_target}' is reused by {len(_other_rows)} other share(s) "
                            f"(share_ids: {', '.join(_other_ids)}). "
                            f"Upgrading would delete the Databricks job and orphan those shares "
                            f"(compliance: shared target assets must not be disrupted). "
                            f"To proceed, create a new job with a different target_asset instead."
                        )
                        continue
                elif existing_dbrx_id and not job_repo:
                    errors.append(
                        f"Job '{job_name}': cannot verify cross-share safety for upgrade "
                        f"(no job repository available). Retry via share pack workflow."
                    )
                    continue

                new_job_name = await _derive_upgrade_job_name(job_name, job_repo)
                target_asset = existing_db_record.get("target_asset", target_asset)

                # ── Tags: DB base + YAML overlay + removals ──
                _db_tags = existing_db_record.get("tags") or {}
                if isinstance(_db_tags, str):
                    import json as _json

                    try:
                        _db_tags = _json.loads(_db_tags)
                    except Exception:
                        _db_tags = {}
                if not isinstance(_db_tags, dict):
                    _db_tags = {}
                _merged_tags = {**_db_tags}
                if tags:
                    _merged_tags.update(tags)
                for _tr in tags_to_remove:
                    _merged_tags.pop(_tr, None)

                # ── Notifications: DB base + append/add/remove (same semantics as in-place) ──
                _db_notif = existing_db_record.get("notification_list") or {}
                if isinstance(_db_notif, str):
                    import json as _json

                    try:
                        _db_notif = _json.loads(_db_notif)
                    except Exception:
                        _db_notif = {}
                _merged_notif = _merge_notifications_for_versioned_job(
                    _db_notif,
                    list(notification) if notification else [],
                    notification_type,
                    notification_to_add,
                    notification_to_remove,
                )

                # ── Schedule: YAML cron wins; action pause/remove uses DB cron for create + post pause ──
                _post_create_pause = _job_schedule_yaml_pause_or_remove(schedule_config)
                _existing_cron = (existing_db_record.get("cron_expression") or "").strip()
                _existing_tz = (existing_db_record.get("cron_timezone") or "UTC").strip() or "UTC"
                _yaml_cron = ""
                _yaml_tz = "UTC"
                if schedule_config and isinstance(schedule_config, dict):
                    _yaml_cron = str(schedule_config.get("cron") or "").strip()
                    _yaml_tz = str(schedule_config.get("timezone") or "UTC").strip() or "UTC"
                if _yaml_cron:
                    _create_schedule_source: Optional[Dict[str, str]] = {"cron": _yaml_cron, "timezone": _yaml_tz}
                elif _post_create_pause:
                    _create_schedule_source = (
                        {"cron": _existing_cron, "timezone": _existing_tz} if _existing_cron else None
                    )
                elif schedule_config is None:
                    _create_schedule_source = (
                        {"cron": _existing_cron, "timezone": _existing_tz} if _existing_cron else None
                    )
                else:
                    _create_schedule_source = (
                        {"cron": _existing_cron, "timezone": _existing_tz} if _existing_cron else None
                    )

                # ── Cluster: carry forward if YAML doesn't specify ──
                _existing_cc = existing_db_record.get("cluster_config")
                if isinstance(_existing_cc, str):
                    try:
                        _existing_cc = json.loads(_existing_cc)
                    except (json.JSONDecodeError, TypeError, ValueError):
                        _existing_cc = None
                _upgrade_cluster = cluster_config if cluster_config is not None else _existing_cc

                # ── Serverless: carry forward if YAML omits serverless ──
                _upgrade_serverless = (
                    _coerce_job_serverless(job_config["serverless"])
                    if "serverless" in job_config
                    else _coerce_job_serverless(existing_db_record.get("serverless", True))
                )

                specs.append(
                    {
                        **common,
                        "job_name": new_job_name,
                        "source_asset": obj_source,
                        "target_asset": target_asset,
                        "source_schema": source_schema_origin,
                        "load_strategy": obj_load,
                        "key_columns": obj_keys or existing_keys,
                        "watermark_column": obj_wm or existing_wm,
                        "job_type": job_type,
                        "tags": _merged_tags,
                        "notification_list": _merged_notif,
                        "cluster_config": _upgrade_cluster,
                        "serverless": _upgrade_serverless,
                        "_is_upgrade": True,
                        "_old_job_name": existing_db_record.get("job_name", job_name),
                        "_old_databricks_job_id": existing_dbrx_id,
                        "_old_load_strategy": existing_strategy,
                        "_create_schedule_source": _create_schedule_source,
                        "_post_create_pause_job_schedule": _post_create_pause,
                    }
                )
            else:
                # Same load_strategy — check for in-place field changes
                _existing_dbrx_id = existing_db_record.get("databricks_job_id", "")
                _existing_job_name = existing_db_record.get("job_name", job_name)
                _has_changes = False

                # Compute change (coerce DB value — asyncpg/JSON may return non-bool)
                if _coerce_job_serverless(serverless) != _coerce_job_serverless(
                    existing_db_record.get("serverless", True)
                ):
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
                elif _job_schedule_yaml_pause_or_remove(schedule_config):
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
                # Tag changes — same merge semantics as _update_existing_job (avoid false "no change")
                _db_tags = existing_db_record.get("tags") or {}
                if isinstance(_db_tags, str):
                    import json as _json

                    try:
                        _db_tags = _json.loads(_db_tags)
                    except Exception:
                        _db_tags = {}
                if not isinstance(_db_tags, dict):
                    _db_tags = {}
                _merged_tags_check = {**_db_tags}
                if tags:
                    _merged_tags_check.update(tags)
                for _tr in tags_to_remove or []:
                    _merged_tags_check.pop(_tr, None)
                if _merged_tags_check != _db_tags:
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
                    logger.info(
                        f"Job '{_existing_job_name}': no changes detected vs DB (schedule/notif/tags/"
                        f"compute unchanged); skipping in-place update — check source_asset match and YAML keys"
                    )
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


def _filter_job_rows_not_processed(
    rows: List[Dict[str, Any]],
    processed_job_ids: Set[Any],
) -> List[Dict[str, Any]]:
    """Drop rows whose ``job_id`` was already handled earlier in the same deletion run."""
    out: List[Dict[str, Any]] = []
    for row in rows:
        jid = row.get("job_id")
        if jid is not None and jid in processed_job_ids:
            continue
        out.append(row)
    return out


def _apply_yaml_narrow_by_derived_targets(
    rows: List[Dict[str, Any]],
    asset: str,
    yaml_jobs: Optional[List[Dict[str, Any]]],
    ext_cat_g: str,
    ext_sch_g: str,
    prefix_g: str,
) -> List[Dict[str, Any]]:
    """Filter ``rows`` to those whose target matches YAML-derived FQNs, when derivation is possible."""
    if not (yaml_jobs and ext_cat_g and ext_sch_g):
        return rows
    yaml_targets = _expected_targets_from_yaml_jobs_for_source(asset, yaml_jobs, ext_cat_g, ext_sch_g, prefix_g)
    if not yaml_targets:
        return rows
    return [j for j in rows if (j.get("target_asset") or "").strip().lower() in yaml_targets]


def _narrow_source_matches_with_yaml_or_raise(
    source_matches: List[Dict[str, Any]],
    asset: str,
    share_name: str,
    yaml_jobs: Optional[List[Dict[str, Any]]],
    ext_cat_g: str,
    ext_sch_g: str,
    prefix_g: str,
) -> List[Dict[str, Any]]:
    """Apply YAML-derived target narrowing when multiple rows remain, or raise if still ambiguous."""
    if len(source_matches) <= 1:
        return source_matches
    narrowed = _apply_yaml_narrow_by_derived_targets(
        list(source_matches), asset, yaml_jobs, ext_cat_g, ext_sch_g, prefix_g
    )
    nlen = len(narrowed)
    if nlen <= 1:
        return narrowed
    target_details = [f"  - job '{r.get('job_name', '?')}' -> target '{r.get('target_asset', '?')}'" for r in narrowed]
    raise ValueError(
        f"Cannot remove source asset '{asset}' from share '{share_name}': "
        f"{nlen} jobs use this source with different targets.\n\n" + "\n".join(target_details) + "\n\n"
        "Use 'target_assets_to_remove' with the 3-tier target name to disambiguate, "
        "or ensure only one matching job remains in your YAML for this source."
    )


def _db_job_rows_for_three_tier_removed_asset(
    db_jobs: List[Dict[str, Any]],
    asset: str,
    asset_lower: str,
    share_name: str,
) -> List[Dict[str, Any]]:
    """List DB rows for a removed 3-tier asset (match ``source_asset``, else ``target_asset``)."""
    by_source = [j for j in db_jobs if (j.get("source_asset") or "").strip().lower() == asset_lower]
    if by_source:
        return by_source
    by_target = [j for j in db_jobs if (j.get("target_asset") or "").strip().lower() == asset_lower]
    if by_target:
        return by_target
    logger.warning(f"No job found for asset '{asset}' in share '{share_name}'")
    return []


def _db_job_rows_matching_schema_removal_string(
    db_jobs: List[Dict[str, Any]],
    asset_lower: str,
) -> List[Dict[str, Any]]:
    """Rows whose ``source_schema`` or ``source_asset`` matches a 2-tier schema removal key."""
    return [
        j
        for j in db_jobs
        if (j.get("source_schema") or "").strip().lower() == asset_lower
        or (j.get("source_asset") or "").strip().lower().startswith(asset_lower + ".")
    ]


async def _phase1_delete_schema_level_asset(
    workspace_url: str,
    share_name: str,
    asset: str,
    asset_lower: str,
    db_jobs: List[Dict[str, Any]],
    delete_all: bool,
    processed_job_ids: Set[Any],
    deleted: List[str],
    job_repo,
    *,
    uc_ctx: Optional[UcTargetDeleteRunContext] = None,
) -> None:
    """Phase 1: remove jobs tied to a 2-tier schema removal string."""
    schema_matches = _db_job_rows_matching_schema_removal_string(db_jobs, asset_lower)
    if not schema_matches:
        logger.warning(f"No jobs found for schema '{asset}' in share '{share_name}'")
        return

    schema_matches = _filter_job_rows_not_processed(schema_matches, processed_job_ids)
    if not schema_matches:
        return

    if not delete_all:
        _lines = "\n".join(f"  - {n}" for n in (j.get("job_name", "?") for j in schema_matches))
        raise ValueError(
            f"Schema removal '{asset}' would affect {len(schema_matches)} job(s):\n{_lines}\n\n"
            "Set 'delete_all: true' on this share entry to confirm bulk removal."
        )

    logger.info(f"Schema bulk removal '{asset}': {len(schema_matches)} job(s)")
    for row in schema_matches:
        await _delete_single_job(
            workspace_url,
            row,
            share_name,
            deleted,
            job_repo,
            processed_job_ids=processed_job_ids,
            uc_ctx=uc_ctx,
        )


async def _phase1_delete_three_tier_source_asset(
    workspace_url: str,
    share_name: str,
    asset: str,
    asset_lower: str,
    db_jobs: List[Dict[str, Any]],
    target_norm_set: Set[str],
    processed_job_ids: Set[Any],
    yaml_jobs: Optional[List[Dict[str, Any]]],
    ext_cat_g: str,
    ext_sch_g: str,
    prefix_g: str,
    deleted: List[str],
    job_repo,
    *,
    uc_ctx: Optional[UcTargetDeleteRunContext] = None,
) -> None:
    """Phase 1: match DB jobs by 3-tier ``source_asset`` (or target == source string), then delete."""
    source_matches = _db_job_rows_for_three_tier_removed_asset(db_jobs, asset, asset_lower, share_name)
    if not source_matches:
        return

    if target_norm_set:
        source_matches = [
            j for j in source_matches if (j.get("target_asset") or "").strip().lower() in target_norm_set
        ]
    source_matches = _filter_job_rows_not_processed(source_matches, processed_job_ids)
    if not source_matches:
        return

    source_matches = _narrow_source_matches_with_yaml_or_raise(
        source_matches,
        asset,
        share_name,
        yaml_jobs,
        ext_cat_g,
        ext_sch_g,
        prefix_g,
    )
    if not source_matches:
        return

    for row in source_matches:
        await _delete_single_job(
            workspace_url,
            row,
            share_name,
            deleted,
            job_repo,
            processed_job_ids=processed_job_ids,
            uc_ctx=uc_ctx,
        )


async def _load_db_job_rows_for_share_removal(
    job_repo,
    share_id: Optional[UUID],
    share_name: str,
) -> List[Dict[str, Any]]:
    """Fetch job rows scoped by ``share_id`` when set, otherwise by ``share_name``."""
    if share_id:
        rows = await job_repo.list_by_share_id(share_id)
        logger.debug(
            f"delete_jobs_for_removed_assets: scoped to share_id={share_id} "
            f"({len(rows)} job row(s)) for share '{share_name}'"
        )
        return rows
    return await job_repo.list_by_share_name(share_name)


def _target_assets_normalized_set(target_assets: Optional[List[str]]) -> Set[str]:
    """Lowercase stripped target FQNs for Phase 0/1 matching."""
    return {(t or "").strip().lower() for t in (target_assets or []) if (t or "").strip()}


def _delta_share_fields_trimmed(
    ext_catalog_name: str, ext_schema_name: str, prefix_assetname: str
) -> Tuple[str, str, str]:
    """Trim delta_share-derived strings used with YAML job target derivation."""
    return (
        (ext_catalog_name or "").strip(),
        (ext_schema_name or "").strip(),
        (prefix_assetname or "").strip(),
    )


async def _phase0_delete_jobs_by_resolved_targets(
    workspace_url: str,
    share_name: str,
    target_assets: Optional[List[str]],
    db_jobs: List[Dict[str, Any]],
    deleted: List[str],
    job_repo,
    processed_job_ids: Set[Any],
    *,
    uc_ctx: Optional[UcTargetDeleteRunContext] = None,
) -> None:
    """Delete jobs whose ``target_asset`` is listed in ``target_assets`` (Phase 0)."""
    for tgt in target_assets or []:
        tgt_lower = tgt.strip().lower()
        matches = [j for j in db_jobs if (j.get("target_asset") or "").strip().lower() == tgt_lower]
        if not matches:
            logger.warning(f"target_assets_to_remove: no job with target '{tgt}' in share '{share_name}'")
            continue
        for row in matches:
            await _delete_single_job(
                workspace_url,
                row,
                share_name,
                deleted,
                job_repo,
                processed_job_ids=processed_job_ids,
                uc_ctx=uc_ctx,
            )


async def _phase1_process_removed_assets_list(
    workspace_url: str,
    share_name: str,
    removed_assets: Optional[List[str]],
    db_jobs: List[Dict[str, Any]],
    delete_all: bool,
    processed_job_ids: Set[Any],
    target_norm_set: Set[str],
    yaml_jobs: Optional[List[Dict[str, Any]]],
    ext_cat_g: str,
    ext_sch_g: str,
    prefix_g: str,
    deleted: List[str],
    job_repo,
    *,
    uc_ctx: Optional[UcTargetDeleteRunContext] = None,
) -> None:
    """Phase 1: iterate ``removed_assets`` and delete matching job rows."""
    for asset in removed_assets or []:
        asset_lower = asset.strip().lower()
        parts = asset.split(".")

        if len(parts) == 2:
            await _phase1_delete_schema_level_asset(
                workspace_url,
                share_name,
                asset,
                asset_lower,
                db_jobs,
                delete_all,
                processed_job_ids,
                deleted,
                job_repo,
                uc_ctx=uc_ctx,
            )

        else:
            await _phase1_delete_three_tier_source_asset(
                workspace_url,
                share_name,
                asset,
                asset_lower,
                db_jobs,
                target_norm_set,
                processed_job_ids,
                yaml_jobs,
                ext_cat_g,
                ext_sch_g,
                prefix_g,
                deleted,
                job_repo,
                uc_ctx=uc_ctx,
            )


async def delete_jobs_for_removed_assets(
    workspace_url: str,
    share_name: str,
    removed_assets: Optional[List[str]],
    target_assets: Optional[List[str]],
    job_repo,
    delete_all: bool = False,
    share_id: Optional[UUID] = None,
    yaml_jobs: Optional[List[Dict[str, Any]]] = None,
    ext_catalog_name: str = "",
    ext_schema_name: str = "",
    prefix_assetname: str = "",
    *,
    uc_ctx: Optional[UcTargetDeleteRunContext] = None,
) -> List[str]:
    """Delete jobs for removed share assets (targets first, then sources).

    Uses ``target_assets`` / ``yaml_jobs`` / delta_share fields so multiple DB rows with the same
    ``source_asset`` do not cause false ambiguity or accidental sibling deletes.
    """
    if not removed_assets and not target_assets:
        return []

    deleted: List[str] = []
    db_jobs = await _load_db_job_rows_for_share_removal(job_repo, share_id, share_name)
    processed_job_ids: Set[Any] = set()
    target_norm_set = _target_assets_normalized_set(target_assets)
    ext_cat_g, ext_sch_g, prefix_g = _delta_share_fields_trimmed(ext_catalog_name, ext_schema_name, prefix_assetname)

    # ── Phase 0: target_assets_to_remove (precise) ────────────────────
    await _phase0_delete_jobs_by_resolved_targets(
        workspace_url,
        share_name,
        target_assets,
        db_jobs,
        deleted,
        job_repo,
        processed_job_ids,
        uc_ctx=uc_ctx,
    )

    # ── Phase 1: removed_assets (source match) ────────────────────────
    await _phase1_process_removed_assets_list(
        workspace_url,
        share_name,
        removed_assets,
        db_jobs,
        delete_all,
        processed_job_ids,
        target_norm_set,
        yaml_jobs,
        ext_cat_g,
        ext_sch_g,
        prefix_g,
        deleted,
        job_repo,
        uc_ctx=uc_ctx,
    )

    return deleted


async def _delete_single_job(
    workspace_url: str,
    db_record: Dict[str, Any],
    share_name: str,
    deleted: List[str],
    job_repo,
    share_ids_being_deleted: Optional[Set[UUID]] = None,
    processed_job_ids: Optional[Set[Any]] = None,
    *,
    uc_ctx: Optional[UcTargetDeleteRunContext] = None,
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
        processed_job_ids: When set, skip if this ``job_id`` was already deleted in the same
            ``delete_jobs_for_removed_assets`` run (avoids duplicate API calls when the same job
            matches both target and source lists).
    """
    job_name = db_record.get("job_name", "")
    job_id = db_record.get("job_id")
    databricks_job_id = db_record.get("databricks_job_id", "")
    target_asset = db_record.get("target_asset", "")

    if processed_job_ids is not None and job_id is not None:
        if job_id in processed_job_ids:
            logger.debug(
                f"Skipping duplicate delete for job '{job_name}' (job_id={job_id}) — already processed this run"
            )
            return
        processed_job_ids.add(job_id)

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
        _hint = ", ".join(sorted(other_shares)) if any(x and x != "?" for x in other_shares) else ""
        if not _hint:
            _hint = ", ".join(str(r.get("share_id", "?")) for r in other_active)
        logger.info(
            f"Job '{job_name}' preserved — still used by share(s): {_hint or '?'}. "
            f"Soft-deleting DB record for share '{share_name}' only."
        )
        if job_id:
            await job_repo.soft_delete(
                job_id,
                "orchestrator",
                f"Soft-deleted: revoked from share '{share_name}' only. "
                f"Job preserved for sibling row(s): {_hint}. Target table intact.",
            )
    else:
        _recheck = await job_repo.list_by_databricks_job_id(databricks_job_id, include_deleted=False)
        _recheck_others = [r for r in _recheck if r.get("job_id") != job_id]
        if share_ids_being_deleted:
            _recheck_others = [r for r in _recheck_others if r.get("share_id") not in share_ids_being_deleted]
        if _recheck_others:
            _sibling_ids = ", ".join(str(r.get("share_id", "?")) for r in _recheck_others)
            logger.warning(
                f"Job '{job_name}': initial sibling query found no peers; re-check found "
                f"{len(_recheck_others)} other row(s) for databricks_job_id={databricks_job_id} "
                f"(share_id(s): {_sibling_ids}). Skipping Databricks job/table deletion."
            )
            if job_id:
                await job_repo.soft_delete(
                    job_id,
                    "orchestrator",
                    f"Soft-deleted: revoked from share '{share_name}' only (re-check found sibling rows). "
                    f"Sibling share_id(s): {_sibling_ids}. Target table intact.",
                )
        else:
            logger.info(f"Job '{job_name}': No cross-share protection. Full cleanup.")

            if target_asset:
                _tgt_job = (target_asset or "").strip()
                _exclude_job_uuid: Optional[UUID] = None
                if job_id is not None:
                    try:
                        _exclude_job_uuid = job_id if isinstance(job_id, UUID) else UUID(str(job_id))
                    except (ValueError, TypeError):
                        _exclude_job_uuid = None
                if uc_ctx is not None and _exclude_job_uuid is not None and _tgt_job and len(_tgt_job.split(".")) == 3:
                    await delete_uc_target_table_if_allowed(
                        workspace_url,
                        _tgt_job,
                        exclude_pipeline_id=None,
                        exclude_job_id=_exclude_job_uuid,
                        ctx=uc_ctx,
                    )
                elif uc_ctx is None and target_asset:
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
            if uc_ctx is not None and databricks_job_id:
                uc_ctx.deleted_databricks_job_ids.add(str(databricks_job_id))

            if job_id:
                await job_repo.soft_delete(
                    job_id,
                    "orchestrator",
                    f"Removed: target '{target_asset}' revoked from share, dropped from Databricks, "
                    f"job deleted from Databricks. (share: '{share_name}')",
                )

    deleted.append(job_name)
