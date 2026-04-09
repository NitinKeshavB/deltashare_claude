"""
Unified pipeline provisioning for workflow (strategy-agnostic).

- If pipeline exists: update configuration and schedule; record for rollback (created + updated).
- If pipeline does not exist: create pipeline, create schedule if non-continuous; record for rollback.
- On any failure: roll back all pipeline changes (delete created, restore updated) and raise.
"""

import asyncio
import copy
import json
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Set
from typing import Tuple
from uuid import UUID
from uuid import uuid4

from dbrx_api.dltshr.share import add_data_object_to_share
from dbrx_api.dltshr.share import revoke_data_object_from_share
from dbrx_api.jobs.dbrx_pipelines import _build_pipeline_alerts
from dbrx_api.jobs.dbrx_pipelines import create_dlt_pipeline_cluster
from dbrx_api.jobs.dbrx_pipelines import create_dlt_pipeline_serverless
from dbrx_api.jobs.dbrx_pipelines import delete_pipeline
from dbrx_api.jobs.dbrx_pipelines import find_pipelines_by_source_and_target
from dbrx_api.jobs.dbrx_pipelines import get_pipeline_by_name
from dbrx_api.jobs.dbrx_pipelines import list_pipelines_with_search_criteria
from dbrx_api.jobs.dbrx_pipelines import merge_pipeline_tags_from_get_response
from dbrx_api.jobs.dbrx_pipelines import poll_pipeline_state
from dbrx_api.jobs.dbrx_pipelines import trigger_pipeline_refresh_no_wait
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_continuous
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_notifications
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration
from dbrx_api.jobs.dbrx_schedule import add_schedule_notifications
from dbrx_api.jobs.dbrx_schedule import create_schedule_for_pipeline
from dbrx_api.jobs.dbrx_schedule import delete_schedule_for_pipeline
from dbrx_api.jobs.dbrx_schedule import list_schedules
from dbrx_api.jobs.dbrx_schedule import pause_schedule
from dbrx_api.jobs.dbrx_schedule import remove_schedule_notifications
from dbrx_api.jobs.dbrx_schedule import update_schedule_for_pipeline
from dbrx_api.jobs.dbrx_schedule import update_schedule_tags
from dbrx_api.jobs.dbrx_schedule import update_timezone_for_schedule
from dbrx_api.jobs.email_notification_types import normalize_email_notification_types
from dbrx_api.monitoring.structured_log import get_module_logger
from dbrx_api.schemas.schemas import DEFAULT_DLT_PIPELINE_DELETE_EXPR
from dbrx_api.schemas.schemas import DEFAULT_DLT_PIPELINE_SEQUENCE_BY
from dbrx_api.workflow.db.pipeline_notification_structured import NOTIFICATION_STRUCTURED_KEYS
from dbrx_api.workflow.db.pipeline_notification_structured import collect_schedule_notification_structured
from dbrx_api.workflow.db.pipeline_notification_structured import merge_notification_add
from dbrx_api.workflow.db.pipeline_notification_structured import merge_notification_remove
from dbrx_api.workflow.db.pipeline_notification_structured import notification_list_for_pipeline_db
from dbrx_api.workflow.db.pipeline_notification_structured import pipeline_notifications_from_get_spec
from dbrx_api.workflow.db.pipeline_notification_structured import structured_dict_to_pipeline_notifications
from dbrx_api.workflow.db.pipeline_notification_structured import union_notification_structured
from dbrx_api.workflow.db.repository_pipeline import PipelineRepository
from dbrx_api.workflow.enums import ScheduleType
from dbrx_api.workflow.orchestrator.share_flow import _assets_to_objects_dict
from dbrx_api.workflow.orchestrator.share_flow import classify_single_asset_for_share_add
from dbrx_api.workflow.orchestrator.uc_target_guard import UcTargetDeleteRunContext
from dbrx_api.workflow.orchestrator.uc_target_guard import delete_uc_target_table_if_allowed
from dbrx_api.workflow.pipeline_continuous import CONTINUOUS_CLUSTER_TO_SERVERLESS_CHANGE_REASON
from dbrx_api.workflow.pipeline_continuous import completion_warning_cluster_to_serverless_continuous
from dbrx_api.workflow.pipeline_continuous import pipeline_effective_continuous

logger = get_module_logger(__name__)


def _sanitize_cluster_config(cfg: Optional[dict]) -> Optional[dict]:
    """Strip the ``label`` key from cluster_config before persisting to DB.

    The cluster label is always hardcoded to ``"default"`` at runtime; stale
    values such as ``"dltshr"`` stored in the DB previously can cause the
    Databricks API to reject updates.
    """
    if cfg is None or not isinstance(cfg, dict):
        return cfg
    sanitized = {k: v for k, v in cfg.items() if k != "label"}
    return sanitized or None


def _append_pipeline_db_entry(
    db_entries: List[Dict[str, Any]],
    db_entry: Optional[Dict[str, Any]],
    pipeline_compute_migration_warnings: Optional[List[str]],
) -> None:
    """Append a pipeline DB entry and collect user-visible compute migration warnings."""
    if not db_entry:
        return
    db_entries.append(db_entry)
    if pipeline_compute_migration_warnings is not None:
        w = db_entry.get("compute_migration_user_warning")
        if w:
            pipeline_compute_migration_warnings.append(w)


def _extract_tags_from_spec(spec: Any) -> Optional[Dict[str, str]]:
    """Read tags from a Databricks PipelineSpec, checking both pipeline-level
    and cluster-level locations.

    Serverless pipelines store tags at ``spec.tags`` (pipeline-level).
    Cluster pipelines store tags at ``spec.clusters[0].custom_tags``.
    Returns the first non-empty dict found, or None.
    """
    if spec is None:
        return None

    pipeline_tags = getattr(spec, "tags", None)
    if pipeline_tags:
        return dict(pipeline_tags)

    clusters = getattr(spec, "clusters", None)
    if clusters and len(clusters) > 0:
        ct = getattr(clusters[0], "custom_tags", None)
        if ct:
            return dict(ct)

    return None


def _reuse_snapshot_tags_from_get_and_schedule(
    existing: Any,
    schedules: List[Dict[str, Any]],
) -> Dict[str, str]:
    """Merge pipeline GET tags with the first schedule's job tags; schedule wins on duplicates."""
    pipe_tags = merge_pipeline_tags_from_get_response(existing)
    out: Dict[str, str] = dict(pipe_tags) if pipe_tags else {}
    if schedules:
        sched_tags = schedules[0].get("tags") or {}
        if isinstance(sched_tags, dict) and sched_tags:
            sched_norm = {str(k): str(v) for k, v in sched_tags.items() if k is not None}
            out = {**out, **sched_norm}
    return out


def _parse_notification_list_from_db_row(raw: Any) -> Dict[str, Any]:
    """Parse ``pipelines.notification_list`` into structured ``notification_emails`` dict."""
    if raw is None:
        return {}
    try:
        parsed = json.loads(raw) if isinstance(raw, str) else (raw or {})
        if not parsed:
            return {}
        if isinstance(parsed, list):
            lst = list(parsed)
            return {
                "on_success": list(lst),
                "on_failure": list(lst),
                "on_start": list(lst),
            }
        if isinstance(parsed, dict):
            return dict(parsed)
    except (json.JSONDecodeError, TypeError, ValueError):
        pass
    return {}


def _reuse_tags_hybrid_merge(
    existing: Any,
    schedules: List[Dict[str, Any]],
    template_tags: Dict[str, str],
) -> Dict[str, str]:
    """Merge GET tags, sibling DB tags, then schedule job tags (schedule wins last)."""
    pipe_from_get = merge_pipeline_tags_from_get_response(existing)
    out: Dict[str, str] = {**dict(pipe_from_get), **dict(template_tags)}
    if schedules:
        st = schedules[0].get("tags") or {}
        if isinstance(st, dict) and st:
            sched_norm = {str(k): str(v) for k, v in st.items() if k is not None}
            out = {**out, **sched_norm}
    return out


def _reuse_db_entry_from_sibling_row(
    *,
    template_row: Dict[str, Any],
    reuse_pipeline_id: UUID,
    share_name: str,
    pipeline_name: str,
    databricks_pipeline_id: str,
    existing: Any,
    schedules: List[Dict[str, Any]],
    ext_catalog: str,
    ext_schema: str,
    fallback_source_table: str,
    fallback_target_table: str,
) -> Dict[str, Any]:
    """Build reuse ``db_entry`` from a sibling pipeline row plus hybrid live schedule/spec overlay.

    ``request_source`` is not copied; persist uses share_pack for new rows.
    Template selection: first row from ``list_by_databricks_pipeline_id`` (ordered by name).
    """
    notification_emails = _parse_notification_list_from_db_row(template_row.get("notification_list"))

    _raw_tags = template_row.get("tags") or "{}"
    try:
        template_tags = json.loads(_raw_tags) if isinstance(_raw_tags, str) else (_raw_tags or {})
    except (json.JSONDecodeError, TypeError, ValueError):
        template_tags = {}
    if not isinstance(template_tags, dict):
        template_tags = {}

    cluster_config: Optional[Dict[str, Any]] = None
    _raw_cc = template_row.get("cluster_config")
    if _raw_cc:
        try:
            cc = json.loads(_raw_cc) if isinstance(_raw_cc, str) else _raw_cc
            if isinstance(cc, dict):
                cluster_config = _sanitize_cluster_config(cc)
        except (json.JSONDecodeError, TypeError, ValueError):
            pass

    source_table = str(template_row.get("source_table") or "").strip() or fallback_source_table
    target_table = str(template_row.get("target_table") or "").strip() or fallback_target_table
    scd_type = str(template_row.get("scd_type") or "2")
    key_columns = str(template_row.get("key_columns") or "")
    schedule_type_db = str(template_row.get("schedule_type") or "CRON")

    spec = getattr(existing, "spec", None)
    existing_serverless = getattr(spec, "serverless", True) if spec else True
    existing_continuous = getattr(spec, "continuous", False) if spec else False

    sched_job_id = schedules[0]["job_id"] if schedules else ""
    cron_expr = ""
    tz = "UTC"
    if schedules and schedules[0].get("cron_schedule"):
        cs = schedules[0]["cron_schedule"]
        cron_expr = cs.get("cron_expression", "")
        tz = cs.get("timezone", "UTC")

    schedule_type_str = "CONTINUOUS" if existing_continuous else ("CRON" if cron_expr else "NONE")
    tags = _reuse_tags_hybrid_merge(existing, schedules, template_tags)

    _notif_empty = not notification_emails or (
        isinstance(notification_emails, dict) and not any(notification_emails.values())
    )
    if _notif_empty:
        if schedules:
            notification_emails = _collect_schedule_notification_structured(schedules)
        else:
            _pipeline_emails: List[str] = []
            if spec and getattr(spec, "notifications", None):
                for _n in spec.notifications:
                    _pipeline_emails.extend(getattr(_n, "email_recipients", None) or [])
            _pipeline_emails = list(dict.fromkeys(_pipeline_emails))
            notification_emails = _build_pipeline_notification_structured(_pipeline_emails)

    pre_continuous_serverless: Optional[bool] = template_row.get("pre_continuous_serverless")
    pre_continuous_cluster_config: Optional[Dict[str, Any]] = None
    pre_cc_raw = template_row.get("pre_continuous_cluster_config")
    if pre_cc_raw:
        try:
            pcc = json.loads(pre_cc_raw) if isinstance(pre_cc_raw, str) else pre_cc_raw
            if isinstance(pcc, dict):
                pre_continuous_cluster_config = _sanitize_cluster_config(pcc)
        except (json.JSONDecodeError, TypeError, ValueError):
            pass

    entry: Dict[str, Any] = {
        "action": "created",
        "pipeline_id": reuse_pipeline_id,
        "share_name": share_name,
        "pipeline_name": pipeline_name,
        "databricks_pipeline_id": databricks_pipeline_id,
        "databricks_job_id": str(sched_job_id) if sched_job_id else "",
        "source_table": source_table,
        "target_table": target_table,
        "ext_catalog_name": ext_catalog,
        "ext_schema_name": ext_schema,
        "scd_type": scd_type,
        "key_columns": key_columns,
        "schedule_type": schedule_type_str,
        "cron_expression": cron_expr,
        "timezone": tz,
        "serverless": existing_serverless,
        "continuous": existing_continuous,
        "deferred_continuous": False,
        "cluster_config": cluster_config,
        "tags": tags,
        "notification_emails": notification_emails,
    }
    if pre_continuous_serverless is not None:
        entry["pre_continuous_serverless"] = pre_continuous_serverless
    if pre_continuous_cluster_config is not None:
        entry["pre_continuous_cluster_config"] = pre_continuous_cluster_config
    # Preserve PAUSED / other non-runtime types from DB when pipeline is not continuous and no cron
    if (
        schedule_type_str == "NONE"
        and schedule_type_db
        and schedule_type_db
        not in (
            "CRON",
            "CONTINUOUS",
        )
    ):
        entry["schedule_type"] = schedule_type_db
    return entry


def _extract_cluster_config_from_spec(spec: Any) -> Optional[Dict[str, Any]]:
    """Read cluster configuration from a Databricks PipelineSpec.

    Returns the first cluster's config as a dict (minus the ``label`` key),
    or None for serverless pipelines (no clusters defined).
    """
    if spec is None:
        return None
    clusters = getattr(spec, "clusters", None)
    if not clusters or len(clusters) == 0:
        return None
    cluster = clusters[0]
    cfg: Dict[str, Any] = {}
    for attr in ("num_workers", "node_type_id", "driver_node_type_id", "spark_conf", "aws_attributes"):
        val = getattr(cluster, attr, None)
        if val is not None:
            cfg[attr] = val if not hasattr(val, "as_dict") else val.as_dict()
    autoscale = getattr(cluster, "autoscale", None)
    if autoscale is not None:
        cfg["autoscale"] = (
            autoscale.as_dict() if hasattr(autoscale, "as_dict") else {"min_workers": 1, "max_workers": 5}
        )
    custom_tags = getattr(cluster, "custom_tags", None)
    if custom_tags:
        cfg["custom_tags"] = dict(custom_tags)
    if not cfg:
        return None
    return cfg


def _collect_schedule_notification_emails(schedules: List[Dict[str, Any]]) -> List[str]:
    """Extract all email addresses from schedule-level (job) notifications.

    Merges ``on_start``, ``on_success``, and ``on_failure`` lists into a single
    deduplicated list, preserving order.
    """
    emails: list[str] = []
    for sched in schedules:
        notif = sched.get("notifications") or {}
        email_notif = notif.get("email_notifications") or {}
        for key in ("on_start", "on_success", "on_failure"):
            emails.extend(email_notif.get(key) or [])
    return list(dict.fromkeys(emails))


def _collect_schedule_notification_structured(schedules: List[Dict[str, Any]]) -> Dict[str, List[str]]:
    """Build a structured notification dict from schedule-level (job) notifications.

    Returns a dict with ``on_start``, ``on_success``, ``on_failure`` keys,
    each holding a deduplicated list of email recipients.
    """
    return collect_schedule_notification_structured(schedules)


def _reuse_notification_type_is_non_default(config_val: Any, default_val: Any) -> bool:
    """True if ``notification_type`` in reuse YAML differs from the Pydantic default (any alias form)."""
    if not isinstance(config_val, list) or not isinstance(default_val, list):
        return config_val != default_val
    try:
        return normalize_email_notification_types(config_val) != normalize_email_notification_types(default_val)
    except ValueError:
        return True


def _build_pipeline_notification_structured(
    email_recipients: List[str],
    notification_types: List[str] | None = None,
) -> Dict[str, List[str]]:
    """Build structured notification dict for pipeline-level (continuous/no-schedule) snapshots.

    Includes ``on_start`` when requested in ``notification_types`` (schedule jobs
    use start notifications; DLT spec still omits them via
    ``structured_dict_to_pipeline_notifications``). Sparse dict: only non-empty
    channel keys are included.
    """
    if not email_recipients:
        return {}
    raw = notification_types if notification_types else ["failure", "success"]
    types = set(normalize_email_notification_types(raw))
    deduped = list(dict.fromkeys(email_recipients))
    out: Dict[str, List[str]] = {}
    if "on_start" in types:
        out["on_start"] = list(deduped)
    if "on_success" in types:
        out["on_success"] = list(deduped)
    if "on_failure" in types:
        out["on_failure"] = list(deduped)
    return out


def _canonical_notification_channel_key(key: str) -> Optional[str]:
    """Map YAML / API keys to ``on_success`` / ``on_failure`` / ``on_start``."""
    tl = str(key).strip().lower().replace("-", "_")
    if tl in NOTIFICATION_STRUCTURED_KEYS:
        return tl
    return None


def _apply_yaml_notification_deltas_to_structured(
    merged: Dict[str, List[str]],
    *,
    notifications_list: Any,
    notification_to_add: Any,
    notification_to_remove: Any,
    notification_types: List[str],
) -> Dict[str, List[str]]:
    """Apply ``notification`` / ``notification_to_add`` / ``notification_to_remove`` to a structured dict."""
    out: Dict[str, List[str]] = {
        "on_success": list(merged.get("on_success") or []),
        "on_failure": list(merged.get("on_failure") or []),
        "on_start": list(merged.get("on_start") or []),
    }
    if notifications_list:
        nl = list(notifications_list) if isinstance(notifications_list, list) else []
        if nl:
            out = merge_notification_add(out, nl, list(notification_types))
    if notification_to_add:
        if isinstance(notification_to_add, dict):
            for raw_key, emails in notification_to_add.items():
                ck = _canonical_notification_channel_key(str(raw_key))
                if ck and emails:
                    out = merge_notification_add(out, list(emails), [ck])
        else:
            to_add_list = list(notification_to_add)
            if to_add_list:
                out = merge_notification_add(out, to_add_list, list(notification_types))
    if notification_to_remove:
        if isinstance(notification_to_remove, dict):
            for raw_key, emails in notification_to_remove.items():
                if not emails:
                    continue
                ck = _canonical_notification_channel_key(str(raw_key))
                if ck:
                    out = merge_notification_remove(out, list(emails), [ck])
                else:
                    try:
                        canon = normalize_email_notification_types([str(raw_key)])
                        out = merge_notification_remove(out, list(emails), [t for t in canon if t in out])
                    except ValueError:
                        pass
        else:
            out = merge_notification_remove(out, list(notification_to_remove), list(NOTIFICATION_STRUCTURED_KEYS))
    return out


def _flatten_structured_notification_emails(structured: Dict[str, List[str]]) -> List[str]:
    """Stable dedupe of all emails across ``on_*`` channels."""
    out: list[str] = []
    for ch in NOTIFICATION_STRUCTURED_KEYS:
        for e in structured.get(ch) or []:
            if e and str(e).strip():
                out.append(str(e).strip())
    return list(dict.fromkeys(out))


async def _recover_schedule_from_db(
    pipeline_name: str,
    pipeline_repo: Optional["PipelineRepository"],
) -> Tuple[str, str]:
    """Look up the most recent saved cron/timezone from DB history for this pipeline.

    Matches rows where ``schedule_type`` is ``CRON`` or ``CONTINUOUS`` with a
    non-empty ``cron_expression`` (deferred-continuous YAML keeps cron for
    continuous→scheduled fallback).

    Searches current records first, then falls back to SCD2 version history.
    Returns (cron_expression, timezone) or ("", "") if nothing found.
    """
    if pipeline_repo is None:
        return "", ""

    try:
        current_records = await pipeline_repo.list_by_pipeline_name(pipeline_name)
        for rec in current_records:
            cron = rec.get("cron_expression", "").strip()
            tz = rec.get("cron_timezone") or rec.get("timezone") or "UTC"
            stype = rec.get("schedule_type")
            if cron and stype in ("CRON", "CONTINUOUS", "PAUSED", "DELETED", "NO_SCHEDULE"):
                logger.info(f"Pipeline '{pipeline_name}': found active schedule in DB " f"(cron='{cron}', tz='{tz}')")
                return cron, tz

        if current_records:
            pipeline_id = current_records[0].get("pipeline_id")
            if pipeline_id:
                history = await pipeline_repo.get_history(pipeline_id)
                for version in reversed(history):
                    cron = (version.get("cron_expression") or "").strip()
                    tz = version.get("cron_timezone") or version.get("timezone") or "UTC"
                    vstype = version.get("schedule_type")
                    if cron and vstype in ("CRON", "CONTINUOUS", "PAUSED", "DELETED", "NO_SCHEDULE"):
                        logger.info(
                            f"Pipeline '{pipeline_name}': found historical schedule in DB "
                            f"(version={version.get('version')}, cron='{cron}', tz='{tz}')"
                        )
                        return cron, tz
    except Exception as e:
        logger.warning(f"Pipeline '{pipeline_name}': failed to recover schedule from DB: {e}")

    return "", ""


def _cron_timezone_from_schedule_jobs(schedules: List[Dict[str, Any]]) -> Tuple[str, str]:
    """Extract quartz cron and timezone from the first cron-backed schedule job."""
    for sched in schedules or []:
        cs = sched.get("cron_schedule") or {}
        expr = (cs.get("cron_expression") or "").strip()
        if expr:
            tz = str(cs.get("timezone") or "UTC").strip() or "UTC"
            return expr, tz
    return "", "UTC"


def _list_schedules_paused(schedules: List[Dict[str, Any]]) -> bool:
    """True when the first pipeline-linked schedule job is paused in Databricks."""
    if not schedules:
        return False
    ps = schedules[0].get("pause_status")
    if ps is None:
        return False
    return str(ps).upper() == "PAUSED"


def _mirror_structured_notifications_to_schedule(
    dltshr_workspace_url: str,
    job_id: str,
    desired_struct: Dict[str, List[str]],
    current_schedules: List[Dict[str, Any]],
    pipeline_name: str,
) -> None:
    """Make schedule notification lists match ``desired_struct`` (remove extras, add missing)."""
    current = _collect_schedule_notification_structured(current_schedules)
    for key in NOTIFICATION_STRUCTURED_KEYS:
        cur_list = [x for x in (current.get(key) or []) if x and str(x).strip()]
        des_list = [x for x in (desired_struct.get(key) or []) if x and str(x).strip()]
        cur_lower = {x.lower() for x in cur_list}
        des_lower = {x.lower() for x in des_list}
        to_remove = [x for x in cur_list if x.lower() not in des_lower]
        to_add = [x for x in des_list if x.lower() not in cur_lower]
        if to_remove:
            try:
                rm = remove_schedule_notifications(
                    dltshr_workspace_url=dltshr_workspace_url,
                    job_id=str(job_id),
                    email_notifications=to_remove,
                    email_notification_type=normalize_email_notification_types([str(key)]),
                )
                if isinstance(rm, str):
                    logger.warning(
                        f"Pipeline '{pipeline_name}': mirror schedule notifications — " f"remove {key} failed: {rm}"
                    )
            except Exception as exc:
                logger.warning(f"Pipeline '{pipeline_name}': mirror schedule notifications — remove {key}: {exc}")
        if to_add:
            try:
                ar = add_schedule_notifications(
                    dltshr_workspace_url=dltshr_workspace_url,
                    job_id=str(job_id),
                    email_notifications=to_add,
                    email_notification_type=normalize_email_notification_types([str(key)]),
                )
                if isinstance(ar, str):
                    logger.warning(
                        f"Pipeline '{pipeline_name}': mirror schedule notifications — " f"add {key} failed: {ar}"
                    )
            except Exception as exc:
                logger.warning(f"Pipeline '{pipeline_name}': mirror schedule notifications — add {key}: {exc}")


async def _recover_notifications_from_db(
    pipeline_name: str,
    pipeline_repo: Optional["PipelineRepository"],
) -> List[str]:
    """Recover notification emails from DB (current or history) when Databricks has none."""
    if pipeline_repo is None:
        return []

    from dbrx_api.workflow.db.pipeline_notification_recovery import recover_notification_emails_from_db

    return await recover_notification_emails_from_db(pipeline_name, pipeline_repo)


async def _recover_tags_from_db(
    pipeline_name: str,
    pipeline_repo: Optional["PipelineRepository"],
) -> Dict[str, str]:
    """Recover tags from DB (current or history) when Databricks has none.

    Returns a dict of tags, or {} if nothing found.
    """
    import json as _json

    if pipeline_repo is None:
        return {}

    try:
        current_records = await pipeline_repo.list_by_pipeline_name(pipeline_name)
        for rec in current_records:
            raw = rec.get("tags") or "{}"
            parsed = _json.loads(raw) if isinstance(raw, str) else (raw or {})
            if isinstance(parsed, dict) and parsed:
                return dict(parsed)

        if current_records:
            pipeline_id = current_records[0].get("pipeline_id")
            if pipeline_id:
                history = await pipeline_repo.get_history(pipeline_id)
                for version in reversed(history):
                    raw = version.get("tags") or "{}"
                    parsed = _json.loads(raw) if isinstance(raw, str) else (raw or {})
                    if isinstance(parsed, dict) and parsed:
                        logger.info(
                            f"Pipeline '{pipeline_name}': recovered {len(parsed)} tag(s) "
                            f"from DB history (version={version.get('version')})"
                        )
                        return dict(parsed)
    except Exception as e:
        logger.warning(f"Pipeline '{pipeline_name}': failed to recover tags from DB: {e}")

    return {}


def _ensure_pipeline_catalog_and_schema(
    workspace_url: str,
    pipeline_name: str,
    pipeline_config: Dict[str, Any],
    share_config: Dict[str, Any],
) -> None:
    """Ensure the pipeline's target catalog/schema exist with SP privileges.

    Only triggers when the pipeline defines its own ext_catalog_name or
    ext_schema_name that differs from the share-level delta_share values
    (which are already handled at Step 4 of provisioning).  When both
    levels match, this is a no-op.
    """
    delta_share = share_config.get("delta_share") or {}
    share_cat = delta_share.get("ext_catalog_name", "")
    share_sch = delta_share.get("ext_schema_name", "")

    pipe_cat = pipeline_config.get("ext_catalog_name", "")
    pipe_sch = pipeline_config.get("ext_schema_name", "")

    if not pipe_cat and not pipe_sch:
        return

    resolved_cat = pipe_cat or share_cat
    resolved_sch = pipe_sch or share_sch
    if not resolved_cat or not resolved_sch:
        return

    if resolved_cat == share_cat and resolved_sch == share_sch:
        return

    from dbrx_api.jobs.dbrx_catalog import ensure_catalog_and_schema

    logger.info(
        f"Pipeline '{pipeline_name}': ensuring catalog '{resolved_cat}' and "
        f"schema '{resolved_cat}.{resolved_sch}' (pipeline-level override)"
    )
    result = ensure_catalog_and_schema(
        workspace_url=workspace_url,
        catalog_name=resolved_cat,
        schema_name=resolved_sch,
    )
    logger.info(f"Pipeline '{pipeline_name}': {result['message']}")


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
    """Extract (cron_expression, timezone) from the schedule block.

    For ``continuous: true`` (deferred flip), YAML may still define ``schedule:``
    with cron/timezone so we can (1) create a temporary Jobs schedule before the
    first refresh, (2) persist cron/tz in the workflow DB for fallback when later
    setting ``continuous: false``. Pure continuous without a schedule dict yields
    empty cron.
    """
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
    # Handle Pydantic model or object with attributes
    if hasattr(schedule, "cron"):
        cron = getattr(schedule, "cron", "") or ""
        tz = getattr(schedule, "timezone", "UTC") or "UTC"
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
            #        prev_job_id, prev_cron, prev_timezone, prev_continuous)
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

            # Restore continuous mode if it changed
            prev_continuous = item[14] if len(item) > 14 else None
            if prev_continuous is not None:
                try:
                    from dbrx_api.jobs.dbrx_pipelines import get_pipeline_by_name

                    current_pipe = get_pipeline_by_name(_ws, _pipeline_name)
                    current_continuous = (
                        getattr(current_pipe.spec, "continuous", False)
                        if current_pipe and current_pipe.spec
                        else False
                    )
                    if current_continuous != prev_continuous:
                        cont_res = update_pipeline_continuous(
                            dltshr_workspace_url=_ws,
                            pipeline_name=_pipeline_name,
                            continuous=prev_continuous,
                        )
                        if isinstance(cont_res, str):
                            logger.error(
                                f"Rollback: failed to restore continuous mode for {_pipeline_name}: {cont_res}"
                            )
                        else:
                            logger.info(
                                f"Rollback: restored continuous mode for {_pipeline_name}: "
                                f"{current_continuous} -> {prev_continuous}"
                            )
                except Exception as e:
                    logger.error(f"Rollback: failed to restore continuous mode for {_pipeline_name}: {e}")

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

    _ensure_pipeline_catalog_and_schema(workspace_url, pipeline_name, pipeline_config, share_config)

    configuration = {
        "pipelines.source_table": source_asset,
        "pipelines.target_table": target_asset,
        "pipelines.keys": pipeline_config.get("key_columns", ""),
        "pipelines.scd_type": pipeline_config.get("scd_type", "2"),
        "pipelines.sequence_by": DEFAULT_DLT_PIPELINE_SEQUENCE_BY,
        "pipelines.delete_expr": DEFAULT_DLT_PIPELINE_DELETE_EXPR,
    }

    # Merge notification + notification_to_add into a single deduplicated list.
    # notification_to_add accepts List[str] or Dict[str, List[str]]
    base_notifications = pipeline_config.get("notification", [])
    _raw_to_add = pipeline_config.get("notification_to_add") or []
    if isinstance(_raw_to_add, dict):
        # Dict format: flatten emails from all event type keys
        to_add = []
        for _emails in _raw_to_add.values():
            if _emails:
                to_add.extend(_emails)
        to_add = list(dict.fromkeys(to_add))
    else:
        to_add = list(_raw_to_add)
    merged_notifications = list(dict.fromkeys(base_notifications + to_add))

    # When a schedule will be created, notifications go to the schedule/job
    # level — keep pipeline-level notifications empty so they are not duplicated.
    cron_expr_preview, _ = _extract_cron_timezone(pipeline_config, pipeline_name)
    pipeline_notifications = [] if cron_expr_preview else merged_notifications

    desired_continuous = pipeline_effective_continuous(pipeline_config)
    notification_types = normalize_email_notification_types(
        pipeline_config.get("notification_type") or ["start", "failure", "success"]
    )

    if pipeline_config.get("serverless", True):
        result = create_dlt_pipeline_serverless(
            dltshr_workspace_url=workspace_url,
            pipeline_name=pipeline_name,
            target_catalog_name=target_catalog,
            target_schema_name=target_schema,
            configuration=configuration,
            notifications_list=pipeline_notifications,
            tags=pipeline_config.get("tags", {}),
            serverless=True,
            continuous=False,
            notification_types=notification_types,
        )
    else:
        result = create_dlt_pipeline_cluster(
            dltshr_workspace_url=workspace_url,
            pipeline_name=pipeline_name,
            target_catalog_name=target_catalog,
            target_schema_name=target_schema,
            configuration=configuration,
            notifications_list=pipeline_notifications,
            tags=pipeline_config.get("tags", {}),
            cluster_config=pipeline_config.get("cluster_config"),
            notification_types=notification_types,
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
            _exists_sched = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=existing_pipeline_id)
            if _exists_sched:
                _exists_notif = _collect_schedule_notification_structured(_exists_sched)
            else:
                _exists_notif = _build_pipeline_notification_structured(merged_notifications, notification_types)
            db_entry = {
                "action": "already_exists",
                "share_name": share_name,
                "pipeline_name": pipeline_name,
                "databricks_pipeline_id": existing_pipeline_id,
                "source_table": source_asset,
                "target_table": f"{target_catalog}.{target_schema}.{target_asset}",
                "scd_type": pipeline_config.get("scd_type", "2"),
                "key_columns": pipeline_config.get("key_columns", ""),
                "schedule_type": "CRON" if cron_expr else "CONTINUOUS",
                "cron_expression": cron_expr,
                "timezone": tz,
                "serverless": pipeline_config.get("serverless", True),
                "deferred_continuous": False,
                "cluster_config": _sanitize_cluster_config(pipeline_config.get("cluster_config")),
                "tags": pipeline_config.get("tags"),
                "notification_emails": _exists_notif,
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
            email_notifications=merged_notifications,
            tags=pipeline_config.get("tags", {}),
            description=pipeline_config.get("description"),
            notification_type=notification_types,
        )
        if isinstance(schedule_result, str):
            if "already exists" in schedule_result.lower():
                logger.info(
                    "Schedule %s already exists for %s, updating cron/timezone",
                    job_name,
                    pipeline_name,
                )
                schedules_after = list_schedules(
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

        # Apply schedule-level notifications with the user's chosen types
        # (create_schedule_for_pipeline only sets on_failure/on_success by default)
        if merged_notifications and notification_types:
            sched_list = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
            if sched_list:
                _sched_job_id = sched_list[0]["job_id"]
                add_notif_result = add_schedule_notifications(
                    dltshr_workspace_url=workspace_url,
                    job_id=str(_sched_job_id),
                    email_notifications=merged_notifications,
                    email_notification_type=notification_types,
                )
                if isinstance(add_notif_result, str):
                    logger.warning(f"Failed to add schedule notifications for {pipeline_name}: {add_notif_result}")

    # Build structured notification snapshot for DB after all Databricks operations.
    if cron_expr:
        _create_sched_list = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
        if _create_sched_list:
            create_notif_struct = _collect_schedule_notification_structured(_create_sched_list)
        else:
            create_notif_struct = _build_pipeline_notification_structured(merged_notifications, notification_types)
    else:
        create_notif_struct = _build_pipeline_notification_structured(merged_notifications, notification_types)

    pipeline_id_db = uuid4()
    # DB schedule_type is CRON | CONTINUOUS | PAUSED | DELETED — not a compute label.
    # Serverless vs cluster is the ``serverless`` column.
    if desired_continuous:
        actual_schedule_type = "CONTINUOUS"
    else:
        actual_schedule_type = "CRON" if cron_expr else "CONTINUOUS"

    db_entry = {
        "action": "created",
        "pipeline_id": pipeline_id_db,
        "share_name": share_name,
        "pipeline_name": pipeline_name,
        "databricks_pipeline_id": pipeline_id,
        "source_table": source_asset,
        "target_table": f"{target_catalog}.{target_schema}.{target_asset}",
        "scd_type": pipeline_config.get("scd_type", "2"),
        "key_columns": pipeline_config.get("key_columns", ""),
        "schedule_type": actual_schedule_type,
        "cron_expression": cron_expr,
        "timezone": timezone,
        "serverless": pipeline_config.get("serverless", True),
        "continuous": False,
        "deferred_continuous": desired_continuous,
        "cluster_config": _sanitize_cluster_config(pipeline_config.get("cluster_config")),
        "tags": pipeline_config.get("tags", {}),
        "notification_emails": create_notif_struct,
        # Survives persist_pipelines_to_db rewriting action to unchanged; Step 7 must refresh.
        "requires_initial_refresh": True,
    }

    return pipeline_id, db_entry


def _workflow_pipeline_db_entry_ids(
    workflow_pipeline_id: Optional[UUID],
    databricks_pipeline_id: str,
) -> Dict[str, Any]:
    """Keys for share-pack ``db_entry`` persistence: domain UUID vs Databricks id."""
    out: Dict[str, Any] = {"databricks_pipeline_id": str(databricks_pipeline_id)}
    if workflow_pipeline_id is not None:
        out["pipeline_id"] = workflow_pipeline_id
    return out


async def _resolve_workflow_pipeline_id_for_share_pack(
    pipeline_repo: PipelineRepository,
    share_name: str,
    pipeline_name: str,
    databricks_pipeline_id: str,
) -> Optional[UUID]:
    """Resolve the domain ``pipeline_id`` UUID for a share-pack UPDATE (SCD2 business key)."""
    by_dbrx = await pipeline_repo.list_by_databricks_pipeline_id(str(databricks_pipeline_id))
    if not by_dbrx:
        return None
    share_pipelines = await pipeline_repo.list_by_share_name(share_name)
    share_pids = {p["pipeline_id"] for p in share_pipelines}
    pname_l = (pipeline_name or "").lower()
    for row in by_dbrx:
        if row["pipeline_id"] not in share_pids:
            continue
        if (row.get("pipeline_name") or "").lower() == pname_l:
            return row["pipeline_id"]
    for row in by_dbrx:
        if row["pipeline_id"] in share_pids:
            return row["pipeline_id"]
    return None


async def _update_pipeline_and_schedule(
    workspace_url: str,
    pipeline_name: str,
    pipeline_id: str,
    pipeline_config: Dict[str, Any],
    share_config: Dict[str, Any],
    share_name: str,
    created_resources: Dict[str, List],
    pipeline_repo: Optional[PipelineRepository] = None,
    workflow_pipeline_id: Optional[UUID] = None,
    pipeline_compute_migration_warnings: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Update existing pipeline configuration and schedule; return db_entry for deferred DB write.

    Args:
        pipeline_id: Databricks pipeline id (SDK ``existing.pipeline_id``), not the workflow UUID.
        workflow_pipeline_id: Domain SCD2 key for ``persist_pipelines_to_db`` when known.
        pipeline_compute_migration_warnings: Optional list for user-visible schedule/pause warnings.
    """
    existing = get_pipeline_by_name(
        dltshr_workspace_url=workspace_url,
        pipeline_name=pipeline_name,
    )
    if not existing or not existing.spec:
        raise RuntimeError(f"Pipeline {pipeline_name} has no spec")

    did_sharepack_cluster_to_serverless_continuous = False

    existing_config = dict(existing.spec.configuration) if existing.spec.configuration else {}
    existing_source = existing_config.get("pipelines.source_table")
    new_source = pipeline_config.get("source_asset")
    if new_source and existing_source and new_source != existing_source:
        raise ValueError(
            f"Cannot change source_asset for pipeline '{pipeline_name}'. "
            f"Current: '{existing_source}', requested: '{new_source}'. "
            "source_asset is immutable after creation. "
            "Delete the pipeline and recreate it to change the source asset."
        )

    existing_scd_type = existing_config.get("pipelines.scd_type")
    new_scd_type = pipeline_config.get("scd_type")
    if new_scd_type and existing_scd_type and str(new_scd_type) != str(existing_scd_type):
        raise ValueError(
            f"Cannot change scd_type for pipeline '{pipeline_name}'. "
            f"Current: '{existing_scd_type}', requested: '{new_scd_type}'. "
            "scd_type is immutable after creation. "
            "Delete the pipeline and recreate it to change the SCD type."
        )

    existing_target = existing_config.get("pipelines.target_table", "")
    existing_keys = existing_config.get("pipelines.keys", "")
    new_target = pipeline_config.get("target_asset") or (existing_source.split(".")[-1] if existing_source else "")
    new_keys = pipeline_config.get("key_columns") or existing_keys

    needs_refresh = False
    if new_target and existing_target and new_target != existing_target:
        logger.info(
            f"Pipeline '{pipeline_name}': target_asset changed "
            f"('{existing_target}' → '{new_target}') — will trigger full refresh after update."
        )
        needs_refresh = True
    if new_keys and existing_keys and new_keys != existing_keys:
        logger.info(
            f"Pipeline '{pipeline_name}': key_columns changed "
            f"('{existing_keys}' → '{new_keys}') — will trigger full refresh after update."
        )
        needs_refresh = True

    if pipeline_config.get("full_refresh", False) and not needs_refresh:
        logger.info(
            f"Pipeline '{pipeline_name}': full_refresh=true requested by user — "
            "will trigger full refresh after update."
        )
        needs_refresh = True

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

    _ensure_pipeline_catalog_and_schema(workspace_url, pipeline_name, pipeline_config, share_config)

    libraries = existing.spec.libraries if existing.spec else None

    # ── Notifications strategy ──────────────────────────────────────────────
    # When a schedule exists or will be created, notifications go to the
    # schedule/job level only (on_start, on_failure, on_success).
    # Pipeline-level notifications (on-update-failure etc.) are used only
    # when there is NO schedule.
    #
    # When a schedule is about to be DELETED (continuous=True or
    # schedule.action=remove), the existing schedule-level emails must be
    # migrated to the pipeline before the job is removed.
    #
    # Priority:
    #   notification       → replaces existing recipients entirely
    #   notification_to_add → appends to existing recipients (append-only merge)
    #   notification_to_remove → subtracts from the effective list
    notifications_list = pipeline_config.get("notification", [])
    _raw_notif_to_add = pipeline_config.get("notification_to_add") or []
    if isinstance(_raw_notif_to_add, dict):
        notification_to_add = []
        for _emails in _raw_notif_to_add.values():
            if _emails:
                notification_to_add.extend(_emails)
        notification_to_add = list(dict.fromkeys(notification_to_add))
    else:
        notification_to_add = list(_raw_notif_to_add)
    notification_types = normalize_email_notification_types(
        pipeline_config.get("notification_type") or ["start", "failure", "success"]
    )
    notification_to_remove = pipeline_config.get("notification_to_remove")

    cron_expr, timezone = _extract_cron_timezone(pipeline_config, pipeline_name)
    has_schedule = bool(cron_expr)

    desired_continuous = pipeline_effective_continuous(pipeline_config)
    raw_schedule = pipeline_config.get("schedule")
    schedule_being_removed = desired_continuous or (
        isinstance(raw_schedule, dict) and str(raw_schedule.get("action") or "").strip().lower() == "remove"
    )
    yaml_explicit_pause = (
        isinstance(raw_schedule, dict) and str(raw_schedule.get("action") or "").strip().lower() == "pause"
    )
    initial_pipeline_schedules = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
    initial_paused = _list_schedules_paused(initial_pipeline_schedules)
    activating_from_pause = has_schedule and not schedule_being_removed and not yaml_explicit_pause and initial_paused
    effective_notification_emails: list[str] = []
    structured_notifications_for_db: Optional[Dict[str, List[str]]] = None

    existing_continuous = getattr(existing.spec, "continuous", False) or False
    switching_from_continuous = existing_continuous and not desired_continuous

    # When switching from continuous and no schedule in YAML, try to recover
    # the last known schedule from DB history.
    if switching_from_continuous and not has_schedule:
        recovered_cron, recovered_tz = await _recover_schedule_from_db(pipeline_name, pipeline_repo)
        if recovered_cron:
            cron_expr = recovered_cron
            timezone = recovered_tz or "UTC"
            has_schedule = True
            logger.info(
                f"Pipeline '{pipeline_name}': recovered schedule from DB history "
                f"(cron='{cron_expr}', timezone='{timezone}') for continuous → scheduled switch"
            )
        else:
            raise ValueError(
                f"Pipeline '{pipeline_name}' is switching from continuous mode to scheduled, "
                f"but no schedule was provided in the YAML and no previous schedule was found "
                f"in the database history. Please include a 'schedule' block with cron and "
                f"timezone in your next upload for this pipeline."
            )

    switching_from_continuous_to_scheduled = switching_from_continuous and has_schedule
    pipeline_emails_for_schedule: list[str] = []

    if switching_from_continuous_to_scheduled:
        # Migrating continuous → scheduled: structured pipeline + DB recovery, then YAML deltas.
        _pipe_struct_c2s = pipeline_notifications_from_get_spec(
            existing.spec.notifications if existing and existing.spec else None
        )
        if not _flatten_structured_notification_emails(_pipe_struct_c2s):
            db_emails_c2s = await _recover_notifications_from_db(pipeline_name, pipeline_repo)
            if db_emails_c2s:
                _pipe_struct_c2s = merge_notification_add(
                    {k: list(_pipe_struct_c2s.get(k) or []) for k in NOTIFICATION_STRUCTURED_KEYS},
                    db_emails_c2s,
                    list(notification_types),
                )
                logger.info(
                    f"Pipeline '{pipeline_name}': recovered {len(db_emails_c2s)} notification "
                    f"email(s) from DB for continuous → scheduled migration"
                )
        _pipe_struct_c2s = _apply_yaml_notification_deltas_to_structured(
            _pipe_struct_c2s,
            notifications_list=notifications_list,
            notification_to_add=pipeline_config.get("notification_to_add"),
            notification_to_remove=notification_to_remove,
            notification_types=notification_types,
        )
        pipeline_emails_for_schedule = _flatten_structured_notification_emails(_pipe_struct_c2s)
        logger.info(
            f"Pipeline '{pipeline_name}': migrating {len(pipeline_emails_for_schedule)} "
            f"pipeline email(s) to schedule (continuous → structured): {pipeline_emails_for_schedule}"
        )
        notifications = []
    elif has_schedule and not schedule_being_removed and not yaml_explicit_pause:
        # Steady CRON: alerts must live on the Jobs schedule only. Clearing DLT pipeline
        # notifications avoids duplicates after schedule remove/reinstate (emails were
        # migrated onto the pipeline). Schedule recipients are rebuilt from YAML + DB seed.
        # Skip this when YAML requests schedule.action=pause (merge+mirror path instead).
        notifications = []
        logger.info(
            f"Pipeline '{pipeline_name}': steady scheduled mode — clearing DLT pipeline "
            "notifications (alerts live on schedule job only; DB seeds omitted YAML lists)"
        )
    else:
        from databricks.sdk.service.pipelines import Notifications

        if schedule_being_removed or yaml_explicit_pause:
            pre_delete_schedules = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
            sched_struct_rm = collect_schedule_notification_structured(pre_delete_schedules)
            pipe_struct_rm = pipeline_notifications_from_get_spec(
                existing.spec.notifications if existing and existing.spec else None
            )
            merged_rm = union_notification_structured(pipe_struct_rm, sched_struct_rm)
            if not _flatten_structured_notification_emails(merged_rm):
                db_emails_rm = await _recover_notifications_from_db(pipeline_name, pipeline_repo)
                if db_emails_rm:
                    merged_rm = merge_notification_add(
                        {k: list(merged_rm.get(k) or []) for k in NOTIFICATION_STRUCTURED_KEYS},
                        db_emails_rm,
                        list(notification_types),
                    )
                    logger.info(
                        f"Pipeline '{pipeline_name}': recovered {len(db_emails_rm)} notification "
                        f"email(s) from DB before schedule removal"
                    )
            merged_rm = _apply_yaml_notification_deltas_to_structured(
                merged_rm,
                notifications_list=notifications_list,
                notification_to_add=pipeline_config.get("notification_to_add"),
                notification_to_remove=notification_to_remove,
                notification_types=notification_types,
            )
            structured_notifications_for_db = merged_rm
            _mig_flat = _flatten_structured_notification_emails(merged_rm)
            if _mig_flat:
                logger.info(
                    f"Pipeline '{pipeline_name}': structured migrate to pipeline before schedule removal "
                    f"({_mig_flat})"
                )
            notifications = structured_dict_to_pipeline_notifications(merged_rm)
            effective_notification_emails = _flatten_structured_notification_emails(merged_rm)
        else:
            existing_recipients: list[str] = []
            if existing.spec and getattr(existing.spec, "notifications", None):
                for n in existing.spec.notifications:
                    existing_recipients.extend(getattr(n, "email_recipients", None) or [])

            if not existing_recipients:
                db_emails = await _recover_notifications_from_db(pipeline_name, pipeline_repo)
                if db_emails:
                    existing_recipients = db_emails
                    logger.info(
                        f"Pipeline '{pipeline_name}': recovered {len(db_emails)} notification "
                        f"email(s) from DB (Databricks pipeline had none)"
                    )

            if notifications_list:
                effective_recipients = list(dict.fromkeys(existing_recipients + notifications_list))
            else:
                effective_recipients = list(dict.fromkeys(existing_recipients))

            if notification_to_add:
                effective_recipients = list(dict.fromkeys(effective_recipients + notification_to_add))

            if notification_to_remove and effective_recipients:
                emails_to_drop: set[str] = set()
                if isinstance(notification_to_remove, dict):
                    for emails in notification_to_remove.values():
                        emails_to_drop.update(emails or [])
                elif isinstance(notification_to_remove, list):
                    emails_to_drop.update(notification_to_remove)
                remove_lower = {e.lower() for e in emails_to_drop}
                effective_recipients = [e for e in effective_recipients if e.lower() not in remove_lower]

            if effective_recipients:
                notifications = [
                    Notifications(
                        email_recipients=effective_recipients,
                        alerts=_build_pipeline_alerts(notification_types),
                    )
                ]
            else:
                notifications = (
                    existing.spec.notifications
                    if existing.spec and getattr(existing.spec, "notifications", None)
                    else None
                )
            effective_notification_emails = list(effective_recipients)

    # ── Tag migration between schedule and pipeline on mode switches ────
    # Mirrors notification migration: schedule takes priority when present.
    # Tags must NEVER be lost during mode switches — recover from DB if needed.
    tags_from_yaml = pipeline_config.get("tags")
    existing_pipeline_tags = _extract_tags_from_spec(existing.spec) or {}

    # Fallback: recover tags from DB if Databricks pipeline has none
    if not existing_pipeline_tags:
        db_tags = await _recover_tags_from_db(pipeline_name, pipeline_repo)
        if db_tags:
            existing_pipeline_tags = db_tags
            logger.info(
                f"Pipeline '{pipeline_name}': recovered {len(db_tags)} tag(s) "
                f"from DB (Databricks pipeline had none)"
            )

    tags_key_explicit = "tags" in pipeline_config

    if (schedule_being_removed or yaml_explicit_pause) and not switching_from_continuous_to_scheduled:
        # Scheduled/cluster → Continuous OR schedule.action=remove OR schedule.action=pause:
        # Collect schedule job tags before deletion/pause and merge into pipeline.
        _pre_del_schedules = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
        schedule_tags: dict = {}
        if _pre_del_schedules:
            schedule_tags = _pre_del_schedules[0].get("tags") or {}
        merged = {**existing_pipeline_tags, **schedule_tags}
        if tags_key_explicit and isinstance(tags_from_yaml, dict):
            if len(tags_from_yaml) == 0:
                effective_tags = {}
            else:
                merged.update(dict(tags_from_yaml))
                effective_tags = merged if merged else existing_pipeline_tags
        elif tags_key_explicit and tags_from_yaml is not None and not isinstance(tags_from_yaml, dict):
            effective_tags = merged if merged else existing_pipeline_tags
        else:
            effective_tags = merged if merged else existing_pipeline_tags
        if schedule_tags:
            logger.info(
                f"Pipeline '{pipeline_name}': migrating {len(schedule_tags)} schedule tag(s) "
                f"to pipeline (schedule being removed): {schedule_tags}"
            )
    elif switching_from_continuous_to_scheduled:
        # Continuous → Scheduled: migrate pipeline tags to new schedule.
        merged = dict(existing_pipeline_tags)
        if tags_key_explicit and isinstance(tags_from_yaml, dict):
            if len(tags_from_yaml) == 0:
                effective_tags = {}
            else:
                merged.update(dict(tags_from_yaml))
                effective_tags = merged if merged else existing_pipeline_tags
        elif tags_key_explicit and tags_from_yaml is not None and not isinstance(tags_from_yaml, dict):
            effective_tags = merged if merged else existing_pipeline_tags
        else:
            effective_tags = merged if merged else existing_pipeline_tags
        logger.info(
            f"Pipeline '{pipeline_name}': migrating {len(existing_pipeline_tags)} pipeline tag(s) "
            f"to schedule (continuous → scheduled): {existing_pipeline_tags}"
        )
    elif tags_key_explicit:
        if isinstance(tags_from_yaml, dict) and len(tags_from_yaml) == 0:
            effective_tags = {}
        elif isinstance(tags_from_yaml, dict):
            effective_tags = {**existing_pipeline_tags, **dict(tags_from_yaml)}
        else:
            effective_tags = dict(existing_pipeline_tags)
    else:
        effective_tags = existing_pipeline_tags
        if (
            not effective_tags
            and pipeline_repo is not None
            and has_schedule
            and not schedule_being_removed
            and not desired_continuous
            and not yaml_explicit_pause
        ):
            _reinstate_tags = await _recover_tags_from_db(pipeline_name, pipeline_repo)
            if _reinstate_tags:
                effective_tags = dict(_reinstate_tags)
                logger.info(
                    f"Pipeline '{pipeline_name}': reinstate scheduled mode — recovered "
                    f"{len(effective_tags)} tag(s) from workflow DB (YAML omitted tags)"
                )

    desired_serverless = pipeline_config.get("serverless")
    existing_serverless = getattr(existing.spec, "serverless", None)
    if desired_serverless is not None and desired_serverless != existing_serverless:
        direction = "cluster -> serverless" if desired_serverless else "serverless -> cluster"
        logger.info(
            f"Switching compute for {pipeline_name}: {direction} "
            f"(serverless: {existing_serverless} -> {desired_serverless})",
        )

    desired_cluster_config = pipeline_config.get("cluster_config") if desired_serverless is False else None

    # When a cron schedule exists (steady scheduled, not deferring to continuous
    # flip, not removing schedule), tags stay on the schedule only — clear pipeline tags.
    # Continuous→scheduled: tags migrate to the schedule; pipeline tags cleared.
    steady_scheduled = (
        has_schedule and not schedule_being_removed and not desired_continuous and not yaml_explicit_pause
    )
    if switching_from_continuous_to_scheduled:
        pipeline_level_tags: Dict[str, str] = {}
    elif steady_scheduled:
        pipeline_level_tags = {}
    else:
        pipeline_level_tags = effective_tags

    existing_is_serverless = bool(getattr(existing.spec, "serverless", False))
    cluster_to_continuous_migrate = bool(desired_continuous and not existing_is_serverless)
    if cluster_to_continuous_migrate:
        did_sharepack_cluster_to_serverless_continuous = True
        logger.info(
            f"Pipeline '{pipeline_name}': cluster compute → serverless then continuous "
            "(share pack requested continuous on a cluster-based pipeline).",
        )
        result = update_pipeline_target_configuration(
            dltshr_workspace_url=workspace_url,
            pipeline_id=pipeline_id,
            pipeline_name=pipeline_name,
            configuration=configuration,
            catalog=ext_catalog,
            target=ext_schema,
            libraries=libraries,
            notifications=notifications,
            tags=pipeline_level_tags,
            serverless=True,
            cluster_config=None,
            continuous=False,
        )
        if isinstance(result, str):
            raise RuntimeError(f"Failed to update pipeline {pipeline_name}: {result}")
        cont_result = update_pipeline_continuous(
            dltshr_workspace_url=workspace_url,
            pipeline_name=pipeline_name,
            continuous=True,
        )
        if isinstance(cont_result, str):
            raise RuntimeError(f"Failed to update continuous mode for {pipeline_name}: {cont_result}")
    else:
        result = update_pipeline_target_configuration(
            dltshr_workspace_url=workspace_url,
            pipeline_id=pipeline_id,
            pipeline_name=pipeline_name,
            configuration=configuration,
            catalog=ext_catalog,
            target=ext_schema,
            libraries=libraries,
            notifications=notifications,
            tags=pipeline_level_tags,
            serverless=desired_serverless,
            cluster_config=desired_cluster_config,
        )
        if isinstance(result, str):
            raise RuntimeError(f"Failed to update pipeline {pipeline_name}: {result}")

        if desired_continuous != existing_continuous:
            logger.info(
                f"Updating continuous mode for {pipeline_name}: {existing_continuous} -> {desired_continuous}",
            )
            cont_result = update_pipeline_continuous(
                dltshr_workspace_url=workspace_url,
                pipeline_name=pipeline_name,
                continuous=desired_continuous,
            )
            if isinstance(cont_result, str):
                raise RuntimeError(f"Failed to update continuous mode for {pipeline_name}: {cont_result}")

    created_resources["pipelines"].append(f"{pipeline_name} (updated)")

    # ── Continuous mode: implicitly remove any existing schedules ─────────
    if desired_continuous:
        existing_schedules = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
        if existing_schedules:
            logger.info(
                f"Pipeline '{pipeline_name}' is now continuous — "
                f"removing {len(existing_schedules)} existing schedule(s)"
            )
            del_result = delete_schedule_for_pipeline(
                dltshr_workspace_url=workspace_url,
                pipeline_id=pipeline_id,
            )
            if isinstance(del_result, str) and "error" in del_result.lower():
                raise RuntimeError(f"Failed to remove schedules for continuous pipeline {pipeline_name}: {del_result}")
            created_resources.setdefault("schedules", []).append(f"{pipeline_name} (removed — continuous)")
            logger.success(f"Removed schedules for continuous pipeline '{pipeline_name}'")

        source_asset = _resolve_source_asset(pipeline_config, pipeline_name)
        target_asset = pipeline_config.get("target_asset") or source_asset.split(".")[-1]

        # Re-read the Databricks pipeline after update to capture the actual
        # live state of tags and notifications.  The update may not have
        # explicitly included tags/notifications (e.g. serverless=None skips
        # the tags parameter), so Databricks preserves whatever was already
        # set.  Use the live Databricks state as the BASE, then overlay the
        # computed effective_tags on top (schedule-migrated values and YAML
        # overrides always win).  For notifications, only backfill from
        # Databricks when nothing was computed (to avoid re-adding emails
        # that were explicitly removed by notification_to_remove).
        _post_update = get_pipeline_by_name(
            dltshr_workspace_url=workspace_url,
            pipeline_name=pipeline_name,
        )
        if _post_update and _post_update.spec:
            _live_tags = _extract_tags_from_spec(_post_update.spec) or {}
            if _live_tags or effective_tags:
                effective_tags = {**_live_tags, **effective_tags}

            if structured_notifications_for_db is None and not effective_notification_emails:
                _live_recipients: list[str] = []
                if getattr(_post_update.spec, "notifications", None):
                    for _n in _post_update.spec.notifications:
                        _live_recipients.extend(getattr(_n, "email_recipients", None) or [])
                if _live_recipients:
                    effective_notification_emails = list(dict.fromkeys(_live_recipients))

        if structured_notifications_for_db is not None:
            continuous_notif_struct = notification_list_for_pipeline_db(
                {k: list(structured_notifications_for_db.get(k) or []) for k in NOTIFICATION_STRUCTURED_KEYS}
            )
        else:
            continuous_notif_struct = _build_pipeline_notification_structured(
                effective_notification_emails, notification_types
            )

        row: Dict[str, Any] = {
            "action": "updated",
            "share_name": share_name,
            "pipeline_name": pipeline_name,
            "databricks_job_id": "",
            "source_table": source_asset,
            "target_table": f"{ext_catalog}.{ext_schema}.{target_asset}",
            "scd_type": pipeline_config.get("scd_type", "2"),
            "key_columns": pipeline_config.get("key_columns", ""),
            "schedule_type": "CONTINUOUS",
            "cron_expression": "",
            "timezone": "UTC",
            "serverless": (
                True if did_sharepack_cluster_to_serverless_continuous else pipeline_config.get("serverless", True)
            ),
            "continuous": True,
            "deferred_continuous": False,
            "cluster_config": (
                None
                if did_sharepack_cluster_to_serverless_continuous
                else _sanitize_cluster_config(pipeline_config.get("cluster_config"))
            ),
            "tags": effective_tags,
            "notification_emails": continuous_notif_struct,
            "needs_refresh": needs_refresh,
        }
        row.update(_workflow_pipeline_db_entry_ids(workflow_pipeline_id, pipeline_id))
        if did_sharepack_cluster_to_serverless_continuous:
            row["change_reason_override"] = CONTINUOUS_CLUSTER_TO_SERVERLESS_CHANGE_REASON
            row["compute_migration_user_warning"] = completion_warning_cluster_to_serverless_continuous(
                pipeline_name,
                share_name,
            )
        return row

    # ── Explicit schedule pause: schedule={action: pause} ───────────────────
    if isinstance(raw_schedule, dict) and str(raw_schedule.get("action") or "").strip().lower() == "pause":
        pause_schedules = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
        kept_cron, kept_tz = _cron_timezone_from_schedule_jobs(pause_schedules)
        if not kept_cron and pipeline_repo is not None:
            db_cron, db_tz = await _recover_schedule_from_db(pipeline_name, pipeline_repo)
            if db_cron:
                kept_cron, kept_tz = db_cron, db_tz

        source_asset = _resolve_source_asset(pipeline_config, pipeline_name)
        target_asset = pipeline_config.get("target_asset") or source_asset.split(".")[-1]

        if not pause_schedules:
            warn_msg = (
                f"Pipeline '{pipeline_name}': schedule.action=pause requested but no Databricks schedule "
                "job exists for this pipeline. schedule_type set to NO_SCHEDULE in the database; "
                "cron/timezone retained from prior state when available."
            )
            logger.warning(warn_msg)
            if pipeline_compute_migration_warnings is not None:
                pipeline_compute_migration_warnings.append(warn_msg)

            _post_pause_empty = get_pipeline_by_name(
                dltshr_workspace_url=workspace_url,
                pipeline_name=pipeline_name,
            )
            if _post_pause_empty and _post_pause_empty.spec:
                _live_tags_pe = _extract_tags_from_spec(_post_pause_empty.spec) or {}
                if _live_tags_pe or effective_tags:
                    effective_tags = {**_live_tags_pe, **effective_tags}
                if structured_notifications_for_db is None and not effective_notification_emails:
                    _lr_pe: list[str] = []
                    if getattr(_post_pause_empty.spec, "notifications", None):
                        for _n in _post_pause_empty.spec.notifications:
                            _lr_pe.extend(getattr(_n, "email_recipients", None) or [])
                    if _lr_pe:
                        effective_notification_emails = list(dict.fromkeys(_lr_pe))

            if structured_notifications_for_db is not None:
                pause_notif_struct = notification_list_for_pipeline_db(
                    {k: list(structured_notifications_for_db.get(k) or []) for k in NOTIFICATION_STRUCTURED_KEYS}
                )
            else:
                pause_notif_struct = _build_pipeline_notification_structured(
                    effective_notification_emails, notification_types
                )

            row_pause_empty: Dict[str, Any] = {
                "action": "updated",
                "share_name": share_name,
                "pipeline_name": pipeline_name,
                "databricks_job_id": "",
                "source_table": source_asset,
                "target_table": f"{ext_catalog}.{ext_schema}.{target_asset}",
                "scd_type": pipeline_config.get("scd_type", "2"),
                "key_columns": pipeline_config.get("key_columns", ""),
                "schedule_type": ScheduleType.NO_SCHEDULE.value,
                "cron_expression": kept_cron,
                "timezone": kept_tz or "UTC",
                "serverless": pipeline_config.get("serverless", True),
                "continuous": False,
                "deferred_continuous": False,
                "cluster_config": _sanitize_cluster_config(pipeline_config.get("cluster_config")),
                "tags": effective_tags,
                "notification_emails": pause_notif_struct,
                "needs_refresh": needs_refresh,
            }
            row_pause_empty.update(_workflow_pipeline_db_entry_ids(workflow_pipeline_id, pipeline_id))
            return row_pause_empty

        pause_job_id = str(pause_schedules[0].get("job_id") or "")
        _mirror_struct: Dict[str, List[str]] = (
            {k: list(structured_notifications_for_db.get(k) or []) for k in NOTIFICATION_STRUCTURED_KEYS}
            if structured_notifications_for_db is not None
            else _collect_schedule_notification_structured(pause_schedules)
        )
        try:
            _tag_mirror = update_schedule_tags(
                dltshr_workspace_url=workspace_url,
                job_id=pause_job_id,
                tags=dict(effective_tags or {}),
            )
            if isinstance(_tag_mirror, str) and "error" in _tag_mirror.lower():
                logger.warning(f"Pipeline '{pipeline_name}': pause — schedule tag mirror: {_tag_mirror}")
        except Exception as _tm_exc:
            logger.warning(f"Pipeline '{pipeline_name}': pause — schedule tag mirror failed: {_tm_exc}")
        _mirror_structured_notifications_to_schedule(
            dltshr_workspace_url=workspace_url,
            job_id=pause_job_id,
            desired_struct=_mirror_struct,
            current_schedules=pause_schedules,
            pipeline_name=pipeline_name,
        )
        pause_res = pause_schedule(
            dltshr_workspace_url=workspace_url,
            job_id=pause_job_id,
            paused=True,
        )
        if isinstance(pause_res, str):
            raise RuntimeError(f"Failed to pause schedule for {pipeline_name}: {pause_res}")
        created_resources.setdefault("schedules", []).append(f"{pipeline_name} (paused)")
        logger.success(f"Paused schedule for pipeline '{pipeline_name}' (schedule.action=pause)")

        post_pause = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
        kept_cron, kept_tz = _cron_timezone_from_schedule_jobs(post_pause)
        if not kept_cron:
            kept_cron, kept_tz = _cron_timezone_from_schedule_jobs(pause_schedules)
        if not kept_cron and pipeline_repo is not None:
            db_cron, db_tz = await _recover_schedule_from_db(pipeline_name, pipeline_repo)
            if db_cron:
                kept_cron, kept_tz = db_cron, db_tz

        if post_pause:
            pause_notif_live = _collect_schedule_notification_structured(post_pause)
        else:
            pause_notif_live = _collect_schedule_notification_structured(pause_schedules)

        _post_pause = get_pipeline_by_name(
            dltshr_workspace_url=workspace_url,
            pipeline_name=pipeline_name,
        )
        if _post_pause and _post_pause.spec:
            _live_tags_p = _extract_tags_from_spec(_post_pause.spec) or {}
            if _live_tags_p or effective_tags:
                effective_tags = {**_live_tags_p, **effective_tags}

        row_pause: Dict[str, Any] = {
            "action": "updated",
            "share_name": share_name,
            "pipeline_name": pipeline_name,
            "databricks_job_id": pause_job_id,
            "source_table": source_asset,
            "target_table": f"{ext_catalog}.{ext_schema}.{target_asset}",
            "scd_type": pipeline_config.get("scd_type", "2"),
            "key_columns": pipeline_config.get("key_columns", ""),
            "schedule_type": ScheduleType.PAUSED.value,
            "cron_expression": kept_cron,
            "timezone": kept_tz or "UTC",
            "serverless": pipeline_config.get("serverless", True),
            "continuous": False,
            "deferred_continuous": False,
            "cluster_config": _sanitize_cluster_config(pipeline_config.get("cluster_config")),
            "tags": effective_tags,
            "notification_emails": pause_notif_live,
            "needs_refresh": needs_refresh,
        }
        row_pause.update(_workflow_pipeline_db_entry_ids(workflow_pipeline_id, pipeline_id))
        return row_pause

    # ── Explicit schedule removal: schedule={action: remove} ────────────────
    if isinstance(raw_schedule, dict) and str(raw_schedule.get("action") or "").strip().lower() == "remove":
        existing_schedules = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
        kept_cron, kept_tz = _cron_timezone_from_schedule_jobs(existing_schedules)
        if not kept_cron and pipeline_repo is not None:
            db_cron, db_tz = await _recover_schedule_from_db(pipeline_name, pipeline_repo)
            if db_cron:
                kept_cron, kept_tz = db_cron, db_tz

        last_job_id_before_delete = ""
        if existing_schedules:
            last_job_id_before_delete = str(existing_schedules[0].get("job_id") or "")
            logger.info(
                f"Pipeline '{pipeline_name}': removing {len(existing_schedules)} schedule(s) "
                "(schedule.action=remove)"
            )
            del_result = delete_schedule_for_pipeline(
                dltshr_workspace_url=workspace_url,
                pipeline_id=pipeline_id,
            )
            if isinstance(del_result, str) and "error" in del_result.lower():
                raise RuntimeError(f"Failed to remove schedules for {pipeline_name}: {del_result}")
            created_resources.setdefault("schedules", []).append(f"{pipeline_name} (removed)")
            logger.success(f"Removed schedules for pipeline '{pipeline_name}'")
        else:
            logger.info(f"Pipeline '{pipeline_name}': no schedules to remove")

        source_asset = _resolve_source_asset(pipeline_config, pipeline_name)
        target_asset = pipeline_config.get("target_asset") or source_asset.split(".")[-1]

        # Re-read the Databricks pipeline after update to capture the actual
        # live state of tags and notifications (same rationale as the
        # continuous path above).
        _post_update_sr = get_pipeline_by_name(
            dltshr_workspace_url=workspace_url,
            pipeline_name=pipeline_name,
        )
        if _post_update_sr and _post_update_sr.spec:
            _live_tags_sr = _extract_tags_from_spec(_post_update_sr.spec) or {}
            if _live_tags_sr or effective_tags:
                effective_tags = {**_live_tags_sr, **effective_tags}

            if structured_notifications_for_db is None and not effective_notification_emails:
                _live_recip_sr: list[str] = []
                if getattr(_post_update_sr.spec, "notifications", None):
                    for _n in _post_update_sr.spec.notifications:
                        _live_recip_sr.extend(getattr(_n, "email_recipients", None) or [])
                if _live_recip_sr:
                    effective_notification_emails = list(dict.fromkeys(_live_recip_sr))

        if structured_notifications_for_db is not None:
            sched_remove_notif_struct = notification_list_for_pipeline_db(
                {k: list(structured_notifications_for_db.get(k) or []) for k in NOTIFICATION_STRUCTURED_KEYS}
            )
        else:
            sched_remove_notif_struct = _build_pipeline_notification_structured(
                effective_notification_emails, notification_types
            )

        row = {
            "action": "updated",
            "share_name": share_name,
            "pipeline_name": pipeline_name,
            "databricks_job_id": last_job_id_before_delete,
            "source_table": source_asset,
            "target_table": f"{ext_catalog}.{ext_schema}.{target_asset}",
            "scd_type": pipeline_config.get("scd_type", "2"),
            "key_columns": pipeline_config.get("key_columns", ""),
            "schedule_type": ScheduleType.DELETED.value,
            "cron_expression": kept_cron,
            "timezone": kept_tz or "UTC",
            "serverless": pipeline_config.get("serverless", True),
            "continuous": False,
            "deferred_continuous": False,
            "cluster_config": _sanitize_cluster_config(pipeline_config.get("cluster_config")),
            "tags": effective_tags,
            "notification_emails": sched_remove_notif_struct,
            "needs_refresh": needs_refresh,
        }
        row.update(_workflow_pipeline_db_entry_ids(workflow_pipeline_id, pipeline_id))
        return row

    # ── Schedule management ──────────────────────────────────────────────────
    schedules = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)

    if activating_from_pause and schedules:
        _activation_job_id = str(schedules[0].get("job_id") or "")
        if _activation_job_id:
            _unpause_res = pause_schedule(
                dltshr_workspace_url=workspace_url,
                job_id=_activation_job_id,
                paused=False,
            )
            if isinstance(_unpause_res, str):
                raise RuntimeError(
                    f"Failed to unpause schedule for {pipeline_name} (activation via cron in YAML): {_unpause_res}"
                )
            logger.info(
                f"Pipeline '{pipeline_name}': schedule was PAUSED — unpaused for activation (cron+timezone in YAML)"
            )
        schedules = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)

    schedule_job_id = None

    # Build effective email list for the schedule, seeded from pipeline
    # emails when migrating continuous → scheduled. Append-only: merge.
    if notifications_list and pipeline_emails_for_schedule:
        _sched_base = list(dict.fromkeys(pipeline_emails_for_schedule + notifications_list))
    elif notifications_list:
        _sched_base = list(dict.fromkeys(notifications_list))
    elif pipeline_emails_for_schedule:
        _sched_base = list(dict.fromkeys(pipeline_emails_for_schedule))
    else:
        _sched_base = []

    if "notification" not in pipeline_config and pipeline_repo is not None:
        _db_sched_emails = await _recover_notifications_from_db(pipeline_name, pipeline_repo)
        if _db_sched_emails:
            _before_ct = len(_sched_base)
            _sched_base = list(dict.fromkeys(_sched_base + _db_sched_emails))
            logger.info(
                f"Pipeline '{pipeline_name}': merged {len(_db_sched_emails)} notification email(s) "
                f"from workflow DB into schedule recipients (YAML omitted 'notification'; "
                f"base {_before_ct} -> {len(_sched_base)} address(es))"
            )

    if notification_to_add:
        _sched_base = list(dict.fromkeys(_sched_base + notification_to_add))
    _sched_create_emails = _sched_base

    # Share-pack UPDATE may omit schedule:; still target the live Jobs schedule for
    # notification add/remove when Databricks already has a job for this pipeline.
    if not cron_expr and schedules:
        schedule_job_id = str(schedules[0]["job_id"])

    if cron_expr:
        if not schedules:
            job_name = f"{pipeline_name}_schedule"
            # Description fallback: user-provided > pipeline spec name > None
            sched_description = pipeline_config.get("description")
            if not sched_description and existing.spec and getattr(existing.spec, "name", None):
                sched_description = existing.spec.name

            create_result = create_schedule_for_pipeline(
                dltshr_workspace_url=workspace_url,
                job_name=job_name,
                pipeline_id=pipeline_id,
                cron_expression=cron_expr,
                time_zone=timezone,
                paused=False,
                email_notifications=_sched_create_emails,
                tags=effective_tags or {},
                description=sched_description,
                notification_type=notification_types,
            )
            if isinstance(create_result, str) and "already exists" in create_result.lower():
                logger.info(
                    "Schedule %s already exists for %s, updating cron/timezone",
                    job_name,
                    pipeline_name,
                )
                schedules = list_schedules(
                    dltshr_workspace_url=workspace_url,
                    pipeline_id=pipeline_id,
                )
                if schedules:
                    schedule_job_id = schedules[0]["job_id"]
                    cron_result = update_schedule_for_pipeline(
                        dltshr_workspace_url=workspace_url,
                        job_id=schedule_job_id,
                        cron_expression=cron_expr,
                    )
                    if isinstance(cron_result, str) and "error" in cron_result.lower():
                        raise RuntimeError(f"Failed to update schedule cron for {pipeline_name}: {cron_result}")
                    tz_result = update_timezone_for_schedule(
                        dltshr_workspace_url=workspace_url,
                        job_id=schedule_job_id,
                        time_zone=timezone,
                    )
                    if isinstance(tz_result, str) and "error" in tz_result.lower():
                        raise RuntimeError(f"Failed to update schedule timezone for {pipeline_name}: {tz_result}")
            elif isinstance(create_result, str) and "error" in create_result.lower():
                raise RuntimeError(f"Failed to create schedule for {pipeline_name}: {create_result}")
            else:
                # Newly created schedule — retrieve its job_id for notification updates
                schedules = list_schedules(
                    dltshr_workspace_url=workspace_url,
                    pipeline_id=pipeline_id,
                )
                if schedules:
                    schedule_job_id = schedules[0]["job_id"]
            created_resources.setdefault("schedules", []).append(f"{pipeline_name} (schedule created)")
        else:
            schedule_job_id = schedules[0]["job_id"]
            cron_result = update_schedule_for_pipeline(
                dltshr_workspace_url=workspace_url,
                job_id=schedule_job_id,
                cron_expression=cron_expr,
            )
            if isinstance(cron_result, str) and "error" in cron_result.lower():
                raise RuntimeError(f"Failed to update schedule cron for {pipeline_name}: {cron_result}")
            tz_result = update_timezone_for_schedule(
                dltshr_workspace_url=workspace_url,
                job_id=schedule_job_id,
                time_zone=timezone,
            )
            if isinstance(tz_result, str) and "error" in tz_result.lower():
                raise RuntimeError(f"Failed to update schedule timezone for {pipeline_name}: {tz_result}")
            created_resources.setdefault("schedules", []).append(f"{pipeline_name} (schedule updated)")

    # ── Schedule-level tag updates ───────────────────────────────────────────
    # Tags are append-only: merge YAML tags on top of existing schedule tags.
    # Also preserve existing schedule tags when no YAML tags are provided.
    if schedule_job_id:
        existing_sched_tags: dict = {}
        if schedules:
            existing_sched_tags = schedules[0].get("tags") or {}
        merged_sched_tags = {**existing_sched_tags, **(effective_tags or {})}
        if merged_sched_tags:
            tag_result = update_schedule_tags(
                dltshr_workspace_url=workspace_url,
                job_id=schedule_job_id,
                tags=merged_sched_tags,
            )
            if isinstance(tag_result, str) and "error" in tag_result.lower():
                logger.warning(f"Failed to update schedule tags for {pipeline_name}: {tag_result}")
            else:
                logger.info(f"Pipeline '{pipeline_name}': schedule tags updated to {merged_sched_tags}")
            effective_tags = merged_sched_tags

    # ── Schedule-level notifications (add / remove) ──────────────────────────
    schedule_notif_emails = list(_sched_create_emails)
    if schedule_job_id:
        if schedule_notif_emails and notification_types:
            add_result = add_schedule_notifications(
                dltshr_workspace_url=workspace_url,
                job_id=str(schedule_job_id),
                email_notifications=schedule_notif_emails,
                email_notification_type=notification_types,
            )
            if isinstance(add_result, str):
                logger.warning(f"Failed to add schedule notifications for {pipeline_name}: {add_result}")
            else:
                logger.info(f"Updated schedule notifications for {pipeline_name}: {notification_types}")

        if notification_to_remove:
            for notif_key, emails in notification_to_remove.items():
                if not emails:
                    continue
                rm_result = remove_schedule_notifications(
                    dltshr_workspace_url=workspace_url,
                    job_id=str(schedule_job_id),
                    email_notifications=emails,
                    email_notification_type=normalize_email_notification_types([str(notif_key)]),
                )
                if isinstance(rm_result, str):
                    logger.warning(f"Failed to remove {notif_key} notifications for {pipeline_name}: {rm_result}")
                else:
                    logger.info(f"Removed {notif_key} notifications from {pipeline_name}: {emails}")

    # Prune DLT pipeline alerts for on_success/on_failure only (on_start is schedule-only),
    # only when the pipeline currently has DLT notifications and the structured lists change.
    if notification_to_remove and schedule_job_id:
        _dlt_types = ("on_success", "on_failure")
        try:
            _live_pl = get_pipeline_by_name(
                dltshr_workspace_url=workspace_url,
                pipeline_name=pipeline_name,
            )
            _live_notifs = (
                _live_pl.spec.notifications
                if _live_pl and _live_pl.spec and getattr(_live_pl.spec, "notifications", None)
                else None
            )
            if _live_notifs:
                _before_pl = pipeline_notifications_from_get_spec(_live_notifs)
                if (_before_pl.get("on_success") or []) or (_before_pl.get("on_failure") or []):
                    _after_pl = dict(_before_pl)
                    for _rm_key, _rm_emails in notification_to_remove.items():
                        if not _rm_emails:
                            continue
                        _canon_types = normalize_email_notification_types([str(_rm_key)])
                        _applicable = [t for t in _canon_types if t in _dlt_types]
                        if _applicable:
                            _after_pl = merge_notification_remove(_after_pl, list(_rm_emails), _applicable)
                    _same_dlt = (_after_pl.get("on_success") or []) == (_before_pl.get("on_success") or []) and (
                        (_after_pl.get("on_failure") or []) == (_before_pl.get("on_failure") or [])
                    )
                    if not _same_dlt:
                        _new_alerts = structured_dict_to_pipeline_notifications(_after_pl)
                        _pr = update_pipeline_notifications(
                            dltshr_workspace_url=workspace_url,
                            pipeline_name=pipeline_name,
                            notifications=_new_alerts,
                        )
                        if isinstance(_pr, str):
                            logger.warning(f"Pipeline '{pipeline_name}': could not prune DLT notifications: {_pr}")
                        else:
                            logger.info(
                                f"Pipeline '{pipeline_name}': pruned DLT notifications after schedule removals"
                            )
        except Exception as _prune_exc:
            logger.warning(
                f"Pipeline '{pipeline_name}': exception pruning DLT notifications after schedule removes: "
                f"{_prune_exc}"
            )

    # ── Build accurate notification struct for the DB entry ─────────────────
    # Priority: if a schedule exists (job_id obtained), re-read its actual
    # notification state from Databricks (ground truth after add/remove).
    # Otherwise fall back to pipeline-level effective_notification_emails
    # which already incorporates notification_to_add / notification_to_remove.
    if schedule_job_id:
        post_schedules = list_schedules(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
        if post_schedules:
            actual_notif_struct = _collect_schedule_notification_structured(post_schedules)
        else:
            actual_notif_struct = _build_pipeline_notification_structured(
                effective_notification_emails, notification_types
            )
    elif schedules:
        actual_notif_struct = _collect_schedule_notification_structured(schedules)
    else:
        actual_notif_struct = _build_pipeline_notification_structured(
            effective_notification_emails, notification_types
        )

    source_asset = _resolve_source_asset(pipeline_config, pipeline_name)
    target_asset = pipeline_config.get("target_asset") or source_asset.split(".")[-1]

    if cron_expr:
        effective_schedule_type = "CRON"
        effective_cron = cron_expr
        effective_tz = timezone
    elif desired_continuous:
        effective_schedule_type = "CONTINUOUS"
        effective_cron = ""
        effective_tz = "UTC"
    elif schedules:
        _existing_cs = schedules[0].get("cron_schedule") or {}
        effective_cron = _existing_cs.get("cron_expression", "")
        effective_tz = _existing_cs.get("timezone", "UTC")
        if _list_schedules_paused(schedules):
            effective_schedule_type = ScheduleType.PAUSED.value
        else:
            effective_schedule_type = "CRON"
    else:
        effective_schedule_type = "NONE"
        effective_cron = ""
        effective_tz = "UTC"

    db_entry: Dict[str, Any] = {
        "action": "updated",
        "share_name": share_name,
        "pipeline_name": pipeline_name,
        "source_table": source_asset,
        "target_table": f"{ext_catalog}.{ext_schema}.{target_asset}",
        "scd_type": pipeline_config.get("scd_type", "2"),
        "key_columns": pipeline_config.get("key_columns", ""),
        "schedule_type": effective_schedule_type,
        "cron_expression": effective_cron,
        "timezone": effective_tz,
        "serverless": pipeline_config.get("serverless", True),
        "continuous": pipeline_effective_continuous(pipeline_config),
        "deferred_continuous": False,
        "cluster_config": _sanitize_cluster_config(pipeline_config.get("cluster_config")),
        "tags": effective_tags,
        "notification_emails": actual_notif_struct,
        "needs_refresh": needs_refresh,
    }
    db_entry.update(_workflow_pipeline_db_entry_ids(workflow_pipeline_id, pipeline_id))
    if schedule_job_id:
        db_entry["databricks_job_id"] = str(schedule_job_id)
    elif schedules:
        db_entry["databricks_job_id"] = str(schedules[0].get("job_id", ""))

    return db_entry


async def ensure_pipelines(
    workspace_url: str,
    shares_config: List[Dict[str, Any]],
    rollback_list: List[Tuple[str, ...]],
    db_entries: List[Dict[str, Any]],
    created_resources: Optional[Dict[str, List]] = None,
    pipeline_repo: Optional[PipelineRepository] = None,
    pipeline_compute_migration_warnings: Optional[List[str]] = None,
) -> None:
    """Ensure all pipelines exist with desired config and schedules (strategy-agnostic).

    Databricks operations only — no DB writes. Populates mutable rollback_list and db_entries.
    On failure, raises without rollback — the orchestrator handles all rollback.

    Cross-share guard: If a pipeline already exists in Databricks AND is
    associated with another share in the DB, new creation is blocked.  The
    user must reference the existing pipeline via ``reuse: true`` instead.

    Raises:
        Exception: On first pipeline create/update failure (orchestrator handles rollback).
    """
    if created_resources is None:
        created_resources = {"pipelines": [], "schedules": []}

    # Two-pass ordering: process non-reuse pipelines first (create/update in
    # Databricks), then reuse pipelines second (read post-update state).
    # This guarantees reuse pipelines always see the latest Databricks state
    # regardless of YAML declaration order.
    _work_items: list[tuple[dict, dict]] = []
    for share_config in shares_config:
        for pipeline_config in share_config.get("pipelines") or []:
            if isinstance(pipeline_config, dict):
                _work_items.append((share_config, pipeline_config))

    _non_reuse = [w for w in _work_items if not w[1].get("reuse", False)]
    _reuse_items = [w for w in _work_items if w[1].get("reuse", False)]

    for share_config, pipeline_config in _non_reuse + _reuse_items:
        share_name = share_config.get("name", "")
        pipeline_name = pipeline_config.get("name_prefix") or pipeline_config.get("name")
        if not pipeline_name:
            continue
        pipeline_name = str(pipeline_name).strip()

        # Skip pipelines whose assets are being removed in this same request;
        # delete_pipelines_for_removed_assets handles their cleanup separately.
        _remove_sources = set(share_config.get("share_assets_to_remove") or [])
        _remove_targets = set(share_config.get("target_assets_to_remove") or [])
        _pipe_source = str(pipeline_config.get("source_asset") or "").strip()
        _pipe_target = str(pipeline_config.get("target_asset") or "").strip()
        _delta_meta = share_config.get("delta_share") or {}
        _ext_cat = str(pipeline_config.get("ext_catalog_name") or _delta_meta.get("ext_catalog_name") or "").strip()
        _ext_sch = str(pipeline_config.get("ext_schema_name") or _delta_meta.get("ext_schema_name") or "").strip()
        _full_target = f"{_ext_cat}.{_ext_sch}.{_pipe_target}" if _pipe_target and _ext_cat and _ext_sch else ""
        if _pipe_source and _pipe_source in _remove_sources:
            logger.info(f"Skipping pipeline '{pipeline_name}': source_asset in share_assets_to_remove")
            continue
        if _full_target and _full_target in _remove_targets:
            logger.info(f"Skipping pipeline '{pipeline_name}': target in target_assets_to_remove")
            continue

        logger.info(f"Ensuring pipeline: {pipeline_name}")

        existing = get_pipeline_by_name(
            dltshr_workspace_url=workspace_url,
            pipeline_name=pipeline_name,
        )

        # ── Cross-share reuse guard ──────────────────────────────────
        if existing is not None and pipeline_repo is not None:
            is_reuse = pipeline_config.get("reuse", False)
            try:
                db_records = await pipeline_repo.list_by_databricks_pipeline_id(
                    existing.pipeline_id,
                    include_deleted=False,
                )
                this_share_pipelines = await pipeline_repo.list_by_share_name(share_name)
                this_share_pids = {r.get("databricks_pipeline_id") for r in this_share_pipelines}

                belongs_to_other_share = db_records and existing.pipeline_id not in this_share_pids

                if belongs_to_other_share and not is_reuse:
                    _owner_details: list[str] = []
                    _owner_source = ""
                    for _rec in db_records:
                        _rn = _rec.get("pipeline_name", "?")
                        _rs = _rec.get("source_table", "?")
                        _rt = _rec.get("target_table", "?")
                        _owner_details.append(f"  - {_rn} (source={_rs}, target={_rt})")
                        if not _owner_source:
                            _owner_source = _rs
                    _details_str = "\n".join(_owner_details)
                    raise ValueError(
                        f"Pipeline '{pipeline_name}' already exists in Databricks "
                        f"(pipeline_id={existing.pipeline_id}) and is tracked by "
                        f"{len(db_records)} other DB record(s):\n{_details_str}\n\n"
                        f"Creating a duplicate pipeline is not allowed.\n\n"
                        f"To attach this existing pipeline to share '{share_name}', "
                        f"use 'reuse: true' in the pipeline config:\n\n"
                        f"  pipelines:\n"
                        f"    - name_prefix: {pipeline_name}\n"
                        f"      reuse: true\n"
                        f"      source_asset: {_owner_source or '<source_asset_3tier>'}\n"
                    )

                if belongs_to_other_share and is_reuse:
                    _reuse_forbidden_keys = {
                        "schedule",
                        "notification",
                        "notification_to_add",
                        "notification_to_remove",
                        "notification_type",
                        "tags",
                        "cluster_config",
                        "serverless",
                        "continuous",
                        "full_refresh",
                    }
                    _REUSE_DEFAULTS: Dict[str, Any] = {
                        "schedule": None,
                        "notification": [],
                        "notification_to_add": None,
                        "notification_to_remove": None,
                        "notification_type": ["on_start", "on_failure", "on_success"],
                        "tags": {},
                        "cluster_config": None,
                        "serverless": True,
                        "continuous": False,
                        "full_refresh": False,
                    }
                    overrides_found = [
                        k
                        for k in _reuse_forbidden_keys
                        if k in pipeline_config
                        and pipeline_config[k] is not None
                        and (
                            _reuse_notification_type_is_non_default(pipeline_config[k], _REUSE_DEFAULTS.get(k))
                            if k == "notification_type"
                            else pipeline_config[k] != _REUSE_DEFAULTS.get(k)
                        )
                    ]
                    if overrides_found:
                        raise ValueError(
                            f"Pipeline '{pipeline_name}' with 'reuse: true' must not "
                            f"include modifying fields. The following fields are not "
                            f"allowed in a reuse config: {', '.join(sorted(overrides_found))}.\n\n"
                            f"'reuse: true' attaches the existing pipeline as-is. "
                            f"To modify schedule, notifications, compute type, etc., "
                            f"submit a separate UPDATE YAML after the reuse is provisioned."
                        )
            except ValueError:
                raise
            except Exception as guard_err:
                logger.debug(
                    f"Cross-share reuse guard check failed for '{pipeline_name}': {guard_err}. "
                    "Proceeding with update."
                )

        if existing is None:
            if pipeline_config.get("reuse", False):
                raise ValueError(
                    f"Pipeline '{pipeline_name}' has 'reuse: true' but does not exist in Databricks. "
                    f"Remove 'reuse: true' and provide full pipeline configuration to create it."
                )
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
            _append_pipeline_db_entry(db_entries, db_entry, pipeline_compute_migration_warnings)
        elif pipeline_config.get("reuse", False):
            # ── Reuse path: read ALL fields from Databricks (post-update) ──
            pipeline_id = existing.pipeline_id
            spec = existing.spec
            existing_config = dict(spec.configuration) if spec and spec.configuration else {}
            source_asset = pipeline_config.get("source_asset") or existing_config.get("pipelines.source_table", "")
            target_asset = pipeline_config.get("target_asset") or existing_config.get("pipelines.target_table", "")
            ext_catalog = spec.catalog if spec else ""
            ext_schema = spec.target if spec else ""
            if target_asset and ext_catalog and ext_schema:
                full_target = f"{ext_catalog}.{ext_schema}.{target_asset}"
            else:
                full_target = ""

            schedules = list_schedules(
                dltshr_workspace_url=workspace_url,
                pipeline_id=pipeline_id,
            )
            sched_job_id = schedules[0]["job_id"] if schedules else ""
            cron_expr = ""
            tz = "UTC"
            if schedules and schedules[0].get("cron_schedule"):
                cs = schedules[0]["cron_schedule"]
                cron_expr = cs.get("cron_expression", "")
                tz = cs.get("timezone", "UTC")

            reuse_pipeline_id = uuid4()
            template_row: Optional[Dict[str, Any]] = None
            if pipeline_repo is not None:
                try:
                    _siblings = await pipeline_repo.list_by_databricks_pipeline_id(
                        pipeline_id,
                        include_deleted=False,
                    )
                    if _siblings:
                        # First row (repo orders by pipeline_name). Typical: one owner share per Databricks id.
                        template_row = _siblings[0]
                except Exception as _tpl_exc:
                    logger.debug(f"Pipeline '{pipeline_name}': reuse sibling template lookup failed: {_tpl_exc}")

            if template_row is not None:
                db_entry = _reuse_db_entry_from_sibling_row(
                    template_row=template_row,
                    reuse_pipeline_id=reuse_pipeline_id,
                    share_name=share_name,
                    pipeline_name=pipeline_name,
                    databricks_pipeline_id=pipeline_id,
                    existing=existing,
                    schedules=schedules,
                    ext_catalog=ext_catalog,
                    ext_schema=ext_schema,
                    fallback_source_table=source_asset,
                    fallback_target_table=full_target,
                )
            else:
                existing_serverless = getattr(spec, "serverless", True) if spec else True
                existing_continuous = getattr(spec, "continuous", False) if spec else False
                if schedules:
                    reuse_notif_struct = _collect_schedule_notification_structured(schedules)
                else:
                    _pipeline_emails: List[str] = []
                    if spec and getattr(spec, "notifications", None):
                        for _n in spec.notifications:
                            _pipeline_emails.extend(getattr(_n, "email_recipients", None) or [])
                    _pipeline_emails = list(dict.fromkeys(_pipeline_emails))
                    reuse_notif_struct = _build_pipeline_notification_structured(_pipeline_emails)

                existing_tags = _reuse_snapshot_tags_from_get_and_schedule(existing, schedules)
                existing_cluster_config = _extract_cluster_config_from_spec(spec)

                db_entry = {
                    "action": "created",
                    "pipeline_id": reuse_pipeline_id,
                    "share_name": share_name,
                    "pipeline_name": pipeline_name,
                    "databricks_pipeline_id": pipeline_id,
                    "databricks_job_id": str(sched_job_id) if sched_job_id else "",
                    "source_table": source_asset,
                    "target_table": full_target,
                    "ext_catalog_name": ext_catalog,
                    "ext_schema_name": ext_schema,
                    "scd_type": existing_config.get("pipelines.scd_type", "2"),
                    "key_columns": existing_config.get("pipelines.keys", ""),
                    "schedule_type": "CONTINUOUS" if existing_continuous else ("CRON" if cron_expr else "NONE"),
                    "cron_expression": cron_expr,
                    "timezone": tz,
                    "serverless": existing_serverless,
                    "continuous": existing_continuous,
                    "deferred_continuous": False,
                    "cluster_config": _sanitize_cluster_config(existing_cluster_config),
                    "tags": existing_tags,
                    "notification_emails": reuse_notif_struct,
                }
            _append_pipeline_db_entry(db_entries, db_entry, pipeline_compute_migration_warnings)
            logger.success(
                f"Pipeline '{pipeline_name}': reused existing Databricks pipeline "
                f"(pipeline_id={pipeline_id}) for share '{share_name}'. "
                "No Databricks changes made — DB record created for cross-share linkage."
            )
        else:
            pipeline_id = existing.pipeline_id

            # ── Share-ownership guard: block updates to pipelines not
            #    associated with the current share ──────────────────────
            if pipeline_repo is not None:
                try:
                    _this_share_records = await pipeline_repo.list_by_share_name(share_name)
                    _this_share_dbrx_ids = {r.get("databricks_pipeline_id") for r in _this_share_records}
                    if pipeline_id not in _this_share_dbrx_ids:
                        _all_records = await pipeline_repo.list_by_databricks_pipeline_id(
                            pipeline_id,
                            include_deleted=False,
                        )
                        if _all_records:
                            _owner_shares = sorted({r.get("share_name", "?") for r in _all_records})
                            raise ValueError(
                                f"Pipeline '{pipeline_name}' (pipeline_id={pipeline_id}) "
                                f"belongs to share(s): {', '.join(_owner_shares)}. "
                                f"It is NOT associated with share '{share_name}'. "
                                f"Updates are only allowed for pipelines that belong to the "
                                f"target share.\n\n"
                                f"If you want to attach this pipeline to '{share_name}', "
                                f"use 'reuse: true' first, then submit a separate UPDATE "
                                f"YAML to modify its configuration."
                            )
                except ValueError:
                    raise
                except Exception as _ownership_err:
                    logger.debug(
                        f"Share-ownership guard check failed for '{pipeline_name}': "
                        f"{_ownership_err}. Proceeding with update."
                    )

            spec = existing.spec
            prev_config = copy.deepcopy(dict(spec.configuration)) if spec and spec.configuration else {}
            prev_catalog = spec.catalog if spec else None
            prev_target = spec.target if spec else None
            prev_libraries = copy.deepcopy(spec.libraries) if spec and spec.libraries else None
            prev_notifications = (
                copy.deepcopy(spec.notifications) if spec and getattr(spec, "notifications", None) else None
            )
            prev_tags = _extract_tags_from_spec(spec)
            prev_serverless = getattr(spec, "serverless", None) if spec else None
            prev_continuous = getattr(spec, "continuous", False) or False
            schedules = list_schedules(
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
                    prev_continuous,
                )
            )
            workflow_pl_id: Optional[UUID] = None
            if pipeline_repo is not None:
                workflow_pl_id = await _resolve_workflow_pipeline_id_for_share_pack(
                    pipeline_repo,
                    share_name,
                    pipeline_name,
                    pipeline_id,
                )
            db_entry = await _update_pipeline_and_schedule(
                workspace_url=workspace_url,
                pipeline_name=pipeline_name,
                pipeline_id=pipeline_id,
                pipeline_config=pipeline_config,
                share_config=share_config,
                share_name=share_name,
                created_resources=created_resources,
                pipeline_repo=pipeline_repo,
                workflow_pipeline_id=workflow_pl_id,
                pipeline_compute_migration_warnings=pipeline_compute_migration_warnings,
            )
            _append_pipeline_db_entry(db_entries, db_entry, pipeline_compute_migration_warnings)


def _target_assets_normalized_set(target_assets: Optional[List[str]]) -> Set[str]:
    """Lowercase stripped target FQNs for Phase 0/1 pipeline matching."""
    return {(t or "").strip().lower() for t in (target_assets or []) if (t or "").strip()}


def _yaml_pipeline_row_target_lower(
    pc: Dict[str, Any],
    ast: str,
    al: str,
    ext_catalog_global: str,
    ext_schema_global: str,
) -> str:
    """Single-row lowercase target FQN, or \"\" if the row does not apply."""
    src = (pc.get("source_asset") or "").strip()
    if not src or src.lower() != al:
        return ""
    ext_cat = (pc.get("ext_catalog_name") or ext_catalog_global or "").strip()
    ext_sch = (pc.get("ext_schema_name") or ext_schema_global or "").strip()
    if not ext_cat or not ext_sch:
        return ""
    table_name = (pc.get("target_asset") or "").strip() or ast.split(".")[-1].strip()
    return f"{ext_cat}.{ext_sch}.{table_name}".lower()


def _expected_target_tables_from_yaml_pipelines_for_source(
    source_asset: str,
    yaml_pipelines: List[Dict[str, Any]],
    ext_catalog_global: str,
    ext_schema_global: str,
) -> Set[str]:
    """Lowercase ``target_table`` FQNs from YAML ``pipelines`` rows that match ``source_asset``."""
    out: Set[str] = set()
    ast = source_asset.strip()
    al = ast.lower()
    if not al or not yaml_pipelines:
        return out
    for pc in yaml_pipelines:
        if not isinstance(pc, dict):
            continue
        t = _yaml_pipeline_row_target_lower(pc, ast, al, ext_catalog_global, ext_schema_global)
        if t:
            out.add(t)
    return out


def _apply_yaml_narrow_pipeline_matches(
    rows: List[Dict[str, Any]],
    asset: str,
    yaml_pipelines: Optional[List[Dict[str, Any]]],
    ext_cat_g: str,
    ext_sch_g: str,
) -> List[Dict[str, Any]]:
    """Filter pipeline rows to YAML-derived ``target_table`` FQNs when derivation succeeds."""
    if not (yaml_pipelines and ext_cat_g and ext_sch_g):
        return rows
    y_targets = _expected_target_tables_from_yaml_pipelines_for_source(asset, yaml_pipelines, ext_cat_g, ext_sch_g)
    if not y_targets:
        return rows
    return [p for p in rows if (p.get("target_table") or "").strip().lower() in y_targets]


def _narrow_pipeline_source_matches_with_yaml_or_raise(
    source_matches: List[Dict[str, Any]],
    asset: str,
    share_name: str,
    yaml_pipelines: Optional[List[Dict[str, Any]]],
    ext_cat_g: str,
    ext_sch_g: str,
) -> List[Dict[str, Any]]:
    """Narrow to YAML-derived targets when multiple pipeline rows share one source, else raise."""
    if len(source_matches) <= 1:
        return source_matches
    narrowed = _apply_yaml_narrow_pipeline_matches(list(source_matches), asset, yaml_pipelines, ext_cat_g, ext_sch_g)
    nlen = len(narrowed)
    if nlen <= 1:
        return narrowed
    target_details = [
        f"  - pipeline '{r.get('pipeline_name', '?')}' → target_table '{r.get('target_table', '?')}'" for r in narrowed
    ]
    raise ValueError(
        f"Cannot remove source asset '{asset}' from share '{share_name}': "
        f"{nlen} pipelines use this source with different targets.\n\n" + "\n".join(target_details) + "\n\n"
        "To remove a specific pipeline, use 'target_assets_to_remove' with the 3-tier target name, "
        "or keep a single matching pipeline entry under ``pipelines:`` for this source."
    )


async def delete_pipelines_for_removed_assets(
    workspace_url: str,
    share_name: str,
    removed_assets: List[str],
    pipeline_repo: Optional[PipelineRepository] = None,
    ext_catalog_name: Optional[str] = None,
    ext_schema_name: Optional[str] = None,
    share_repo: Optional[Any] = None,
    target_assets: Optional[List[str]] = None,
    yaml_pipelines: Optional[List[Dict[str, Any]]] = None,
    *,
    uc_ctx: Optional[UcTargetDeleteRunContext] = None,
) -> List[str]:
    """Delete pipelines for removed share assets (target match, then source, optional Databricks)."""
    if not removed_assets and not target_assets:
        return []

    deleted: List[str] = []
    already_deleted_db_ids: set = set()
    assets_not_in_db: List[str] = list(removed_assets) if removed_assets else []
    target_norm_set = _target_assets_normalized_set(target_assets)
    ext_cat_g = (ext_catalog_name or "").strip()
    ext_sch_g = (ext_schema_name or "").strip()

    db_pipelines: List[Dict[str, Any]] = []
    if pipeline_repo is not None:
        try:
            db_pipelines = await pipeline_repo.list_by_share_name(share_name)
        except Exception as db_err:
            logger.warning(f"DB lookup for pipelines failed, will use Databricks fallback: {db_err}")
            db_pipelines = []

    # ── Phase 0: target_assets — strict target_table match ──────────────────
    for tgt_asset in target_assets or []:
        tgt_lower = tgt_asset.strip().lower()
        matches = [p for p in db_pipelines if (p.get("target_table") or "").strip().lower() == tgt_lower]
        if not matches:
            logger.warning(
                f"target_assets_to_remove: no DB pipeline record with "
                f"target_table='{tgt_asset}' in share '{share_name}' — skipping"
            )
            continue
        for row in matches:
            db_id = row.get("pipeline_id")
            if db_id in already_deleted_db_ids:
                continue
            dbrx_pipeline_id = row.get("databricks_pipeline_id")
            pipeline_name = row.get("pipeline_name") or dbrx_pipeline_id
            if not dbrx_pipeline_id:
                logger.warning(f"DB record for pipeline '{pipeline_name}' has no " "databricks_pipeline_id — skipping")
                continue
            logger.info(f"Found pipeline '{pipeline_name}' via target_table match " f"for target asset '{tgt_asset}'")
            await _delete_single_pipeline(
                workspace_url,
                dbrx_pipeline_id,
                pipeline_name,
                tgt_asset,
                deleted,
                pipeline_repo=pipeline_repo,
                current_pipeline_db_id=db_id,
                share_repo=share_repo,
                current_share_name=share_name,
                target_table=tgt_asset,
                uc_ctx=uc_ctx,
            )
            already_deleted_db_ids.add(db_id)

    # ── Phase 1: removed_assets — source_table match (DB-first) ─────────────
    if pipeline_repo is not None and removed_assets:
        assets_not_in_db = []
        for asset in removed_assets:
            asset_lower = asset.strip().lower()

            source_matches = [p for p in db_pipelines if (p.get("source_table") or "").strip().lower() == asset_lower]

            if not source_matches:
                # Fallback: maybe the user supplied a target name
                target_matches = [
                    p for p in db_pipelines if (p.get("target_table") or "").strip().lower() == asset_lower
                ]
                if target_matches:
                    logger.info(
                        f"Asset '{asset}' matched as target_table (not source). "
                        f"Pipeline: '{target_matches[0].get('pipeline_name', '?')}'."
                    )
                    source_matches = target_matches
                else:
                    logger.debug(
                        f"No DB record for source/target asset '{asset}' in share "
                        f"'{share_name}' — will try Databricks"
                    )
                    assets_not_in_db.append(asset)
                    continue

            if target_norm_set:
                source_matches = [
                    p for p in source_matches if (p.get("target_table") or "").strip().lower() in target_norm_set
                ]
            source_matches = [p for p in source_matches if p.get("pipeline_id") not in already_deleted_db_ids]
            if not source_matches:
                continue

            source_matches = _narrow_pipeline_source_matches_with_yaml_or_raise(
                source_matches, asset, share_name, yaml_pipelines, ext_cat_g, ext_sch_g
            )
            if not source_matches:
                continue

            logger.debug(f"Matched removed asset '{asset}' by source_table ({len(source_matches)} pipeline(s))")

            for row in source_matches:
                db_id = row.get("pipeline_id")
                if db_id in already_deleted_db_ids:
                    continue
                dbrx_pipeline_id = row.get("databricks_pipeline_id")
                pipeline_name = row.get("pipeline_name") or dbrx_pipeline_id
                if not dbrx_pipeline_id:
                    logger.warning(
                        f"DB record for pipeline '{pipeline_name}' has no " "databricks_pipeline_id — skipping"
                    )
                    continue

                logger.info(f"Found pipeline '{pipeline_name}' via DB for " f"removed source asset '{asset}'")
                _row_target = (row.get("target_table") or "").strip() or None
                await _delete_single_pipeline(
                    workspace_url,
                    dbrx_pipeline_id,
                    pipeline_name,
                    asset,
                    deleted,
                    pipeline_repo=pipeline_repo,
                    current_pipeline_db_id=db_id,
                    share_repo=share_repo,
                    current_share_name=share_name,
                    target_table=_row_target,
                    uc_ctx=uc_ctx,
                )
                already_deleted_db_ids.add(db_id)

    # ── Phase 2: Databricks API fallback (source assets not found in DB) ─────
    if assets_not_in_db:
        if not ext_catalog_name or not ext_schema_name:
            logger.warning(
                f"Cannot find pipelines for {len(assets_not_in_db)} removed "
                "asset(s) via Databricks API: delta_share.ext_catalog_name and "
                "ext_schema_name are required to safely scope the search "
                "to this share only."
            )
        else:
            logger.info(
                f"Databricks fallback: searching for pipelines for "
                f"{len(assets_not_in_db)} asset(s) not found in DB: "
                f"{assets_not_in_db}"
            )
            matched = find_pipelines_by_source_and_target(
                dltshr_workspace_url=workspace_url,
                source_tables=assets_not_in_db,
                ext_catalog_name=ext_catalog_name,
                ext_schema_name=ext_schema_name,
            )
            # Group Databricks matches by source for ambiguity detection
            _dbrx_src_groups: Dict[str, List] = {}
            for pipeline in matched:
                src = (
                    ((pipeline.spec.configuration or {}).get("pipelines.source_table", "") if pipeline.spec else "")
                    .strip()
                    .lower()
                )
                _dbrx_src_groups.setdefault(src, []).append(pipeline)

            for src_key, pipelines_group in _dbrx_src_groups.items():
                if len(pipelines_group) > 1:
                    target_details = []
                    for p in pipelines_group:
                        _cat = (p.spec.catalog or "") if p.spec else ""
                        _sch = (p.spec.target or "") if p.spec else ""
                        target_details.append(f"  - pipeline '{p.name}' → target '{_cat}.{_sch}.*'")
                    raise ValueError(
                        f"Cannot remove source asset '{src_key}' from share "
                        f"'{share_name}': {len(pipelines_group)} pipelines in "
                        f"Databricks use this source with different targets.\n\n" + "\n".join(target_details) + "\n\n"
                        "To remove a specific pipeline, use "
                        "'target_assets_to_remove' with the 3-tier target name."
                    )
                for pipeline in pipelines_group:
                    dbrx_pipeline_id = pipeline.pipeline_id
                    pipeline_name = pipeline.name or dbrx_pipeline_id
                    source_table = (
                        (pipeline.spec.configuration or {}).get("pipelines.source_table", "unknown")
                        if pipeline.spec
                        else "unknown"
                    )
                    _p_spec = pipeline.spec
                    _p_cat = (_p_spec.catalog or "") if _p_spec else ""
                    _p_sch = (_p_spec.target or "") if _p_spec else ""
                    _p_tgt_name = (_p_spec.configuration or {}).get("pipelines.target_table", "") if _p_spec else ""
                    _p_full_target = (
                        f"{_p_cat}.{_p_sch}.{_p_tgt_name}" if (_p_cat and _p_sch and _p_tgt_name) else None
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
                        target_table=_p_full_target,
                        uc_ctx=uc_ctx,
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
    target_table: Optional[str] = None,
    *,
    uc_ctx: Optional[UcTargetDeleteRunContext] = None,
) -> None:
    """Delete schedule + pipeline for one pipeline; appends name to deleted on success.

    Cross-share protection: checks if any OTHER active DB record references the
    same databricks_pipeline_id.  If so, the Databricks pipeline is kept alive
    and only the current share's DB record is soft-deleted.  The target asset
    is still revoked from the Databricks share.

    Both paths (cross-share protected AND full delete) always soft-delete the
    DB record for the current share.

    Full Databricks path (after cross-share passes): stop schedules, revoke target
    from share, optional guarded UC table drop when ``uc_ctx`` is set, then delete
    the DLT pipeline.

    Args:
        target_table: Fully qualified target table name (ext_catalog.ext_schema.target).
            When provided, the target is revoked from the Databricks share.
    """

    # ── Pre-compute same-share target protection ────────────────────────────
    # Only skip revocation if another pipeline WITHIN THE SAME SHARE also
    # references this target_table.  Cross-share records are irrelevant
    # because revoke_data_object_from_share is share-scoped — revoking from
    # share A does not affect share B.
    _skip_revoke_target = False
    if target_table and pipeline_repo is not None and current_share_name:
        try:
            _tgt_records = await pipeline_repo.list_by_target_table(target_table, include_deleted=False)
            _same_share_other_tgt = [
                r
                for r in _tgt_records
                if r.get("pipeline_id") != current_pipeline_db_id and (r.get("share_name") or "") == current_share_name
            ]
            if _same_share_other_tgt:
                logger.info(
                    f"Target '{target_table}': {len(_same_share_other_tgt)} other pipeline(s) "
                    f"in SAME share '{current_share_name}' reference this target. "
                    f"Skipping Databricks share revocation."
                )
                _skip_revoke_target = True
        except Exception as _tgt_err:
            logger.debug(f"Cross-share target check failed: {_tgt_err}")

    def _revoke_target() -> None:
        """Revoke target_table from the Databricks share (best-effort).

        Uses the actual object type (TABLE vs VIEW) from the share to build the
        correct revoke payload.  A TABLE-typed REMOVE silently skips VIEWs.
        """
        if not target_table or not current_share_name:
            return
        if _skip_revoke_target:
            return
        try:
            from dbrx_api.workflow.orchestrator.share_flow import _classify_assets_for_revoke

            _revoke_objs = _classify_assets_for_revoke([target_table], current_share_name, workspace_url)
            revoke_data_object_from_share(
                dltshr_workspace_url=workspace_url,
                share_name=current_share_name,
                objects_to_revoke=_revoke_objs,
            )
            logger.info(f"Revoked target '{target_table}' from share '{current_share_name}'")
        except Exception as rev_err:
            err_msg = str(rev_err)
            if "RESOURCE_DOES_NOT_EXIST" in err_msg or "does not exist" in err_msg.lower():
                logger.debug(
                    f"Target '{target_table}' not found in share '{current_share_name}' "
                    "(may have been removed already)"
                )
            else:
                logger.warning(f"Failed to revoke target '{target_table}': {rev_err}")

    # ── Cross-share protection (databricks_pipeline_id-based) ────────────────
    if pipeline_repo is not None and pipeline_id:
        try:
            all_records = await pipeline_repo.list_by_databricks_pipeline_id(pipeline_id, include_deleted=False)
            other_share_records = [rec for rec in all_records if rec.get("pipeline_id") != current_pipeline_db_id]
            if other_share_records:
                logger.info(
                    f"Pipeline '{pipeline_name}': databricks_pipeline_id '{pipeline_id}' "
                    f"is referenced by {len(other_share_records)} other active DB record(s). "
                    "Keeping in Databricks (cross-share protection). "
                    "Soft-deleting DB record for this share only."
                )
                _revoke_target()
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

    _revoke_target()

    _exclude_pipe_uuid: Optional[UUID] = None
    if current_pipeline_db_id is not None:
        try:
            _exclude_pipe_uuid = (
                current_pipeline_db_id
                if isinstance(current_pipeline_db_id, UUID)
                else UUID(str(current_pipeline_db_id))
            )
        except (ValueError, TypeError):
            _exclude_pipe_uuid = None

    _tgt_norm = (target_table or "").strip()
    if uc_ctx is not None and _exclude_pipe_uuid is not None and _tgt_norm and len(_tgt_norm.split(".")) == 3:
        await delete_uc_target_table_if_allowed(
            workspace_url,
            _tgt_norm,
            exclude_pipeline_id=_exclude_pipe_uuid,
            exclude_job_id=None,
            ctx=uc_ctx,
        )

    try:
        result = delete_pipeline(dltshr_workspace_url=workspace_url, pipeline_id=pipeline_id)
        if isinstance(result, str):
            logger.warning(f"Pipeline delete warning for '{pipeline_name}': {result}")
        else:
            logger.success(f"Deleted pipeline '{pipeline_name}' (source_table={source_table})")
            deleted.append(pipeline_name)
            if uc_ctx is not None and pipeline_id:
                uc_ctx.deleted_databricks_pipeline_ids.add(str(pipeline_id))
    except Exception as e:
        logger.error(f"Failed to delete pipeline '{pipeline_name}': {e}")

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
                    _spec = pipeline.spec
                    _cat = (_spec.catalog or "") if _spec else ""
                    _sch = (_spec.target or "") if _spec else ""
                    _tgt_name = (_spec.configuration or {}).get("pipelines.target_table", "") if _spec else ""
                    _full_target = f"{_cat}.{_sch}.{_tgt_name}" if (_cat and _sch and _tgt_name) else ""
                    pipeline_db_entries.append(
                        {
                            "action": "updated",
                            "pipeline_name": p_name,
                            "pipeline_id": None,
                            "databricks_pipeline_id": pipeline.pipeline_id,
                            "share_name": share_name,
                            "source_table": src_tbl,
                            "target_table": _full_target,
                            "scd_type": "2",
                            "key_columns": "",
                            "schedule_type": "CRON",
                            "cron_expression": "",
                            "timezone": "UTC",
                            "serverless": bool(_spec.serverless) if _spec else False,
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


def _do_deferred_continuous_flip(
    entry: Dict[str, Any],
    workspace_url: str,
    failed_pipelines: List[Dict[str, Any]],
) -> None:
    """If *entry* was deferred for continuous mode, flip now.

    Called eagerly from the polling loop as soon as a pipeline's refresh
    is confirmed IDLE.
    """
    if not entry.get("deferred_continuous"):
        return

    p_name = entry["pipeline_name"]
    logger.info(f"Pipeline '{p_name}': refresh succeeded — flipping to continuous mode.")
    cont_result = update_pipeline_continuous(
        dltshr_workspace_url=workspace_url,
        pipeline_name=p_name,
        continuous=True,
    )
    if isinstance(cont_result, str):
        logger.warning(
            f"Pipeline '{p_name}': failed to flip to continuous mode — "
            f"leaving as serverless. Error: {cont_result}. "
            "User should fix the issue and resubmit with continuous: true."
        )
        entry["deferred_continuous"] = False
        failed_pipelines.append(
            {
                "pipeline_name": p_name,
                "share_name": entry.get("share_name", ""),
                "source_table": entry.get("source_table", ""),
                "target_table": entry.get("target_table", ""),
                "message": f"Continuous flip failed: {cont_result}",
                "failure_type": "continuous_flip",
            }
        )
    else:
        logger.success(f"Pipeline '{p_name}': successfully switched to continuous mode.")
        entry["continuous"] = True
        entry["schedule_type"] = "CONTINUOUS"
        entry["deferred_continuous"] = False
        # Drop Jobs schedule in Databricks after flip; cron/timezone stay on entry for DB + YAML fallback.
        _pid = entry.get("databricks_pipeline_id")
        if _pid:
            try:
                del_sched = delete_schedule_for_pipeline(
                    dltshr_workspace_url=workspace_url,
                    pipeline_id=str(_pid),
                )
                if isinstance(del_sched, str) and "error" in del_sched.lower():
                    logger.warning(
                        f"Pipeline '{p_name}': could not delete temp schedule after continuous flip: {del_sched}"
                    )
                else:
                    logger.info(f"Pipeline '{p_name}': removed Jobs schedule after switching to continuous mode")
                    entry["databricks_job_id"] = ""
                    # Alerts lived on the Jobs schedule until now; pipeline was created with empty DLT notifs.
                    # Pure deferred continuous (no cron) already had merged_notifications on the pipeline at create.
                    if entry.get("cron_expression"):
                        _notif_emails = entry.get("notification_emails")
                        if isinstance(_notif_emails, dict):
                            try:
                                _pipeline_alerts = structured_dict_to_pipeline_notifications(_notif_emails)
                                if _pipeline_alerts:
                                    _mig = update_pipeline_notifications(
                                        dltshr_workspace_url=workspace_url,
                                        pipeline_name=p_name,
                                        notifications=_pipeline_alerts,
                                    )
                                    if isinstance(_mig, str):
                                        logger.warning(
                                            f"Pipeline '{p_name}': could not migrate notifications to DLT "
                                            f"after schedule removal: {_mig}"
                                        )
                                    else:
                                        logger.info(
                                            f"Pipeline '{p_name}': migrated email notifications from removed "
                                            "schedule to DLT pipeline"
                                        )
                            except Exception as _mig_ex:
                                logger.warning(
                                    f"Pipeline '{p_name}': exception migrating notifications to DLT "
                                    f"after schedule removal: {_mig_ex}"
                                )
            except Exception as _del_ex:
                logger.warning(f"Pipeline '{p_name}': exception deleting schedule after continuous flip: {_del_ex}")


async def refresh_and_attach_pipeline_targets(
    workspace_url: str,
    pipeline_db_entries: List[Dict[str, Any]],
    shares_config: List[Dict[str, Any]],
    share_db_entries: List[Dict[str, Any]],
    share_rollback_list: List[Tuple[str, ...]],
    pipeline_refresh_timeout: int = 3600,
    pipeline_poll_interval: int = 60,
) -> List[Dict[str, Any]]:
    """Refresh newly created pipelines, then attach their TARGET assets to shares.

    Schedules a refresh when: ``needs_refresh`` (config change), ``requires_initial_refresh``
    (set when the DLT pipeline is created in Databricks in this run), or the Unity
    Catalog target table is **missing**. Skips refresh only when the target table
    already exists (attach only). Does **not** rely on ``action`` after
    ``persist_pipelines_to_db`` (which may set ``unchanged``).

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
    # Refresh when config demands it, when ensure_pipelines created the DLT pipeline
    # this run (requires_initial_refresh), or when UC says the target is missing.
    # Do not use post-persist ``action`` alone — persist may set "unchanged" even
    # after a new Databricks pipeline + missing target (UPDATE strategy).
    to_refresh: List[Dict[str, Any]] = []
    skip_refresh: List[Dict[str, Any]] = []

    def _target_table_exists_in_databricks(full_table_name: str) -> bool:
        """Check whether a fully-qualified UC object exists (any common table_type)."""
        if not full_table_name or full_table_name.count(".") < 2:
            return False
        try:
            from datetime import datetime
            from datetime import timezone

            from databricks.sdk import WorkspaceClient
            from dbrx_api.dbrx_auth.token_gen import get_auth_token

            token = get_auth_token(datetime.now(timezone.utc))[0]
            wc = WorkspaceClient(host=workspace_url, token=token)
            info = wc.tables.get(full_name=full_table_name)
            ttype = str(getattr(info, "table_type", "") or "").upper() or "UNKNOWN"
            logger.debug(f"UC target '{full_table_name}' exists (table_type={ttype})")
            return True
        except Exception as exc:
            logger.debug(f"tables.get failed for pipeline target '{full_table_name}': " f"{type(exc).__name__}: {exc}")
            return False

    # Parallel existence checks for all pipeline target tables
    _existence_tasks = [
        asyncio.to_thread(_target_table_exists_in_databricks, entry.get("target_table", ""))
        for entry in pipeline_db_entries
    ]
    _existence_results = await asyncio.gather(*_existence_tasks, return_exceptions=True)

    for entry, exists_or_err in zip(pipeline_db_entries, _existence_results):
        target = entry.get("target_table", "")
        target_exists = bool(exists_or_err) if not isinstance(exists_or_err, Exception) else False

        if entry.get("needs_refresh"):
            logger.info(
                f"Pipeline '{entry['pipeline_name']}': key_columns or target_asset changed "
                "— scheduling full refresh after update."
            )
            to_refresh.append(entry)
        elif entry.get("requires_initial_refresh"):
            logger.info(
                f"Pipeline '{entry['pipeline_name']}': newly created in Databricks " "— scheduling initial refresh."
            )
            to_refresh.append(entry)
        elif not target_exists:
            logger.info(
                f"Pipeline '{entry['pipeline_name']}': target table '{target}' "
                "does not exist in Databricks — scheduling full refresh to create it."
            )
            to_refresh.append(entry)
        else:
            logger.info(
                f"Pipeline '{entry['pipeline_name']}': target table '{target}' "
                "already exists in Databricks — skipping refresh, attaching directly."
            )
            skip_refresh.append(entry)

    logger.info(
        f"Pipeline refresh: {len(to_refresh)} to refresh, "
        f"{len(skip_refresh)} to skip (target already materialized)"
    )

    # ── 3. Fire-all-then-poll: trigger all refreshes, then poll in a
    #       single loop and process each pipeline eagerly as it completes ──
    failed_pipelines: List[Dict[str, Any]] = []
    refresh_success_set: set = set()

    if to_refresh:
        # 3a. Fire all refreshes in parallel (no waiting)
        trigger_results = await asyncio.gather(
            *[
                asyncio.to_thread(
                    trigger_pipeline_refresh_no_wait,
                    dltshr_workspace_url=workspace_url,
                    pipeline_id=e["databricks_pipeline_id"],
                    pipeline_name=e["pipeline_name"],
                )
                for e in to_refresh
            ],
            return_exceptions=True,
        )

        in_flight: Dict[str, Dict[str, Any]] = {}
        # Track update_id per pipeline_id for update-aware polling
        _update_ids: Dict[str, str] = {}
        for entry, result in zip(to_refresh, trigger_results):
            if isinstance(result, Exception):
                logger.error(f"Pipeline trigger failed for '{entry['pipeline_name']}': {result}")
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
            elif not result.get("triggered"):
                logger.warning(f"Pipeline trigger failed for '{entry['pipeline_name']}': {result.get('message')}")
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
                pid = entry["databricks_pipeline_id"]
                in_flight[pid] = entry
                uid = result.get("update_id", "")
                if uid:
                    _update_ids[pid] = uid

        logger.info(
            f"Pipeline refresh: {len(in_flight)} triggered, " f"{len(to_refresh) - len(in_flight)} failed to trigger"
        )

        # 3b. Unified polling loop — poll all in-flight pipelines each cycle
        elapsed = 0
        token_refresh_counter = 0
        _session_token: Optional[str] = None
        while in_flight and elapsed < pipeline_refresh_timeout:
            await asyncio.sleep(pipeline_poll_interval)
            elapsed += pipeline_poll_interval
            token_refresh_counter += pipeline_poll_interval

            if token_refresh_counter >= 300:
                token_refresh_counter = 0
                try:
                    from datetime import datetime
                    from datetime import timezone

                    from dbrx_api.dbrx_auth.token_gen import get_auth_token as _get_token

                    _session_token = _get_token(datetime.now(timezone.utc))[0]
                except Exception as tok_err:
                    logger.warning(f"Token refresh failed during poll: {tok_err}")

            poll_tasks = {
                pid: asyncio.to_thread(
                    poll_pipeline_state,
                    dltshr_workspace_url=workspace_url,
                    pipeline_id=pid,
                    session_token=_session_token,
                    update_id=_update_ids.get(pid),
                )
                for pid in in_flight
            }
            poll_results = dict(
                zip(poll_tasks.keys(), await asyncio.gather(*poll_tasks.values(), return_exceptions=True))
            )

            resolved_pids: list[str] = []
            for pid, state_or_err in poll_results.items():
                entry = in_flight[pid]
                p_name = entry["pipeline_name"]
                state_str = str(state_or_err) if not isinstance(state_or_err, Exception) else "POLL_ERROR"

                if "IDLE" in state_str:
                    logger.success(f"Pipeline '{p_name}' refresh completed after {elapsed}s")
                    refresh_success_set.add(p_name)
                    _do_deferred_continuous_flip(entry, workspace_url, failed_pipelines)
                    resolved_pids.append(pid)
                elif "FAILED" in state_str:
                    logger.error(f"Pipeline '{p_name}' refresh FAILED after {elapsed}s")
                    failed_pipelines.append(
                        {
                            "pipeline_name": p_name,
                            "share_name": entry.get("share_name", ""),
                            "source_table": entry.get("source_table", ""),
                            "target_table": entry.get("target_table", ""),
                            "message": f"Pipeline refresh failed after {elapsed}s",
                            "failure_type": "refresh",
                        }
                    )
                    if entry.get("deferred_continuous"):
                        entry["deferred_continuous"] = False
                    resolved_pids.append(pid)
                else:
                    logger.debug(
                        f"Pipeline '{p_name}' state={state_str}, " f"elapsed={elapsed}s/{pipeline_refresh_timeout}s"
                    )

            for pid in resolved_pids:
                del in_flight[pid]

        # 3c. Timeout any remaining in-flight pipelines
        for pid, entry in in_flight.items():
            p_name = entry["pipeline_name"]
            logger.warning(f"Pipeline '{p_name}' refresh timed out after {pipeline_refresh_timeout}s")
            failed_pipelines.append(
                {
                    "pipeline_name": p_name,
                    "share_name": entry.get("share_name", ""),
                    "source_table": entry.get("source_table", ""),
                    "target_table": entry.get("target_table", ""),
                    "message": f"Refresh timed out after {pipeline_refresh_timeout}s",
                    "failure_type": "refresh",
                }
            )
            if entry.get("deferred_continuous"):
                entry["deferred_continuous"] = False

    # ── 4. Build list of "attachable" entries ───────────────────────────────
    # A pipeline's target is only attached to a share if its source asset
    # appears in that share's share_assets or share_assets_to_add.  Pipelines
    # defined under a share for orchestration purposes (e.g. to run a CDC
    # replication) but whose source is NOT listed as a shared asset should
    # still be refreshed (target table created) but NOT attached to the share.
    attachable: List[Dict[str, Any]] = []
    _all_candidates = list(skip_refresh) + [e for e in to_refresh if e["pipeline_name"] in refresh_success_set]

    for entry in _all_candidates:
        share_name = entry.get("share_name", "")
        sc = share_config_lookup.get(share_name, {})
        _declared_assets: set[str] = set(sc.get("share_assets") or [])
        _declared_assets.update(sc.get("share_assets_to_add") or [])

        source_table = entry.get("source_table", "")
        if source_table and _declared_assets and source_table not in _declared_assets:
            logger.info(
                f"Pipeline '{entry.get('pipeline_name')}': source_asset '{source_table}' "
                f"is NOT in share_assets/share_assets_to_add for share '{share_name}' — "
                "skipping share attachment (pipeline was still refreshed)"
            )
            continue
        attachable.append(entry)

    # ── 5. Group attachable entries by share_name ───────────────────────────
    entries_per_share: Dict[str, List[Dict[str, Any]]] = {}
    for entry in attachable:
        share_name = entry.get("share_name", "")
        if not share_name:
            continue

        target_table = entry.get("target_table", "")
        if not target_table:
            logger.warning(
                f"Skipping target attachment for pipeline '{entry.get('pipeline_name')}' "
                f"in share '{share_name}': missing target_table"
            )
            continue

        entries_per_share.setdefault(share_name, []).append(entry)

    # ── 6. Attach targets to each share (per-pipeline isolation) ─────────
    # Attach each pipeline's target individually so that one bad target
    # (e.g. table not yet materialized, wrong catalog/schema) does NOT
    # block attachment of other pipelines' valid targets.
    #
    # Post-refresh verification: before attempting attachment, confirm the
    # target table actually exists in Databricks.  A pipeline can reach
    # IDLE without materializing the table (empty source, DLT error that
    # doesn't surface as FAILED, or stale IDLE state from a prior run).
    # Retry with a short backoff to account for eventual consistency.
    _POST_REFRESH_VERIFY_RETRIES = 3
    _POST_REFRESH_VERIFY_DELAY = 10  # seconds

    successfully_attached: Dict[str, List[str]] = {}
    for share_name, share_entries in entries_per_share.items():
        if not share_entries:
            continue

        all_targets = [e.get("target_table", "") for e in share_entries]
        logger.info(
            f"Attaching {len(share_entries)} target asset(s) to share " f"'{share_name}' (individually): {all_targets}"
        )

        for entry in share_entries:
            target_table = entry.get("target_table", "")
            pipeline_name = entry.get("pipeline_name", "")

            # Post-refresh verification: confirm target table exists before
            # attempting share attachment.  Retry to handle eventual consistency.
            _table_verified = False
            for _verify_attempt in range(_POST_REFRESH_VERIFY_RETRIES):
                _exists = await asyncio.to_thread(_target_table_exists_in_databricks, target_table)
                if _exists:
                    _table_verified = True
                    break
                if _verify_attempt < _POST_REFRESH_VERIFY_RETRIES - 1:
                    logger.info(
                        f"Pipeline '{pipeline_name}': target table '{target_table}' "
                        f"not yet visible (attempt {_verify_attempt + 1}/"
                        f"{_POST_REFRESH_VERIFY_RETRIES}), "
                        f"waiting {_POST_REFRESH_VERIFY_DELAY}s..."
                    )
                    await asyncio.sleep(_POST_REFRESH_VERIFY_DELAY)

            if not _table_verified:
                _was_refreshed = entry["pipeline_name"] in refresh_success_set

                # ── Retry: if first refresh succeeded but target missing, re-trigger once ──
                if _was_refreshed:
                    logger.warning(
                        f"Pipeline '{pipeline_name}': target table '{target_table}' not found "
                        f"after successful refresh — retrying pipeline once to confirm."
                    )
                    try:
                        _retry_result = await asyncio.to_thread(
                            trigger_pipeline_refresh_no_wait,
                            dltshr_workspace_url=workspace_url,
                            pipeline_id=entry["databricks_pipeline_id"],
                            pipeline_name=pipeline_name,
                        )
                    except Exception as _retry_exc:
                        _retry_result = _retry_exc

                    _retry_triggered = (
                        not isinstance(_retry_result, Exception)
                        and isinstance(_retry_result, dict)
                        and _retry_result.get("triggered")
                    )

                    if _retry_triggered:
                        _retry_update_id = _retry_result.get("update_id", "")
                        _retry_elapsed = 0
                        _retry_token: Optional[str] = None
                        _retry_token_counter = 0
                        _retry_success = False

                        while _retry_elapsed < pipeline_refresh_timeout:
                            await asyncio.sleep(pipeline_poll_interval)
                            _retry_elapsed += pipeline_poll_interval
                            _retry_token_counter += pipeline_poll_interval

                            if _retry_token_counter >= 300:
                                _retry_token_counter = 0
                                try:
                                    from datetime import datetime
                                    from datetime import timezone

                                    from dbrx_api.dbrx_auth.token_gen import get_auth_token as _get_token

                                    _retry_token = _get_token(datetime.now(timezone.utc))[0]
                                except Exception:
                                    pass

                            try:
                                _state = await asyncio.to_thread(
                                    poll_pipeline_state,
                                    dltshr_workspace_url=workspace_url,
                                    pipeline_id=entry["databricks_pipeline_id"],
                                    session_token=_retry_token,
                                    update_id=_retry_update_id,
                                )
                            except Exception as _poll_exc:
                                _state = _poll_exc

                            _state_str = str(_state) if not isinstance(_state, Exception) else "POLL_ERROR"

                            if "IDLE" in _state_str:
                                logger.info(
                                    f"Pipeline '{pipeline_name}': retry refresh completed " f"after {_retry_elapsed}s"
                                )
                                _retry_success = True
                                _do_deferred_continuous_flip(entry, workspace_url, failed_pipelines)
                                break
                            elif "FAILED" in _state_str:
                                logger.error(
                                    f"Pipeline '{pipeline_name}': retry refresh FAILED " f"after {_retry_elapsed}s"
                                )
                                break
                            else:
                                logger.debug(
                                    f"Pipeline '{pipeline_name}' retry state={_state_str}, "
                                    f"elapsed={_retry_elapsed}s/{pipeline_refresh_timeout}s"
                                )

                        if not _retry_success and _retry_elapsed >= pipeline_refresh_timeout:
                            logger.warning(
                                f"Pipeline '{pipeline_name}': retry refresh timed out "
                                f"after {pipeline_refresh_timeout}s"
                            )

                        if _retry_success:
                            # Re-verify target existence after retry refresh
                            _table_verified = False
                            for _rv in range(_POST_REFRESH_VERIFY_RETRIES):
                                _exists = await asyncio.to_thread(_target_table_exists_in_databricks, target_table)
                                if _exists:
                                    _table_verified = True
                                    break
                                if _rv < _POST_REFRESH_VERIFY_RETRIES - 1:
                                    logger.info(
                                        f"Pipeline '{pipeline_name}': target '{target_table}' "
                                        f"not visible after retry (attempt {_rv + 1}/"
                                        f"{_POST_REFRESH_VERIFY_RETRIES}), "
                                        f"waiting {_POST_REFRESH_VERIFY_DELAY}s..."
                                    )
                                    await asyncio.sleep(_POST_REFRESH_VERIFY_DELAY)

                    if _table_verified:
                        pass  # Fall through to attachment below
                    else:
                        _retry_note = (
                            "The pipeline was triggered twice but the target was never "
                            "materialized. This can happen when the DLT pipeline completes "
                            "without producing output (empty source, internal DLT error, "
                            "or schema mismatch)."
                            if _retry_triggered
                            else (
                                f"Retry trigger failed: {_retry_result}. "
                                "The target table was not materialized after the first refresh."
                            )
                        )
                        logger.error(
                            f"Pipeline '{pipeline_name}': target table '{target_table}' "
                            f"does not exist after retry. {_retry_note}"
                        )
                        failed_pipelines.append(
                            {
                                "pipeline_name": pipeline_name,
                                "share_name": share_name,
                                "source_table": entry.get("source_table", ""),
                                "target_table": target_table,
                                "message": (
                                    f"Target table '{target_table}' does not exist in "
                                    f"Databricks after retry refresh. {_retry_note}"
                                ),
                                "failure_type": "target_not_materialized",
                            }
                        )
                        continue
                else:
                    # Pipeline was NOT refreshed (skip_refresh path or failed/timed out) — no retry
                    logger.error(
                        f"Pipeline '{pipeline_name}': target table '{target_table}' "
                        f"does not exist in Databricks. The target table does not exist."
                    )
                    failed_pipelines.append(
                        {
                            "pipeline_name": pipeline_name,
                            "share_name": share_name,
                            "source_table": entry.get("source_table", ""),
                            "target_table": target_table,
                            "message": (f"Target table '{target_table}' does not exist in Databricks."),
                            "failure_type": "target_not_materialized",
                        }
                    )
                    continue

            single_obj = classify_single_asset_for_share_add(target_table, workspace_url)
            if (
                not single_obj["tables"]
                and not single_obj["views"]
                and not single_obj["schemas"]
                and not single_obj["streaming_tables"]
            ):
                single_obj = _assets_to_objects_dict([target_table])
            add_result = add_data_object_to_share(
                dltshr_workspace_url=workspace_url,
                share_name=share_name,
                objects_to_add=single_obj,
            )
            if isinstance(add_result, str) and "already" not in add_result.lower():
                logger.error(
                    f"Pipeline '{pipeline_name}': failed to attach "
                    f"'{target_table}' to share '{share_name}': {add_result}"
                )
                failed_pipelines.append(
                    {
                        "pipeline_name": pipeline_name,
                        "share_name": share_name,
                        "source_table": entry.get("source_table", ""),
                        "target_table": target_table,
                        "message": f"Asset attachment failed: {add_result}",
                        "failure_type": "attachment",
                    }
                )
                continue

            successfully_attached.setdefault(share_name, []).append(target_table)
            share_rollback_list.append(
                (
                    "updated",
                    share_name,
                    single_obj,
                    {
                        "tables": [],
                        "views": [],
                        "schemas": [],
                        "streaming_tables": [],
                    },
                    [],
                    [],
                )
            )
            logger.success(f"Pipeline '{pipeline_name}': attached '{target_table}' " f"to share '{share_name}'")

        attached_count = len(successfully_attached.get(share_name, []))
        total_count = len(share_entries)
        if attached_count == total_count:
            logger.success(f"Share '{share_name}': all {total_count} target asset(s) attached successfully")
        elif attached_count > 0:
            logger.warning(
                f"Share '{share_name}': {attached_count}/{total_count} target "
                f"asset(s) attached — {total_count - attached_count} failed"
            )

    # ── 7. Update share_db_entries with successfully attached targets ─────
    for sde in share_db_entries:
        sn = sde.get("share_name", "")
        if sn in successfully_attached:
            existing_assets = sde.get("share_assets") or []
            sde["share_assets"] = list(set(existing_assets) | set(successfully_attached[sn]))

    return failed_pipelines
