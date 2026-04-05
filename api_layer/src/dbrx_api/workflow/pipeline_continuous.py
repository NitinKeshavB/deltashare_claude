"""Share-pack helpers: continuous intent detection and cluster→serverless coercion."""

from __future__ import annotations

from typing import Any

from loguru import logger

CONTINUOUS_CLUSTER_TO_SERVERLESS_CHANGE_REASON = (
    "Share pack: migrated pipeline from cluster compute to serverless and enabled continuous mode."
)[:500]


def completion_warning_cluster_to_serverless_continuous(pipeline_name: str, share_name: str) -> str:
    """User-visible warning when Databricks pipeline was cluster and is now serverless + continuous."""
    return (
        f"Pipeline '{pipeline_name}' (share '{share_name}'): automatically switched from "
        "cluster compute to serverless and enabled continuous mode (YAML requested continuous)."
    )


def pipeline_effective_continuous(
    pipeline_config: dict[str, Any],
) -> bool:
    """Return True if this pipeline dict describes continuous mode (flag or schedule shapes)."""
    if pipeline_config.get("reuse"):
        return False
    if bool(pipeline_config.get("continuous")):
        return True
    schedule = pipeline_config.get("schedule")
    if isinstance(schedule, str) and schedule.strip().lower() == "continuous":
        return True
    if isinstance(schedule, dict):
        if str(schedule.get("action") or "").strip().lower() in ("remove", "pause"):
            return False
        keys = [k for k in schedule.keys() if k not in ("cron", "timezone", "action")]
        if len(keys) == 1:
            nested = schedule[keys[0]]
            if isinstance(nested, str) and nested.strip().lower() == "continuous":
                return True
    return False


def pipeline_effective_continuous_from_parts(
    *,
    continuous: bool,
    schedule: Any,
    reuse: bool,
) -> bool:
    """Same as :func:`pipeline_effective_continuous` for Pydantic ``PipelineConfig`` fields."""
    if reuse:
        return False
    if continuous:
        return True
    if isinstance(schedule, str) and schedule.strip().lower() == "continuous":
        return True
    if isinstance(schedule, dict):
        if str(schedule.get("action") or "").strip().lower() in ("remove", "pause"):
            return False
        keys = [k for k in schedule.keys() if k not in ("cron", "timezone", "action")]
        if len(keys) == 1:
            nested = schedule[keys[0]]
            if isinstance(nested, str) and nested.strip().lower() == "continuous":
                return True
    return False


def normalize_sharepack_pipeline_dict_for_continuous(
    pipeline_config: dict[str, Any],
    share_name: str,
) -> None:
    """Coerce serverless/continuous on a pipeline dict (share-pack YAML / queued JSON). Mutates in place."""
    if not isinstance(pipeline_config, dict) or pipeline_config.get("reuse"):
        return
    if not pipeline_effective_continuous(pipeline_config):
        return
    if pipeline_config.get("serverless") is False:
        pipeline_config["serverless"] = True
        pipeline_config["cluster_config"] = None
        pfx = pipeline_config.get("name_prefix") or pipeline_config.get("name") or "?"
        logger.info(
            f"Share '{share_name}': pipeline '{pfx}' coerced to serverless=true "
            "(continuous mode requires serverless compute)."
        )
    if not pipeline_config.get("continuous"):
        pipeline_config["continuous"] = True


def normalize_sharepack_config_pipelines(config: dict[str, Any]) -> None:
    """Normalize all pipeline dicts under config['share']. Mutates in place."""
    for share in config.get("share") or []:
        if not isinstance(share, dict):
            continue
        sname = str(share.get("name") or "?")
        for pipe in share.get("pipelines") or []:
            if isinstance(pipe, dict):
                normalize_sharepack_pipeline_dict_for_continuous(pipe, sname)
