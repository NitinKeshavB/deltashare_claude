"""Preflight: share asset removal must match pipeline/job DB rows to avoid orphans."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Set
from typing import Tuple

from loguru import logger

from dbrx_api.workflow.orchestrator.job_flow import _db_job_rows_for_three_tier_removed_asset
from dbrx_api.workflow.orchestrator.job_flow import _db_job_rows_matching_schema_removal_string
from dbrx_api.workflow.orchestrator.job_flow import _filter_job_rows_not_processed
from dbrx_api.workflow.orchestrator.job_flow import _narrow_source_matches_with_yaml_or_raise
from dbrx_api.workflow.orchestrator.pipeline_flow import _narrow_pipeline_source_matches_with_yaml_or_raise
from dbrx_api.workflow.orchestrator.pipeline_flow import _target_assets_normalized_set


def _at_risk_pipeline_ids(
    db_pipelines: List[Dict[str, Any]],
    r_set: Set[str],
    s_set: Set[str],
) -> Set[Any]:
    """
    Pipeline rows that may require cleanup: target revoked or source in removal list (no target_norm gate).

    Broader than delete Phase 1 filtering so FQN mismatch cannot hide orphan risk before revoke.
    """
    out: Set[Any] = set()
    for p in db_pipelines:
        pid = p.get("pipeline_id")
        tt = (p.get("target_table") or "").strip().lower()
        st = (p.get("source_table") or "").strip().lower()
        if tt in r_set:
            out.add(pid)
        elif st in s_set:
            out.add(pid)
    return out


def _job_row_matches_schema_removal_list(
    j: Dict[str, Any],
    removed_sources_for_delete: List[str],
) -> bool:
    for raw in removed_sources_for_delete:
        parts = raw.split(".")
        if len(parts) != 2:
            continue
        al = raw.strip().lower()
        if j in _db_job_rows_matching_schema_removal_string([j], al):
            return True
    return False


def _at_risk_job_ids(
    db_jobs: List[Dict[str, Any]],
    r_set: Set[str],
    s_set: Set[str],
    removed_sources_for_delete: List[str],
) -> Set[Any]:
    """
    Job rows that may require cleanup: target revoked, source removed, or schema bulk match (no target_norm on source).

    Broader than delete Phase 1 so rows are not dropped from preflight when ``target_norm_set`` disagrees with
    ``target_asset`` in DB.
    """
    out: Set[Any] = set()
    for j in db_jobs:
        jid = j.get("job_id")
        tt = (j.get("target_asset") or "").strip().lower()
        st = (j.get("source_asset") or "").strip().lower()
        if tt in r_set:
            out.add(jid)
            continue
        if st in s_set:
            out.add(jid)
            continue
        if _job_row_matches_schema_removal_list(j, removed_sources_for_delete):
            out.add(jid)
    return out


def _pipeline_phase0_match_targets(
    db_pipelines: List[Dict[str, Any]],
    target_list: List[str],
) -> Tuple[Set[Any], Set[Any]]:
    """Phase 0: match rows by target_table in target_list. Returns (matched_ids, already_processed)."""
    matched: Set[Any] = set()
    already: Set[Any] = set()
    for tgt_asset in target_list:
        tgt_lower = tgt_asset.strip().lower()
        for row in db_pipelines:
            if (row.get("target_table") or "").strip().lower() != tgt_lower:
                continue
            pid = row.get("pipeline_id")
            if pid and pid not in already:
                matched.add(pid)
                already.add(pid)
    return matched, already


def _pipeline_collect_source_or_target_matches(
    db_pipelines: List[Dict[str, Any]],
    asset_lower: str,
) -> List[Dict[str, Any]]:
    source_matches = [p for p in db_pipelines if (p.get("source_table") or "").strip().lower() == asset_lower]
    if source_matches:
        return source_matches
    target_matches = [p for p in db_pipelines if (p.get("target_table") or "").strip().lower() == asset_lower]
    return target_matches


def _pipeline_filter_by_norm_and_already(
    source_matches: List[Dict[str, Any]],
    target_norm_set: Set[str],
    already: Set[Any],
) -> List[Dict[str, Any]]:
    if target_norm_set:
        source_matches = [
            p for p in source_matches if (p.get("target_table") or "").strip().lower() in target_norm_set
        ]
    return [p for p in source_matches if p.get("pipeline_id") not in already]


def _pipeline_narrow_and_add_matched_pids(
    source_matches: List[Dict[str, Any]],
    asset: str,
    share_name: str,
    yaml_pipelines: Optional[List[Dict[str, Any]]],
    ext_cat_g: str,
    ext_sch_g: str,
    already: Set[Any],
) -> Set[Any]:
    narrowed = _narrow_pipeline_source_matches_with_yaml_or_raise(
        source_matches,
        asset,
        share_name,
        yaml_pipelines if yaml_pipelines else None,
        ext_cat_g,
        ext_sch_g,
    )
    matched: Set[Any] = set()
    for row in narrowed:
        pid = row.get("pipeline_id")
        if pid:
            matched.add(pid)
            already.add(pid)
    return matched


def _pipeline_phase1_one_removed_source(
    db_pipelines: List[Dict[str, Any]],
    asset: str,
    target_norm_set: Set[str],
    share_name: str,
    yaml_pipelines: Optional[List[Dict[str, Any]]],
    ext_cat_g: str,
    ext_sch_g: str,
    already: Set[Any],
) -> Set[Any]:
    """Match pipelines for one entry in removed_sources (Phase 1)."""
    asset_lower = asset.strip().lower()
    source_matches = _pipeline_collect_source_or_target_matches(db_pipelines, asset_lower)
    if not source_matches:
        return set()
    filtered = _pipeline_filter_by_norm_and_already(source_matches, target_norm_set, already)
    if not filtered:
        return set()
    return _pipeline_narrow_and_add_matched_pids(
        filtered,
        asset,
        share_name,
        yaml_pipelines,
        ext_cat_g,
        ext_sch_g,
        already,
    )


def _pipeline_phase1_match_sources(
    db_pipelines: List[Dict[str, Any]],
    removed_sources: List[str],
    target_norm_set: Set[str],
    share_name: str,
    yaml_pipelines: Optional[List[Dict[str, Any]]],
    ext_cat_g: str,
    ext_sch_g: str,
    already: Set[Any],
) -> Set[Any]:
    """Phase 1: match by removed source / ambiguous target fallback, mirroring delete_pipelines_for_removed_assets."""
    matched: Set[Any] = set()
    for asset in removed_sources:
        matched |= _pipeline_phase1_one_removed_source(
            db_pipelines,
            asset,
            target_norm_set,
            share_name,
            yaml_pipelines,
            ext_cat_g,
            ext_sch_g,
            already,
        )
    return matched


def _simulate_pipeline_matches(
    db_pipelines: List[Dict[str, Any]],
    target_list: List[str],
    removed_sources: List[str],
    target_norm_set: Set[str],
    share_name: str,
    yaml_pipelines: Optional[List[Dict[str, Any]]],
    ext_cat_g: str,
    ext_sch_g: str,
) -> Set[Any]:
    """Mirror delete_pipelines_for_removed_assets Phase 0+1 — return pipeline_ids that would delete."""
    matched0, already = _pipeline_phase0_match_targets(db_pipelines, target_list)
    matched1 = _pipeline_phase1_match_sources(
        db_pipelines,
        removed_sources,
        target_norm_set,
        share_name,
        yaml_pipelines,
        ext_cat_g,
        ext_sch_g,
        already,
    )
    return matched0 | matched1


def _job_phase0_match_targets(
    db_jobs: List[Dict[str, Any]],
    target_list: List[str],
) -> Tuple[Set[Any], Set[Any]]:
    matched: Set[Any] = set()
    processed: Set[Any] = set()
    for tgt in target_list:
        tgt_lower = tgt.strip().lower()
        for row in db_jobs:
            if (row.get("target_asset") or "").strip().lower() != tgt_lower:
                continue
            jid = row.get("job_id")
            if jid is not None and jid not in processed:
                matched.add(jid)
                processed.add(jid)
    return matched, processed


def _job_phase1_two_tier_schema(
    db_jobs: List[Dict[str, Any]],
    asset: str,
    asset_lower: str,
    delete_all: bool,
    processed: Set[Any],
) -> Set[Any]:
    matched: Set[Any] = set()
    schema_matches = _db_job_rows_matching_schema_removal_string(db_jobs, asset_lower)
    schema_matches = _filter_job_rows_not_processed(schema_matches, processed)
    if not schema_matches:
        return matched
    if not delete_all:
        _lines = "\n".join(f"  - {n}" for n in (j.get("job_name", "?") for j in schema_matches))
        raise ValueError(
            f"Schema removal '{asset}' would affect {len(schema_matches)} job(s):\n{_lines}\n\n"
            "Set 'delete_all: true' on this share entry to confirm bulk removal."
        )
    for row in schema_matches:
        jid = row.get("job_id")
        if jid is not None:
            matched.add(jid)
            processed.add(jid)
    return matched


def _job_phase1_three_tier(
    db_jobs: List[Dict[str, Any]],
    asset: str,
    asset_lower: str,
    share_name: str,
    target_norm_set: Set[str],
    yaml_jobs: Optional[List[Dict[str, Any]]],
    ext_cat_g: str,
    ext_sch_g: str,
    prefix_g: str,
    processed: Set[Any],
) -> Set[Any]:
    matched: Set[Any] = set()
    source_matches = _db_job_rows_for_three_tier_removed_asset(db_jobs, asset, asset_lower, share_name)
    if not source_matches:
        return matched
    if target_norm_set:
        source_matches = [
            j for j in source_matches if (j.get("target_asset") or "").strip().lower() in target_norm_set
        ]
    source_matches = _filter_job_rows_not_processed(source_matches, processed)
    if not source_matches:
        return matched
    source_matches = _narrow_source_matches_with_yaml_or_raise(
        source_matches,
        asset,
        share_name,
        yaml_jobs if yaml_jobs else None,
        ext_cat_g,
        ext_sch_g,
        prefix_g,
    )
    for row in source_matches:
        jid = row.get("job_id")
        if jid is not None:
            matched.add(jid)
            processed.add(jid)
    return matched


def _job_phase1_schema_bulk_or_three_tier(
    db_jobs: List[Dict[str, Any]],
    removed_sources: List[str],
    target_norm_set: Set[str],
    share_name: str,
    yaml_jobs: Optional[List[Dict[str, Any]]],
    ext_cat_g: str,
    ext_sch_g: str,
    prefix_g: str,
    delete_all: bool,
    processed: Set[Any],
) -> Set[Any]:
    matched: Set[Any] = set()
    for asset in removed_sources or []:
        asset_lower = asset.strip().lower()
        parts = asset.split(".")
        if len(parts) == 2:
            matched |= _job_phase1_two_tier_schema(db_jobs, asset, asset_lower, delete_all, processed)
        else:
            matched |= _job_phase1_three_tier(
                db_jobs,
                asset,
                asset_lower,
                share_name,
                target_norm_set,
                yaml_jobs,
                ext_cat_g,
                ext_sch_g,
                prefix_g,
                processed,
            )
    return matched


def _simulate_job_matches(
    db_jobs: List[Dict[str, Any]],
    target_list: List[str],
    removed_sources: List[str],
    target_norm_set: Set[str],
    share_name: str,
    yaml_jobs: Optional[List[Dict[str, Any]]],
    ext_cat_g: str,
    ext_sch_g: str,
    prefix_g: str,
    delete_all: bool,
) -> Set[Any]:
    """Mirror delete_jobs_for_removed_assets Phase 0+1 — return job_ids that would delete (no Databricks)."""
    matched0, processed = _job_phase0_match_targets(db_jobs, target_list)
    matched1 = _job_phase1_schema_bulk_or_three_tier(
        db_jobs,
        removed_sources,
        target_norm_set,
        share_name,
        yaml_jobs,
        ext_cat_g,
        ext_sch_g,
        prefix_g,
        delete_all,
        processed,
    )
    return matched0 | matched1


async def _load_removal_preflight_rows(
    share_name: str,
    pipeline_repo: Any,
    job_repo: Any,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    db_pipelines: List[Dict[str, Any]] = []
    db_jobs: List[Dict[str, Any]] = []
    if pipeline_repo is not None:
        try:
            db_pipelines = await pipeline_repo.list_by_share_name(share_name)
        except Exception as exc:
            logger.warning(f"Removal preflight: list_by_share_name pipelines failed: {exc}")
    if job_repo is not None:
        try:
            db_jobs = await job_repo.list_by_share_name(share_name)
        except Exception as exc:
            logger.warning(f"Removal preflight: list_by_share_name jobs failed: {exc}")
    return db_pipelines, db_jobs


def _format_removal_orphan_error(
    share_name: str,
    orphan_p: Set[Any],
    orphan_j: Set[Any],
    db_pipelines: List[Dict[str, Any]],
    db_jobs: List[Dict[str, Any]],
) -> str:
    lines: List[str] = []
    if orphan_p:
        _pnames = []
        for p in db_pipelines:
            if p.get("pipeline_id") in orphan_p:
                _pnames.append(
                    f"{p.get('pipeline_name', '?')} (pipeline_id={p.get('pipeline_id')}, "
                    f"source={p.get('source_table')}, target={p.get('target_table')})"
                )
        lines.append("Unmatched pipeline DB row(s):\n" + "\n".join(f"  - {x}" for x in _pnames))
    if orphan_j:
        _jnames = []
        for j in db_jobs:
            if j.get("job_id") in orphan_j:
                _jnames.append(
                    f"{j.get('job_name', '?')} (job_id={j.get('job_id')}, "
                    f"source={j.get('source_asset')}, target={j.get('target_asset')})"
                )
        lines.append("Unmatched job DB row(s):\n" + "\n".join(f"  - {x}" for x in _jnames))
    body = "\n\n".join(lines)
    return (
        f"Share '{share_name}': asset removal would revoke data from the Delta share but the "
        f"corresponding pipeline/job domain row(s) would not be selected for cleanup in Step 5.5 "
        f"(metadata orphan risk).\n\n"
        f"{body}\n\n"
        "Remedy: add 'target_assets_to_remove' with the exact 3-tier target FQN, and/or a minimal "
        "'jobs:' or 'pipelines:' section (e.g. reuse: true with source_asset and job_name_prefix / "
        "name_prefix) so targets match. Confirm delta_share.ext_catalog_name, ext_schema_name, and "
        "prefix_assetname match the rows in the database."
    )


def _removal_preflight_simulated_matches(
    share_name: str,
    pipeline_repo: Any,
    job_repo: Any,
    db_pipelines: List[Dict[str, Any]],
    db_jobs: List[Dict[str, Any]],
    combined_for_norm: List[str],
    removed_sources_for_delete: List[str],
    target_norm_set: Set[str],
    yaml_pipelines: List[Any],
    yaml_jobs: List[Any],
    ext_cat_g: str,
    ext_sch_g: str,
    prefix_g: str,
    delete_all: bool,
) -> Tuple[Set[Any], Set[Any]]:
    target_list = list(dict.fromkeys([t for t in combined_for_norm if t and str(t).strip()]))
    removed_sources = list(dict.fromkeys(removed_sources_for_delete))
    matched_p: Set[Any] = set()
    if pipeline_repo is not None and db_pipelines:
        matched_p = _simulate_pipeline_matches(
            db_pipelines,
            target_list,
            removed_sources,
            target_norm_set,
            share_name,
            yaml_pipelines if yaml_pipelines else None,
            ext_cat_g,
            ext_sch_g,
        )
    matched_j: Set[Any] = set()
    if job_repo is not None and db_jobs:
        matched_j = _simulate_job_matches(
            db_jobs,
            target_list,
            removed_sources,
            target_norm_set,
            share_name,
            yaml_jobs if yaml_jobs else None,
            ext_cat_g,
            ext_sch_g,
            prefix_g,
            delete_all,
        )
    return matched_p, matched_j


@dataclass(frozen=True)
class _RemovalPreflightContext:
    r_set: Set[str]
    s_set: Set[str]
    combined_for_norm: List[str]
    target_norm_set: Set[str]
    yaml_pipelines: List[Any]
    yaml_jobs: List[Any]
    ext_cat_g: str
    ext_sch_g: str
    prefix_g: str
    delete_all: bool


def _removal_preflight_norm_sets(
    resolved_target_fqns: List[str],
    removed_sources_for_delete: List[str],
    share_config: Dict[str, Any],
) -> Tuple[Set[str], Set[str], List[str], Set[str]]:
    r_set = {x.strip().lower() for x in resolved_target_fqns if x and x.strip()}
    s_set = {x.strip().lower() for x in removed_sources_for_delete if x and x.strip()}
    explicit_targets = share_config.get("target_assets_to_remove") or []
    combined_for_norm = list(dict.fromkeys([*resolved_target_fqns, *explicit_targets]))
    target_norm_set = _target_assets_normalized_set(combined_for_norm)
    return r_set, s_set, combined_for_norm, target_norm_set


def _removal_preflight_yaml_delta(share_config: Dict[str, Any]) -> Tuple[List[Any], List[Any], Dict[str, Any], bool]:
    yaml_pipelines = share_config.get("pipelines") or []
    yaml_jobs = share_config.get("jobs") or []
    delta_raw = share_config.get("delta_share")
    delta: Dict[str, Any] = delta_raw if isinstance(delta_raw, dict) else {}
    delete_all = bool(share_config.get("delete_all", False))
    return yaml_pipelines, yaml_jobs, delta, delete_all


def _ext_catalog_schema_prefix(delta: Dict[str, Any]) -> Tuple[str, str, str]:
    ext_cat_g = str(delta.get("ext_catalog_name") or "").strip()
    ext_sch_g = str(delta.get("ext_schema_name") or "").strip()
    prefix_g = str(delta.get("prefix_assetname") or "").strip()
    return ext_cat_g, ext_sch_g, prefix_g


def _build_removal_preflight_context(
    resolved_target_fqns: List[str],
    removed_sources_for_delete: List[str],
    share_config: Dict[str, Any],
) -> _RemovalPreflightContext:
    r_set, s_set, combined_for_norm, target_norm_set = _removal_preflight_norm_sets(
        resolved_target_fqns,
        removed_sources_for_delete,
        share_config,
    )
    yaml_pipelines, yaml_jobs, delta, delete_all = _removal_preflight_yaml_delta(share_config)
    ext_cat_g, ext_sch_g, prefix_g = _ext_catalog_schema_prefix(delta)
    return _RemovalPreflightContext(
        r_set=r_set,
        s_set=s_set,
        combined_for_norm=combined_for_norm,
        target_norm_set=target_norm_set,
        yaml_pipelines=yaml_pipelines,
        yaml_jobs=yaml_jobs,
        ext_cat_g=ext_cat_g,
        ext_sch_g=ext_sch_g,
        prefix_g=prefix_g,
        delete_all=delete_all,
    )


def _raise_if_compute_removal_orphans(
    share_name: str,
    at_risk_p: Set[Any],
    at_risk_j: Set[Any],
    matched_p: Set[Any],
    matched_j: Set[Any],
    db_pipelines: List[Dict[str, Any]],
    db_jobs: List[Dict[str, Any]],
) -> None:
    orphan_p = at_risk_p - matched_p
    orphan_j = at_risk_j - matched_j
    if orphan_p or orphan_j:
        raise ValueError(_format_removal_orphan_error(share_name, orphan_p, orphan_j, db_pipelines, db_jobs))


async def verify_share_removal_compute_cleanup(
    share_name: str,
    resolved_target_fqns: List[str],
    removed_sources_for_delete: List[str],
    share_config: Dict[str, Any],
    pipeline_repo: Any,
    job_repo: Any,
) -> None:
    """
    Raise ValueError if revoking these assets would orphan a pipeline/job DB row for this share.

    Uses at-risk sets (broader than delete Phase 1 ``target_norm`` filtering) so a revoke cannot proceed when
    a domain row is tied to the removal but Step 5.5/5.5b would not select it. Ambiguity ``ValueError``
    from ``_narrow_*_or_raise`` is raised while computing simulated matches (same order as ``job_flow`` /
    ``pipeline_flow`` delete helpers), before orphan comparison.
    """
    if not resolved_target_fqns and not removed_sources_for_delete:
        return
    if pipeline_repo is None and job_repo is None:
        logger.debug(f"Share '{share_name}': skipping removal compute preflight — no pipeline_repo/job_repo")
        return

    ctx = _build_removal_preflight_context(resolved_target_fqns, removed_sources_for_delete, share_config)
    db_pipelines, db_jobs = await _load_removal_preflight_rows(share_name, pipeline_repo, job_repo)
    if not db_pipelines and not db_jobs:
        return

    at_risk_p = _at_risk_pipeline_ids(db_pipelines, ctx.r_set, ctx.s_set)
    at_risk_j = _at_risk_job_ids(db_jobs, ctx.r_set, ctx.s_set, removed_sources_for_delete)
    if not at_risk_p and not at_risk_j:
        return

    matched_p, matched_j = _removal_preflight_simulated_matches(
        share_name,
        pipeline_repo,
        job_repo,
        db_pipelines,
        db_jobs,
        ctx.combined_for_norm,
        removed_sources_for_delete,
        ctx.target_norm_set,
        ctx.yaml_pipelines,
        ctx.yaml_jobs,
        ctx.ext_cat_g,
        ctx.ext_sch_g,
        ctx.prefix_g,
        ctx.delete_all,
    )
    _raise_if_compute_removal_orphans(
        share_name,
        at_risk_p,
        at_risk_j,
        matched_p,
        matched_j,
        db_pipelines,
        db_jobs,
    )
