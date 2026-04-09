"""
Share Pack Provisioning - UPDATE Strategy.

Implements selective update functionality:
- Update only what's specified in YAML
- Leave other resources untouched
- Idempotent and safe
- Tracks all resources in database
- Rolls back on failure
"""

import asyncio
from typing import TYPE_CHECKING
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Set
from uuid import UUID
from uuid import uuid4

if TYPE_CHECKING:
    from dbrx_api.settings import Settings

from dbrx_api.dltshr.share import all_share_asset_fqns
from dbrx_api.dltshr.share import get_share_objects
from dbrx_api.jobs.dbrx_pipelines import create_dlt_pipeline_cluster
from dbrx_api.jobs.dbrx_pipelines import create_dlt_pipeline_serverless
from dbrx_api.jobs.dbrx_pipelines import list_pipelines_with_search_criteria
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration
from dbrx_api.jobs.dbrx_schedule import create_schedule_for_pipeline
from dbrx_api.jobs.dbrx_schedule import list_schedules
from dbrx_api.jobs.dbrx_schedule import pause_schedule
from dbrx_api.jobs.dbrx_schedule import update_schedule_for_pipeline
from dbrx_api.jobs.dbrx_schedule import update_timezone_for_schedule
from dbrx_api.monitoring.structured_log import get_module_logger
from dbrx_api.schemas.schemas import DEFAULT_DLT_PIPELINE_DELETE_EXPR
from dbrx_api.schemas.schemas import DEFAULT_DLT_PIPELINE_SEQUENCE_BY
from dbrx_api.workflow.db.repository_activation_token import RecipientActivationTokenRepository
from dbrx_api.workflow.db.repository_pipeline import PipelineRepository
from dbrx_api.workflow.db.repository_recipient import RecipientRepository
from dbrx_api.workflow.db.repository_share import ShareRepository
from dbrx_api.workflow.orchestrator.db_persist import persist_activation_tokens_to_db
from dbrx_api.workflow.orchestrator.db_persist import persist_pipelines_to_db
from dbrx_api.workflow.orchestrator.db_persist import persist_recipients_to_db
from dbrx_api.workflow.orchestrator.db_persist import persist_shares_to_db
from dbrx_api.workflow.orchestrator.db_persist import propagate_share_ids_to_pipelines
from dbrx_api.workflow.orchestrator.pipeline_flow import _ensure_pipeline_catalog_and_schema
from dbrx_api.workflow.orchestrator.pipeline_flow import _rollback_pipelines
from dbrx_api.workflow.orchestrator.pipeline_flow import delete_pipelines_for_removed_assets
from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines
from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets
from dbrx_api.workflow.orchestrator.provisioning import _build_per_share_recipient_context
from dbrx_api.workflow.orchestrator.provisioning import _build_refresh_failure_warnings
from dbrx_api.workflow.orchestrator.provisioning import _build_retry_yaml_message
from dbrx_api.workflow.orchestrator.provisioning import auto_resolve_pipelines_for_assets
from dbrx_api.workflow.orchestrator.provisioning import propagate_shared_pipeline_configs
from dbrx_api.workflow.orchestrator.provisioning import resolve_metadata_from_db
from dbrx_api.workflow.orchestrator.provisioning import validate_field_values
from dbrx_api.workflow.orchestrator.provisioning import validate_job_target_collisions
from dbrx_api.workflow.orchestrator.provisioning import validate_metadata
from dbrx_api.workflow.orchestrator.provisioning import validate_pipeline_source_uniqueness
from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config
from dbrx_api.workflow.orchestrator.provisioning import validate_source_asset_access
from dbrx_api.workflow.orchestrator.recipient_flow import _rollback_recipients
from dbrx_api.workflow.orchestrator.recipient_flow import apply_deferred_token_operations
from dbrx_api.workflow.orchestrator.recipient_flow import ensure_recipients
from dbrx_api.workflow.orchestrator.share_flow import _rollback_shares
from dbrx_api.workflow.orchestrator.share_flow import apply_share_tags
from dbrx_api.workflow.orchestrator.share_flow import ensure_shares
from dbrx_api.workflow.orchestrator.status_tracker import StatusTracker

logger = get_module_logger(__name__)


def _uuid_or_none(val: Any) -> Optional[UUID]:
    """Coerce DB/asyncpg values to ``UUID`` for type-safe returns."""
    if val is None:
        return None
    if isinstance(val, UUID):
        return val
    return UUID(str(val))


async def _resolve_share_id_for_job_removal(
    share_repo: ShareRepository,
    share_pack_id: UUID,
    share_name: str,
    share_db_entries: List[Dict[str, Any]],
) -> Optional[UUID]:
    """Resolve domain ``share_id`` so job deletion only touches this pack's share row.

    Order:
        1. Current share row for this ``share_pack_id`` with matching name (case-insensitive).
        2. ``share_db_entries`` when the share was created this run (entry includes ``share_id``).
        3. ``list_by_share_name``, preferring ``share_pack_id`` when multiple rows exist.
    """
    if not (share_name or "").strip():
        return None
    wanted = share_name.strip().lower()
    try:
        pack_shares = await share_repo.list_by_share_pack(share_pack_id)
        for row in pack_shares:
            if (row.get("share_name") or "").strip().lower() == wanted:
                return _uuid_or_none(row.get("share_id"))
    except Exception as err:
        logger.debug(f"list_by_share_pack for job deletion scope skipped: {err}")

    for sde in share_db_entries:
        if (sde.get("share_name") or "").strip().lower() != wanted:
            continue
        sid = _uuid_or_none(sde.get("share_id"))
        if sid is not None:
            return sid

    try:
        by_name = await share_repo.list_by_share_name(share_name)
        if not by_name:
            return None
        if len(by_name) == 1:
            return _uuid_or_none(by_name[0].get("share_id"))
        for row in by_name:
            if row.get("share_pack_id") == share_pack_id:
                return _uuid_or_none(row.get("share_id"))
        return _uuid_or_none(by_name[0].get("share_id"))
    except Exception as err:
        logger.warning(f"Could not resolve share_id for '{share_name}': {err}")
        return None


def _scrub_removed_targets(
    share_db_entries: List[Dict[str, Any]],
    removed_targets_by_share: Dict[str, set],
) -> None:
    """Remove revoked target assets from share_db_entries in-place.

    Guards against stale Databricks re-reads or carry-forward logic
    re-introducing assets that were explicitly removed in this request.
    """
    for sde in share_db_entries:
        sname = sde.get("share_name", "")
        if sname not in removed_targets_by_share:
            continue
        _bad = removed_targets_by_share[sname]
        _before = sde.get("share_assets") or []
        _after = [a for a in _before if a.strip().lower() not in _bad]
        if len(_after) != len(_before):
            logger.info(
                f"Share '{sname}': scrubbed {len(_before) - len(_after)} "
                f"revoked target(s) from share_db_entries before DB persist"
            )
            sde["share_assets"] = _after


def _refresh_share_assets_from_databricks(
    share_db_entries: List[Dict[str, Any]],
    workspace_url: str,
) -> None:
    """Overwrite share_assets from live Databricks state before DB persist.

    Uses :func:`all_share_asset_fqns` so streaming tables, materialized views,
    and other share object types match the workspace (not only TABLE/VIEW/SCHEMA).
    """
    for sde in share_db_entries:
        sn = (sde.get("share_name") or "").strip()
        if not sn:
            continue
        try:
            _actual = get_share_objects(share_name=sn, dltshr_workspace_url=workspace_url)
            _assets = all_share_asset_fqns(_actual)
            _prev = sde.get("share_assets") or []
            if set(_assets) != set(_prev):
                logger.info(
                    f"Share '{sn}': refreshed share_assets from Databricks "
                    f"({len(_prev)} → {len(_assets)} asset(s))"
                )
            sde["share_assets"] = _assets
        except Exception as ex:
            logger.warning(f"Share '{sn}': failed to re-read from Databricks, keeping current list: {ex}")


async def provision_sharepack_update(
    pool,
    share_pack: Dict[str, Any],
    settings: Optional["Settings"] = None,
):
    """
    Provision a share pack using UPDATE strategy (selective updates).

    Only updates resources that are present in the YAML config.
    Sections not present in YAML are left unchanged.

    Supports updating:
    - Recipients (IP lists, descriptions)
    - Shares (data objects, recipient permissions)
    - Pipelines (configuration, tags)
    - Schedules (cron expression, timezone)

    Args:
        pool: asyncpg connection pool
        share_pack: Share pack dict from database (includes config as JSONB)

    Raises:
        Exception: If update fails
    """
    share_pack_id = share_pack["share_pack_id"]
    tracker = StatusTracker(pool, share_pack_id)

    # Initialize repositories
    recipient_repo = RecipientRepository(pool)
    activation_token_repo = RecipientActivationTokenRepository(pool)
    share_repo = ShareRepository(pool)
    pipeline_repo = PipelineRepository(pool)

    from dbrx_api.workflow.db.repository_job import JobRepository

    job_repo_preflight = JobRepository(pool) if hasattr(pool, "acquire") else None

    # Track updated resources
    updated_resources = {
        "recipients": [],
        "shares": [],
        "data_objects": [],
        "permissions": [],
        "pipelines": [],
        "schedules": [],
    }

    # Track persisted DB entity IDs for DB rollback on failure
    persisted_db_ids: Dict[str, list] = {
        "recipient_ids": [],
        "share_ids": [],
        "pipeline_ids": [],
        "activation_token_ids": [],
    }

    current_step = ""
    created_by = ""
    share_name_to_id: Dict[str, Any] = {}
    recipient_rollback_list = []
    recipient_db_entries = []
    activation_token_entries: List[Dict[str, Any]] = []
    share_rollback_list = []
    share_db_entries = []
    pipeline_rollback_list = []
    pipeline_db_entries = []
    pipeline_compute_migration_warnings: list[str] = []
    removed_assets_per_share: list = []
    added_assets_per_share: list = []
    pending_asset_additions: list = []
    failed_refreshes: list = []
    past_refresh_point = False

    try:
        import json

        # Parse config if it's a JSON string
        config = share_pack["config"]
        if isinstance(config, str):
            config = json.loads(config)

        workspace_url = config["metadata"]["workspace_url"]

        logger.info(f"Starting UPDATE strategy provisioning for {share_pack_id}")
        logger.info(f"Target workspace: {workspace_url}")

        # Validate metadata before proceeding
        current_step = "Step 0/11: Validating metadata and configuration"
        await tracker.update(current_step)
        await validate_metadata(config["metadata"])
        await resolve_metadata_from_db(config, pool)
        propagate_shared_pipeline_configs(config)
        from dbrx_api.workflow.pipeline_continuous import (
            normalize_sharepack_config_pipelines as _normalize_sharepack_pipelines,
        )

        _normalize_sharepack_pipelines(config)
        await auto_resolve_pipelines_for_assets(config, pipeline_repo)
        validate_sharepack_config(config)
        validate_field_values(config)
        await validate_pipeline_source_uniqueness(config, pipeline_repo, job_repo=job_repo_preflight)
        validate_source_asset_access(config, workspace_url)
        await validate_job_target_collisions(
            config, workspace_url, job_repo=job_repo_preflight, pipeline_repo=pipeline_repo
        )

        # Detect which sections are present
        has_recipients = "recipient" in config and config["recipient"]
        has_shares = "share" in config and config["share"]

        logger.info(f"Update scope: recipients={has_recipients}, shares={has_shares}")

        # Step 1: Initialize
        current_step = "Step 1/11: Initializing update"
        await tracker.update(current_step)
        created_by = config["metadata"]["requestor"]

        # Step 2: Ensure recipients in Databricks, then persist to DB
        # Token operations (rotation, expiry) are deferred to after pipelines.
        recipient_warnings: list[str] = []
        deferred_token_ops: list = []
        if has_recipients:
            current_step = "Step 2/11: Creating/updating recipients (non-token ops)"
            await tracker.update(current_step)
            recipient_warnings, deferred_token_ops = await ensure_recipients(
                workspace_url=workspace_url,
                recipients_config=config["recipient"],
                rollback_list=recipient_rollback_list,
                db_entries=recipient_db_entries,
                created_resources=updated_resources,
                activation_token_entries=activation_token_entries,
            )

            # Persist recipients to DB immediately after Databricks success.
            # Only track newly created recipient IDs for DB rollback —
            # soft-deleting a pre-existing recipient's DB record would
            # incorrectly mark it as deleted.
            if recipient_db_entries:
                _created_recip_names = {
                    e["recipient_name"] for e in recipient_db_entries if e.get("action") == "created"
                }
                _rids = await persist_recipients_to_db(recipient_db_entries, share_pack_id, created_by, recipient_repo)
                for entry in recipient_db_entries:
                    _rid = entry.get("recipient_id")
                    if _rid and entry.get("recipient_name") in _created_recip_names:
                        persisted_db_ids["recipient_ids"].append(_rid)
                logger.info(f"Persisted {len(_rids)} recipient(s) to DB after Step 2")
        else:
            logger.info("No recipients section - skipping recipient updates")
            await tracker.update("Step 2/11: Skipping recipients (not in config)")

        # Step 3: Validate recipient references in shares (3-tier: YAML → DB → Databricks)
        if has_shares:
            current_step = "Step 3/11: Validating recipient references"
            await tracker.update(current_step)
            logger.info("Validating that all recipients referenced in shares exist...")

            yaml_recipients = {r["name"] for r in config.get("recipient", [])}

            referenced_recipients = set()
            for share_cfg in config["share"]:
                referenced_recipients.update(share_cfg.get("recipients", []))
                referenced_recipients.update(share_cfg.get("recipients_to_add", []))

            unknown_recipients = referenced_recipients - yaml_recipients

            if unknown_recipients:
                logger.info(
                    f"Found {len(unknown_recipients)} recipient(s) not in YAML, "
                    "checking database then Databricks..."
                )

                still_unknown = set()
                for rname in unknown_recipients:
                    try:
                        db_rows = await recipient_repo.list_by_recipient_name(rname)
                        if db_rows:
                            logger.info(f"✓ Recipient '{rname}' found in database (previously provisioned)")
                        else:
                            still_unknown.add(rname)
                    except Exception as db_err:
                        logger.warning(f"DB lookup failed for recipient '{rname}': {db_err}")
                        still_unknown.add(rname)

                if still_unknown:
                    logger.info(f"{len(still_unknown)} recipient(s) not in DB, checking Databricks...")
                    from dbrx_api.dltshr.recipient import get_recipients

                    missing_recipients = []
                    for rname in still_unknown:
                        try:
                            existing = get_recipients(rname, workspace_url)
                            if existing:
                                logger.info(f"✓ Recipient '{rname}' found in Databricks (not in YAML or DB)")
                            else:
                                missing_recipients.append(rname)
                        except Exception as dbrx_err:
                            logger.warning(f"Could not verify recipient '{rname}' in Databricks: {dbrx_err}")
                            logger.warning(f"Assuming recipient '{rname}' exists (verification failed)")

                    if missing_recipients:
                        missing_sorted = sorted(missing_recipients)
                        per_share_lines = _build_per_share_recipient_context(
                            config["share"],
                            set(missing_sorted),
                        )
                        error_msg = (
                            f"Recipient validation failed.\n\n"
                            f"The following recipients do not exist anywhere:\n"
                            + "".join(f"  - {n}\n" for n in missing_sorted)
                            + "\n"
                            f"These recipients were:\n"
                            f"  - NOT found in the database (no prior provisioning record)\n"
                            f"  - NOT found in Databricks workspace ({workspace_url})\n"
                            f"  - NOT declared in the 'recipient' section of this YAML\n\n"
                            f"To fix this, define the missing recipients in your YAML "
                            f"under the 'recipient' section:\n\n"
                            f"  recipient:\n"
                            + "".join(f"    - name: {n}\n      type: D2O  # or D2D\n" for n in missing_sorted)
                            + "\n"
                            f"Then reference them under your share:\n\n" + per_share_lines + "\n"
                            f"No shares were created or modified. All changes have been rolled back."
                        )
                        raise ValueError(error_msg)

            logger.success("All recipient references validated successfully")
        else:
            await tracker.update("Step 3/11: Skipping recipient validation (no shares)")

        # Step 4: Ensure delta_share catalogs/schemas exist and apply tags
        if has_shares:
            current_step = "Step 4/11: Ensuring delta_share catalogs, schemas, and tags"
            await tracker.update(current_step)
            from dbrx_api.jobs.dbrx_catalog import ensure_catalog_and_schema

            for share_config_item in config["share"]:
                delta_share_meta = share_config_item.get("delta_share") or {}
                ext_cat = delta_share_meta.get("ext_catalog_name", "")
                ext_sch = delta_share_meta.get("ext_schema_name", "")
                share_tags = delta_share_meta.get("tags") or share_config_item.get("tags") or []

                if ext_cat and ext_sch:
                    s_name = share_config_item.get("name", "?")
                    logger.info(f"Share '{s_name}': ensuring catalog '{ext_cat}' and schema '{ext_cat}.{ext_sch}'")
                    result = ensure_catalog_and_schema(
                        workspace_url=workspace_url,
                        catalog_name=ext_cat,
                        schema_name=ext_sch,
                    )
                    logger.info(f"Share '{s_name}': {result['message']}")

                    if share_tags:
                        logger.info(f"Share '{s_name}': applying tags {share_tags} to catalog/schema")
                        tag_result = apply_share_tags(
                            workspace_url=workspace_url,
                            catalog_name=ext_cat,
                            schema_name=ext_sch,
                            tags=share_tags,
                        )
                        cat_applied = tag_result.get("catalog_tags_applied", [])
                        sch_applied = tag_result.get("schema_tags_applied", [])
                        if cat_applied or sch_applied:
                            logger.info(
                                f"Share '{s_name}': tags applied — " f"catalog: {cat_applied}, schema: {sch_applied}"
                            )
                        else:
                            logger.info(f"Share '{s_name}': all tags already present")

            logger.success("Delta share catalog/schema validation and tag application complete")
        else:
            await tracker.update("Step 4/11: Skipping delta_share validation (no shares)")

        # Step 5: Ensure shares WITHOUT asset additions (Databricks only — no DB writes)
        # Assets are deferred until after pipeline refresh (Step 7).
        if has_shares:
            current_step = "Step 5/11: Creating/updating shares (without assets — pipeline-first)"
            await tracker.update(current_step)
            await ensure_shares(
                workspace_url=workspace_url,
                shares_config=config["share"],
                rollback_list=share_rollback_list,
                db_entries=share_db_entries,
                created_resources=updated_resources,
                removed_assets_per_share=removed_assets_per_share,
                added_assets_per_share=added_assets_per_share,
                defer_asset_additions=True,
                pending_asset_additions=pending_asset_additions,
                pipeline_repo=pipeline_repo,
                job_repo=job_repo_preflight,
            )

            from dbrx_api.workflow.orchestrator.uc_target_guard import UcTargetDeleteRunContext

            job_repo_removal_uc = JobRepository(pool) if hasattr(pool, "acquire") else None
            uc_ctx_asset_removal: Optional[UcTargetDeleteRunContext] = None
            if pipeline_repo and job_repo_removal_uc:
                uc_ctx_asset_removal = UcTargetDeleteRunContext(
                    pipeline_repo=pipeline_repo,
                    job_repo=job_repo_removal_uc,
                    deleted_databricks_pipeline_ids=set(),
                    deleted_databricks_job_ids=set(),
                )

            # Step 5.5: Delete pipelines AND jobs for removed assets (DB-first, Databricks fallback)
            for item in removed_assets_per_share:
                _resolved_targets = list(
                    set(item.get("removed_target_assets", [])) | set(item.get("target_assets", []))
                )
                _share_cfg_pipes: dict = {}
                for _sc in config.get("share", []):
                    if _sc.get("name") == item["share_name"]:
                        _share_cfg_pipes = _sc
                        break
                deleted_pipelines = await delete_pipelines_for_removed_assets(
                    workspace_url=workspace_url,
                    share_name=item["share_name"],
                    removed_assets=item["removed_assets"],
                    pipeline_repo=pipeline_repo,
                    ext_catalog_name=item.get("ext_catalog_name"),
                    ext_schema_name=item.get("ext_schema_name"),
                    share_repo=share_repo,
                    target_assets=_resolved_targets or None,
                    yaml_pipelines=_share_cfg_pipes.get("pipelines") if _share_cfg_pipes else None,
                    uc_ctx=uc_ctx_asset_removal,
                )
                if deleted_pipelines:
                    updated_resources.setdefault("deleted_pipelines", []).extend(deleted_pipelines)
                    logger.info(
                        f"Deleted {len(deleted_pipelines)} pipeline(s) for removed assets "
                        f"from share '{item['share_name']}': {deleted_pipelines}"
                    )

            # Step 5.5b: Delete jobs for removed assets
            for item in removed_assets_per_share:
                _resolved_targets_jobs = list(
                    set(item.get("removed_target_assets", [])) | set(item.get("target_assets", []))
                )
                _share_delete_all = False
                _share_cfg_matched: dict = {}
                # Check if any share config has delete_all=True
                for _sc in config.get("share", []):
                    if _sc.get("name") == item["share_name"]:
                        _share_cfg_matched = _sc
                        if _sc.get("delete_all", False):
                            _share_delete_all = True
                        break
                _delta_for_jobs = (_share_cfg_matched.get("delta_share") or {}) if _share_cfg_matched else {}
                _prefix_jobs = (_delta_for_jobs.get("prefix_assetname") or "").strip()
                try:
                    from dbrx_api.workflow.orchestrator.job_flow import delete_jobs_for_removed_assets
                except ImportError:
                    pass  # Job repository / job flow optional in minimal installs
                else:
                    if job_repo_removal_uc:
                        _job_removal_share_id = await _resolve_share_id_for_job_removal(
                            share_repo,
                            share_pack_id,
                            item["share_name"],
                            share_db_entries,
                        )
                        deleted_jobs = await delete_jobs_for_removed_assets(
                            workspace_url=workspace_url,
                            share_name=item["share_name"],
                            removed_assets=item["removed_assets"],
                            target_assets=_resolved_targets_jobs or None,
                            job_repo=job_repo_removal_uc,
                            delete_all=_share_delete_all,
                            share_id=_job_removal_share_id,
                            yaml_jobs=_share_cfg_matched.get("jobs") if _share_cfg_matched else None,
                            ext_catalog_name=str(item.get("ext_catalog_name") or ""),
                            ext_schema_name=str(item.get("ext_schema_name") or ""),
                            prefix_assetname=_prefix_jobs,
                            uc_ctx=uc_ctx_asset_removal,
                        )
                        if deleted_jobs:
                            updated_resources.setdefault("deleted_jobs", []).extend(deleted_jobs)
                            logger.info(
                                f"Deleted {len(deleted_jobs)} job(s) for removed assets "
                                f"from share '{item['share_name']}': {deleted_jobs}"
                            )

            # Build a per-share set of resolved target assets that were removed.
            # Used to defensively scrub share_db_entries before every DB persist
            # so that stale Databricks re-reads or carry-forward logic never
            # re-introduce a revoked target into the database.
            _removed_targets_by_share: dict[str, set[str]] = {}
            for _ritem in removed_assets_per_share:
                _rshare = _ritem["share_name"]
                _rtgts = {t.strip().lower() for t in _ritem.get("removed_target_assets", []) if t}
                _rtgts |= {t.strip().lower() for t in _ritem.get("target_assets", []) if t}
                if _rtgts:
                    _removed_targets_by_share.setdefault(_rshare, set()).update(_rtgts)

            # After pipeline deletions, sync share_db_entries with actual
            # Databricks share state so removed target assets are reflected.
            _affected_shares = {item["share_name"] for item in removed_assets_per_share}
            if _affected_shares:
                for sde in share_db_entries:
                    if sde.get("share_name") in _affected_shares:
                        try:
                            _actual = get_share_objects(
                                share_name=sde["share_name"],
                                dltshr_workspace_url=workspace_url,
                            )
                            sde["share_assets"] = all_share_asset_fqns(_actual)
                        except Exception as _re_err:
                            logger.warning(
                                f"Failed to re-read share objects for "
                                f"'{sde['share_name']}' after removal: {_re_err}"
                            )

            # Defensive scrub: ensure revoked targets are not in share_db_entries
            # even if the Databricks re-read returned stale data.
            _scrub_removed_targets(share_db_entries, _removed_targets_by_share)

            # Persist shares to DB immediately after Databricks success
            if share_db_entries:
                _created_share_names = {e["share_name"] for e in share_db_entries if e.get("action") == "created"}
                share_name_to_id = await persist_shares_to_db(
                    share_db_entries,
                    share_pack_id,
                    share_repo,
                    created_by,
                    removed_targets_by_share=_removed_targets_by_share,
                )
                for _sname, _sid in share_name_to_id.items():
                    if _sname in _created_share_names:
                        persisted_db_ids["share_ids"].append(_sid)
                logger.info(f"Persisted {len(share_name_to_id)} share(s) to DB after Step 5")
        else:
            logger.info("No shares section - skipping share updates")
            await tracker.update("Step 5/11: Skipping shares (not in config)")

        # Build per-share set of removed source assets so Step 6 and Step 7
        # skip pipelines whose source was in share_assets_to_remove.
        _removed_sources_by_share: dict[str, set[str]] = {}
        for _ritem in removed_assets_per_share:
            _rshare = _ritem["share_name"]
            for _rsrc in _ritem.get("removed_assets", []):
                _stripped = _rsrc.strip().lower()
                if _stripped:
                    _removed_sources_by_share.setdefault(_rshare, set()).add(_stripped)

        # Step 6: Ensure pipelines in Databricks, then persist to DB
        if has_shares:
            current_step = "Step 6/11: Updating pipelines"
            await tracker.update(current_step)

            # Filter out pipelines whose source was removed at Step 5.5 so
            # ensure_pipelines does not re-create/update them.
            _shares_config_for_pipelines = config["share"]
            if _removed_sources_by_share:
                import copy

                _shares_config_for_pipelines = copy.deepcopy(config["share"])
                for _sc in _shares_config_for_pipelines:
                    _sname = (_sc.get("name") or "").strip()
                    _removed_srcs = _removed_sources_by_share.get(_sname)
                    if _removed_srcs and _sc.get("pipelines"):
                        _before = len(_sc["pipelines"])
                        _sc["pipelines"] = [
                            p
                            for p in _sc["pipelines"]
                            if (p.get("source_asset") or "").strip().lower() not in _removed_srcs
                        ]
                        _after = len(_sc["pipelines"])
                        if _before != _after:
                            logger.info(
                                f"Share '{_sname}': filtered {_before - _after} pipeline(s) "
                                "whose source is in share_assets_to_remove"
                            )

            await ensure_pipelines(
                workspace_url=workspace_url,
                shares_config=_shares_config_for_pipelines,
                rollback_list=pipeline_rollback_list,
                db_entries=pipeline_db_entries,
                created_resources=updated_resources,
                pipeline_repo=pipeline_repo,
                pipeline_compute_migration_warnings=pipeline_compute_migration_warnings,
            )

            # Persist pipelines to DB immediately after Databricks success.
            # Only track newly created pipeline IDs for DB rollback —
            # soft-deleting a pre-existing pipeline's DB record would
            # incorrectly mark it as deleted even though Databricks rollback
            # already reverted the pipeline itself.
            if pipeline_db_entries:
                _created_pipe_names_before = {
                    e["pipeline_name"] for e in pipeline_db_entries if e.get("action") == "created"
                }
                _pids = await persist_pipelines_to_db(
                    pipeline_db_entries,
                    share_pack_id,
                    share_name_to_id,
                    share_repo,
                    pipeline_repo,
                    created_by,
                    workspace_url=workspace_url,
                )
                for entry in pipeline_db_entries:
                    _pid = entry.get("pipeline_id")
                    if _pid and entry.get("pipeline_name") in _created_pipe_names_before:
                        persisted_db_ids["pipeline_ids"].append(_pid)
                logger.info(f"Persisted {len(_pids)} pipeline(s) to DB after Step 6")
            if share_name_to_id:
                await propagate_share_ids_to_pipelines(share_name_to_id, pipeline_repo, created_by)

            # Step 7: Refresh newly created pipelines and attach TARGET assets to shares.
            # NOTE: From this point onward, failures must NOT trigger rollback.
            past_refresh_point = True

            # Filter out pipeline entries whose target was removed at Step 5/5.5
            # so refresh_and_attach does not re-attach them to the share.
            _pipeline_entries_for_refresh = pipeline_db_entries
            if _removed_targets_by_share:
                _pipeline_entries_for_refresh = [
                    e
                    for e in pipeline_db_entries
                    if e.get("target_table", "").strip().lower()
                    not in _removed_targets_by_share.get(e.get("share_name", ""), set())
                ]
                _skipped = len(pipeline_db_entries) - len(_pipeline_entries_for_refresh)
                if _skipped:
                    logger.info(
                        f"Step 7: filtered {_skipped} pipeline entry(ies) whose " "target was removed at Step 5.5"
                    )

            if _pipeline_entries_for_refresh:
                current_step = "Step 7/11: Refreshing pipelines and attaching target assets to shares"
                await tracker.update(current_step)
                failed_refreshes = await refresh_and_attach_pipeline_targets(
                    workspace_url=workspace_url,
                    pipeline_db_entries=_pipeline_entries_for_refresh,
                    shares_config=config["share"],
                    share_db_entries=share_db_entries,
                    share_rollback_list=share_rollback_list,
                )
                if failed_refreshes:
                    failed_names = [f["pipeline_name"] for f in failed_refreshes]
                    logger.warning(f"Pipeline refresh failures (targets not attached): {failed_names}")

                # Re-persist shares to DB with updated share_assets after attach.
                # Only newly created shares should be tracked for DB rollback —
                # soft-deleting a pre-existing share's DB record during rollback
                # would incorrectly mark it as deleted.
                if share_db_entries:
                    _refresh_share_assets_from_databricks(share_db_entries, workspace_url)
                    _scrub_removed_targets(share_db_entries, _removed_targets_by_share)
                    share_name_to_id = await persist_shares_to_db(
                        share_db_entries,
                        share_pack_id,
                        share_repo,
                        created_by,
                        removed_targets_by_share=_removed_targets_by_share,
                    )
                    _created_share_names_refresh = {
                        e["share_name"] for e in share_db_entries if e.get("action") == "created"
                    }
                    persisted_db_ids["share_ids"] = [
                        sid for sname, sid in share_name_to_id.items() if sname in _created_share_names_refresh
                    ]
                    logger.info("Updated share assets in DB after Step 7 (refresh + attach)")

            await tracker.update("Step 7/11: Pipeline schedules updated")
            logger.info(f"Schedule updates: {len(updated_resources.get('schedules', []))} schedules created/updated")
        else:
            await tracker.update("Step 6/11: Skipping pipelines (not in config)")
            await tracker.update("Step 7/11: Skipping schedules (no pipelines)")

        # Step 6b: Create/update Databricks jobs (no initial run yet)
        job_provisioning_warnings: list = []
        job_db_entries: list = []
        job_repo = None
        has_jobs = has_shares and any(s.get("jobs") for s in config.get("share", []))
        if has_jobs:
            current_step = "Step 6b/11: Creating/updating Databricks jobs"
            await tracker.update(current_step)
            from dbrx_api.workflow.db.repository_job import JobRepository
            from dbrx_api.workflow.orchestrator.job_flow import ensure_jobs

            job_repo = JobRepository(pool) if hasattr(pool, "acquire") else None

            # Sources in share_assets_to_remove must not be reprovisioned in Step 6b when the
            # jobs: block still lists them (same UPDATE run would otherwise recreate deleted jobs).
            skipped_job_sources_by_share: Dict[str, Set[str]] = {}
            for _sc in config.get("share", []):
                _sname = (_sc.get("name") or "").strip()
                if not _sname:
                    continue
                _sar = _sc.get("share_assets_to_remove") or []
                if _sar:
                    skipped_job_sources_by_share[_sname] = {str(x).strip() for x in _sar if str(x).strip()}

            job_warnings, job_errors = await ensure_jobs(
                workspace_url=workspace_url,
                shares_config=config["share"],
                rollback_list=pipeline_rollback_list,
                db_entries=job_db_entries,
                created_resources=updated_resources,
                job_repo=job_repo,
                skipped_sources_by_share=skipped_job_sources_by_share or None,
                share_name_to_id=share_name_to_id or None,
            )
            job_provisioning_warnings = list(job_warnings)
            if job_errors:
                raise ValueError(f"Job provisioning failed:\n" + "\n".join(job_errors))

            # Persist jobs to DB immediately (initial_run_status=PENDING)
            if job_db_entries:
                from dbrx_api.workflow.orchestrator.db_persist import persist_jobs_to_db

                _jids = await persist_jobs_to_db(
                    job_db_entries,
                    share_pack_id,
                    share_name_to_id,
                    share_repo,
                    job_repo,
                    created_by,
                    workspace_url=workspace_url,
                )
                logger.info(f"Persisted {len(_jids)} job(s) to DB after Step 6b (initial_run_status=PENDING)")

        # Step 6c: Run initial jobs and poll in batches of 5
        if has_jobs and job_db_entries:
            current_step = "Step 6c/11: Running initial jobs and polling (batches of 5)"
            await tracker.update(current_step)
            from dbrx_api.workflow.orchestrator.job_flow import run_and_poll_jobs

            run_warnings, failed_runs = await run_and_poll_jobs(
                workspace_url=workspace_url,
                job_db_entries=job_db_entries,
                job_repo=job_repo,
                rollback_list=pipeline_rollback_list,
            )
            job_provisioning_warnings.extend(run_warnings)
            if failed_runs:
                failed_names = [f["job_name"] for f in failed_runs]
                logger.warning(f"Job initial run failures: {failed_names}")

        # Step 6d: Attach job target assets to shares + re-persist shares
        if has_jobs and job_db_entries:
            current_step = "Step 6d/11: Attaching job target assets to shares"
            await tracker.update(current_step)
            from dbrx_api.workflow.orchestrator.job_flow import attach_job_targets_to_shares

            job_attach_failures = await attach_job_targets_to_shares(
                workspace_url=workspace_url,
                job_db_entries=job_db_entries,
                share_db_entries=share_db_entries,
                share_rollback_list=share_rollback_list,
                job_repo=job_repo,
            )
            if job_attach_failures:
                _fail_names = [f["job_name"] for f in job_attach_failures]
                logger.warning(f"Job target attachment failures: {_fail_names}")
                job_provisioning_warnings.extend(
                    [f"Job '{f['job_name']}': {f['message']}" for f in job_attach_failures]
                )

            # Re-persist shares to DB with updated share_assets (scrub removed targets)
            if share_db_entries:
                _refresh_share_assets_from_databricks(share_db_entries, workspace_url)
                _scrub_removed_targets(share_db_entries, _removed_targets_by_share)
                share_name_to_id = await persist_shares_to_db(
                    share_db_entries,
                    share_pack_id,
                    share_repo,
                    created_by,
                    removed_targets_by_share=_removed_targets_by_share,
                )
                logger.info("Updated share assets in DB after Step 6d (job target attach)")

        # Step 8: Apply deferred D2O token operations (rotation, expiry).
        # These run AFTER all other Databricks ops so that rollback of
        # recipients/shares/pipelines stays clean if those fail first.
        token_warnings: list[str] = []
        if deferred_token_ops:
            current_step = "Step 8/11: Applying D2O token operations (rotation/expiry)"
            await tracker.update(current_step)
            token_warnings = apply_deferred_token_operations(
                deferred_token_ops, workspace_url, activation_token_entries, recipient_db_entries
            )

        from dbrx_api.workflow.email.sharepack_notifier import resolve_d2o_configurator_emails

        _d2o_cfg_emails = await resolve_d2o_configurator_emails(pool, config.get("metadata") or {})
        if _d2o_cfg_emails and recipient_db_entries:
            for _re in recipient_db_entries:
                if not _re.get("configurator_emails"):
                    _re["configurator_emails"] = list(_d2o_cfg_emails)

        # Persist activation tokens to DB after token ops
        if activation_token_entries:
            current_step = "Step 9/11: Persisting activation tokens to database"
            await tracker.update(current_step)
            _tids, _email_warns = await persist_activation_tokens_to_db(
                activation_token_entries,
                recipient_db_entries,
                activation_token_repo,
                created_by,
                settings=settings,
            )
            persisted_db_ids["activation_token_ids"].extend(_tids)
            token_warnings.extend(_email_warns)
            logger.info(f"Persisted {len(_tids)} activation token(s) to DB after Step 8")
        else:
            await tracker.update("Step 9/11: No activation tokens to persist")

        # Step 10: Pipeline cleanup — DISABLED for UPDATE strategy.
        # cleanup_orphaned_pipelines compares pipeline source_assets against
        # share_assets, but our governance rule ensures source assets are NEVER
        # in shares (only target assets are attached).  This causes the cleanup
        # to incorrectly treat every pipeline as orphaned and delete it.
        # Step 5.5 (delete_pipelines_for_removed_assets) already handles
        # explicit removals, and step 6 (ensure_pipelines) handles updates.
        current_step = "Step 10/11: Skipping orphan cleanup (UPDATE strategy)"
        await tracker.update(current_step)
        logger.info(
            "Skipping cleanup_orphaned_pipelines for UPDATE strategy — "
            "pipeline deletions are handled explicitly via share_assets_to_remove at step 5.5"
        )

        # Determine if any changes were made
        # Check if all db_entries have action='unchanged' (no changes)
        all_unchanged = True
        total_created = 0
        total_updated = 0

        for entry in recipient_db_entries:
            action = entry.get("action", "")
            if action == "created":
                total_created += 1
                all_unchanged = False
            elif action == "updated":
                total_updated += 1
                all_unchanged = False

        for entry in share_db_entries:
            action = entry.get("action", "")
            if action == "created":
                total_created += 1
                all_unchanged = False
            elif action == "updated":
                total_updated += 1
                all_unchanged = False

        for entry in pipeline_db_entries:
            action = entry.get("action", "")
            if action == "created":
                total_created += 1
                all_unchanged = False
            elif action == "updated":
                total_updated += 1
                all_unchanged = False

        for entry in job_db_entries:
            action = entry.get("action", "")
            if action in ("created", "upgrade_new", "reuse"):
                total_created += 1
                all_unchanged = False
            elif action == "updated":
                total_updated += 1
                all_unchanged = False

        # Collect all warnings from provisioning steps
        all_warnings = (
            list(recipient_warnings)
            + token_warnings
            + job_provisioning_warnings
            + list(pipeline_compute_migration_warnings)
        )

        # Build actionable warnings for any pipeline refresh/attachment failures
        num_refresh_failures = len(failed_refreshes)
        if num_refresh_failures:
            refresh_warnings = _build_refresh_failure_warnings(failed_refreshes)
            retry_msg = _build_retry_yaml_message(failed_refreshes, config)
            refresh_warnings.append(retry_msg)
            all_warnings.extend(refresh_warnings)
            logger.warning(
                f"Share pack {share_pack_id}: {num_refresh_failures} pipeline(s) failed "
                "refresh/attachment — completing with warnings"
            )
            logger.info(
                f"Updated: {len(updated_resources['recipients'])} recipients, "
                f"{len(updated_resources['shares'])} shares, "
                f"{len(updated_resources['pipelines'])} pipelines, "
                f"{len(updated_resources['schedules'])} schedules"
            )

        # Mark as completed (with warnings if any)
        if all_unchanged:
            completion_message = "Already up to date with share pack data"
            logger.info(f"Share pack {share_pack_id} is already up to date - no changes needed")
            if all_warnings:
                await tracker.complete_with_warnings(completion_message, all_warnings)
            else:
                await tracker.complete(completion_message)
        else:
            completion_message = f"Completed ({total_created} created, {total_updated} updated)"
            logger.success(f"Share pack {share_pack_id} updated successfully")
            logger.info(
                f"Updated: {len(updated_resources['recipients'])} recipients, "
                f"{len(updated_resources['shares'])} shares, "
                f"{len(updated_resources['pipelines'])} pipelines, "
                f"{len(updated_resources['schedules'])} schedules"
            )
            if all_warnings:
                await tracker.complete_with_warnings(completion_message, all_warnings)
            else:
                await tracker.complete(completion_message)

        # Send email notification
        try:
            from dbrx_api.workflow.email.sharepack_notifier import notify_sharepack_result

            await notify_sharepack_result(
                pool,
                share_pack,
                "COMPLETED",
                "UPDATE",
                all_warnings,
                created_resources=updated_resources,
                settings=settings,
            )
        except Exception as email_err:
            logger.warning(f"Failed to send share pack email: {email_err}")

    except Exception as e:
        if past_refresh_point:
            # ── POST-REFRESH FAILURE: Do NOT rollback ──────────────────────────
            # Shares, recipients, and pipelines are valid Databricks resources.
            # Persist what we have to the database, then mark as FAILED with
            # detailed retry instructions.
            logger.warning(
                f"Failure after pipeline refresh step for {share_pack_id}: {e}. "
                "Skipping rollback — persisting updated resources to database."
            )
            logger.error(f"Post-refresh failure detail: {e}", exc_info=True)
            logger.warning(f"Resources updated before failure: {updated_resources}")

            # Post-refresh: DB records were already persisted incrementally.
            # Best-effort: persist any remaining activation tokens not yet saved.
            try:
                if deferred_token_ops:
                    try:
                        apply_deferred_token_operations(
                            deferred_token_ops, workspace_url, activation_token_entries, recipient_db_entries
                        )
                    except Exception as tok_err:
                        logger.warning(f"Deferred token ops failed during post-refresh recovery: {tok_err}")

                if activation_token_entries and not persisted_db_ids["activation_token_ids"]:
                    _tids, _email_warns = await persist_activation_tokens_to_db(
                        activation_token_entries,
                        recipient_db_entries,
                        activation_token_repo,
                        created_by,
                        settings=settings,
                    )
                    persisted_db_ids["activation_token_ids"].extend(_tids)
                    token_warnings.extend(_email_warns)
                logger.info("Post-refresh recovery: incremental DB state is consistent.")
            except Exception as db_err:
                logger.error(f"Post-refresh recovery persist failed: {db_err}", exc_info=True)

            retry_msg = _build_retry_yaml_message(failed_refreshes, config)
            error_detail = (
                f"Update partially completed for {share_pack_id}.\n"
                f"Failure at: {current_step}\n"
                f"Error: {e}\n\n"
                f"{retry_msg}"
            )
            await tracker.fail(error_detail, current_step or "Post-refresh failure")
            try:
                from dbrx_api.workflow.email.sharepack_notifier import notify_sharepack_result

                await notify_sharepack_result(
                    pool,
                    share_pack,
                    "FAILED",
                    "UPDATE",
                    all_warnings,
                    error_message=str(e),
                    created_resources=updated_resources,
                    settings=settings,
                )
            except Exception as notify_err:
                logger.warning(
                    "Failed to send share pack failure email (post-refresh): {}",
                    notify_err,
                    exc_info=True,
                )
            raise

        # ── PRE-REFRESH FAILURE: Full rollback (Databricks + DB) ─────────
        await tracker.fail(str(e), current_step or "Provisioning failed")
        try:
            from dbrx_api.workflow.email.sharepack_notifier import notify_sharepack_result

            await notify_sharepack_result(
                pool,
                share_pack,
                "FAILED",
                "UPDATE",
                [],
                error_message=str(e),
                settings=settings,
            )
        except Exception as notify_err:
            logger.warning(
                "Failed to send share pack failure email (pre-refresh): {}",
                notify_err,
                exc_info=True,
            )
        logger.error(f"Update failed for {share_pack_id}: {e}", exc_info=True)
        logger.warning(f"Resources updated before failure: {updated_resources}")

        # Rollback DB records that were already persisted (soft-delete in reverse order)
        _has_db_rollback = any(persisted_db_ids[k] for k in persisted_db_ids)
        if _has_db_rollback:
            logger.info("Rolling back persisted DB records (soft-delete)...")
            for pid in persisted_db_ids["pipeline_ids"]:
                try:
                    await pipeline_repo.soft_delete(pid, "orchestrator", "Rollback: update failed")
                    logger.info(f"DB rollback: soft-deleted pipeline {pid}")
                except Exception as db_rb_err:
                    logger.warning(f"DB rollback failed for pipeline {pid}: {db_rb_err}")
            for sid in persisted_db_ids["share_ids"]:
                try:
                    await share_repo.soft_delete(sid, "orchestrator", "Rollback: update failed")
                    logger.info(f"DB rollback: soft-deleted share {sid}")
                except Exception as db_rb_err:
                    logger.warning(f"DB rollback failed for share {sid}: {db_rb_err}")
            for rid in persisted_db_ids["recipient_ids"]:
                try:
                    await recipient_repo.soft_delete(rid, "orchestrator", "Rollback: update failed")
                    logger.info(f"DB rollback: soft-deleted recipient {rid}")
                except Exception as db_rb_err:
                    logger.warning(f"DB rollback failed for recipient {rid}: {db_rb_err}")
            for tid in persisted_db_ids["activation_token_ids"]:
                try:
                    await activation_token_repo.soft_delete(tid, "orchestrator", "Rollback: update failed")
                    logger.info(f"DB rollback: soft-deleted activation token {tid}")
                except Exception as db_rb_err:
                    logger.warning(f"DB rollback failed for activation token {tid}: {db_rb_err}")
            logger.info("DB rollback complete.")

        # Rollback Databricks resources
        has_rollback = bool(pipeline_rollback_list or share_rollback_list or recipient_rollback_list)
        if has_rollback:
            logger.info(
                f"Starting rollback: {len(pipeline_rollback_list)} pipeline(s), "
                f"{len(share_rollback_list)} share(s), "
                f"{len(recipient_rollback_list)} recipient(s). "
                "This may take a minute — Databricks API calls are in progress..."
            )

        if pipeline_rollback_list:
            # Separate job rollback items (dicts with type="job") from pipeline rollback items (tuples)
            job_rollback_items = [i for i in pipeline_rollback_list if isinstance(i, dict) and i.get("type") == "job"]
            pipeline_only_rollback = [
                i for i in pipeline_rollback_list if not (isinstance(i, dict) and i.get("type") == "job")
            ]

            if pipeline_only_rollback:
                logger.info("Rolling back pipeline changes in Databricks...")
                try:
                    await asyncio.wait_for(
                        asyncio.to_thread(_rollback_pipelines, pipeline_only_rollback, workspace_url),
                        timeout=120,
                    )
                    logger.info("Pipeline rollback complete.")
                except asyncio.TimeoutError:
                    logger.error(
                        "Pipeline rollback timed out after 120s — some pipeline changes may not have been reverted."
                    )
                except Exception as rb_err:
                    logger.error(f"Pipeline rollback failed: {rb_err}", exc_info=True)

            if job_rollback_items:
                logger.info(f"Rolling back {len(job_rollback_items)} job(s) in Databricks...")
                for item in reversed(job_rollback_items):
                    try:
                        from dbrx_api.workflow.orchestrator.job_flow import _delete_databricks_job

                        _delete_databricks_job(workspace_url, item["databricks_job_id"])
                        logger.info(f"Rolled back job '{item.get('job_name', '?')}'")
                    except Exception as job_rb_err:
                        logger.error(f"Job rollback failed for '{item.get('job_name', '?')}': {job_rb_err}")
                logger.info("Job rollback complete.")

        if share_rollback_list:
            logger.info("Rolling back share changes in Databricks...")
            try:
                await asyncio.wait_for(
                    asyncio.to_thread(_rollback_shares, share_rollback_list, workspace_url),
                    timeout=120,
                )
                logger.info("Share rollback complete.")
            except asyncio.TimeoutError:
                logger.error("Share rollback timed out after 120s — some share changes may not have been reverted.")
            except Exception as rb_err:
                logger.error(f"Share rollback failed: {rb_err}", exc_info=True)

        if recipient_rollback_list:
            logger.info("Rolling back recipient changes in Databricks...")
            try:
                await asyncio.wait_for(
                    asyncio.to_thread(_rollback_recipients, recipient_rollback_list, workspace_url),
                    timeout=120,
                )
                logger.info("Recipient rollback complete.")
            except asyncio.TimeoutError:
                logger.error(
                    "Recipient rollback timed out after 120s — some recipient changes may not have been reverted."
                )
            except Exception as rb_err:
                logger.error(f"Recipient rollback failed: {rb_err}", exc_info=True)

        if has_rollback:
            logger.info("All rollback operations finished.")

        raise


async def _update_pipelines_and_schedules(
    workspace_url: str,
    shares: List[Dict],
    updated_resources: Dict,
    pipeline_repo: PipelineRepository,
    share_repo: ShareRepository,
    share_pack_id: UUID,
    created_db_records: Dict,
):
    """Update pipeline configurations and schedules with database tracking."""
    for share_config in shares:
        share_name = share_config["name"]

        if "pipelines" not in share_config:
            logger.debug(f"No pipelines specified for {share_name}, skipping")
            continue

        pipelines = share_config.get("pipelines", [])
        logger.info(f"Checking {len(pipelines)} pipelines for share {share_name}")

        for pipeline_config in pipelines:
            pipeline_name = pipeline_config["name_prefix"]

            try:
                # Check if pipeline exists
                pipelines_list = list_pipelines_with_search_criteria(
                    dltshr_workspace_url=workspace_url,
                    filter_expr=pipeline_name,
                )

                pipeline_id = None
                for pipeline in pipelines_list:
                    if pipeline.name == pipeline_name:
                        pipeline_id = pipeline.pipeline_id
                        break

                if not pipeline_id:
                    # UPDATE strategy should NOT create new pipelines - only update existing ones
                    error_msg = (
                        f"Pipeline '{pipeline_name}' does not exist in Databricks. "
                        f"UPDATE strategy can only modify existing pipelines. "
                        f"Use NEW strategy to create pipelines, or remove this pipeline from the YAML."
                    )
                    logger.error(error_msg)
                    raise ValueError(error_msg)

                logger.info(f"Found existing pipeline: {pipeline_name} (id: {pipeline_id})")

                # Update pipeline configuration if needed
                await _update_pipeline_configuration(
                    workspace_url,
                    pipeline_name,
                    pipeline_id,
                    pipeline_config,
                    share_config,  # Pass the entire share config for delta_share access
                    updated_resources,
                )

                # Update schedule if present
                if "schedule" in pipeline_config:
                    logger.info(f"Processing schedule for pipeline {pipeline_name}")
                    await _update_pipeline_schedule(
                        workspace_url,
                        pipeline_name,
                        pipeline_id,
                        pipeline_config,
                        updated_resources,
                    )
                else:
                    logger.warning(f"No schedule found in config for pipeline {pipeline_name}")

            except Exception as e:
                logger.error(f"Failed to update pipeline {pipeline_name}: {e}")
                raise  # Re-raise exception to fail the entire provisioning process


async def _create_pipeline(
    workspace_url: str,
    pipeline_name: str,
    pipeline_config: Dict,
    share_config: Dict,
    updated_resources: Dict,
    pipeline_repo: PipelineRepository,
    share_repo: ShareRepository,
    share_pack_id: UUID,
    created_db_records: Dict,
) -> str | None:
    """Create a new pipeline and track in database."""
    try:
        # Extract source and target assets
        source_asset = pipeline_config.get("source_asset")
        target_asset = pipeline_config.get("target_asset")

        if not source_asset:
            error_msg = f"Missing source_asset for pipeline {pipeline_name}"
            logger.error(error_msg)
            raise ValueError(error_msg)

        # Default target_asset to source table name if not specified
        if not target_asset:
            target_asset = source_asset.split(".")[-1]

        # Get catalog and schema (pipeline-level overrides or share-level defaults)
        delta_share = share_config.get("delta_share", {})
        ext_catalog = pipeline_config.get("ext_catalog_name") or delta_share.get("ext_catalog_name")
        ext_schema = pipeline_config.get("ext_schema_name") or delta_share.get("ext_schema_name")

        if not ext_catalog or not ext_schema:
            error_msg = f"Missing ext_catalog_name or ext_schema_name for pipeline {pipeline_name}. Provide in pipeline config or share delta_share section."
            logger.error(error_msg)
            raise ValueError(error_msg)

        _ensure_pipeline_catalog_and_schema(workspace_url, pipeline_name, pipeline_config, share_config)

        # Build configuration
        configuration = {
            "pipelines.source_table": source_asset,
            "pipelines.target_table": target_asset,
            "pipelines.keys": pipeline_config.get("key_columns", ""),
            "pipelines.scd_type": pipeline_config.get("scd_type", "2"),
            "pipelines.sequence_by": DEFAULT_DLT_PIPELINE_SEQUENCE_BY,
            "pipelines.delete_expr": DEFAULT_DLT_PIPELINE_DELETE_EXPR,
        }

        if "apply_changes" in pipeline_config:
            configuration["pipelines.apply_changes"] = str(pipeline_config["apply_changes"]).lower()

        logger.info(f"Creating pipeline: {pipeline_name} (source: {source_asset}, target: {target_asset})")

        # Merge notification + notification_to_add into a single deduplicated list
        _base_notifs = pipeline_config.get("notification", [])
        _to_add_notifs = pipeline_config.get("notification_to_add") or []
        _merged_notifs = list(dict.fromkeys(_base_notifs + _to_add_notifs))

        # Dispatch to serverless or cluster SDK
        if pipeline_config.get("serverless", True):
            result = create_dlt_pipeline_serverless(
                dltshr_workspace_url=workspace_url,
                pipeline_name=pipeline_name,
                target_catalog_name=ext_catalog,
                target_schema_name=ext_schema,
                configuration=configuration,
                notifications_list=_merged_notifs,
                tags=pipeline_config.get("tags", {}),
                serverless=True,
            )
        else:
            result = create_dlt_pipeline_cluster(
                dltshr_workspace_url=workspace_url,
                pipeline_name=pipeline_name,
                target_catalog_name=ext_catalog,
                target_schema_name=ext_schema,
                configuration=configuration,
                notifications_list=_merged_notifs,
                tags=pipeline_config.get("tags", {}),
                cluster_config=pipeline_config.get("cluster_config"),
            )

        if isinstance(result, str):
            error_msg = f"Failed to create pipeline {pipeline_name}: {result}"
            logger.error(error_msg)
            raise RuntimeError(error_msg)

        logger.success(f"Created pipeline: {pipeline_name}")
        updated_resources["pipelines"].append(f"{pipeline_name} (created)")

        # Track in database
        try:
            # Get share_id from database using share_name
            share_name = share_config["name"]
            share_records = await share_repo.list_by_share_pack(share_pack_id)
            share_id = None
            for share_record in share_records:
                if share_record["share_name"] == share_name:
                    share_id = share_record["share_id"]
                    break

            if not share_id:
                logger.warning(f"Could not find share_id for {share_name}, skipping pipeline database tracking")
            else:
                pipeline_id_db = uuid4()

                # Extract schedule info
                schedule = pipeline_config.get("schedule", {})
                cron_expr = ""
                timezone = "UTC"
                schedule_type = "CRON"

                if isinstance(schedule, dict):
                    cron_expr = schedule.get("cron", "")
                    timezone = schedule.get("timezone", "UTC")
                elif isinstance(schedule, str):
                    schedule_type = schedule.upper()

                try:
                    await pipeline_repo.create_from_config(
                        pipeline_id=pipeline_id_db,
                        share_id=share_id,
                        share_pack_id=share_pack_id,
                        pipeline_name=pipeline_name,
                        databricks_pipeline_id=result.pipeline_id,
                        source_table=source_asset,
                        target_table=f"{ext_catalog}.{ext_schema}.{target_asset}",
                        scd_type=pipeline_config.get("scd_type", "2"),
                        key_columns=pipeline_config.get("key_columns", ""),
                        schedule_type=schedule_type,
                        cron_expression=cron_expr,
                        timezone=timezone,
                        serverless=pipeline_config.get("serverless", False),
                        cluster_config=pipeline_config.get("cluster_config"),
                        tags=pipeline_config.get("tags", {}),
                        notification_emails=_merged_notifs,
                        created_by="orchestrator",
                    )
                    logger.debug(f"Tracked pipeline {pipeline_name} in database (id: {pipeline_id_db})")
                except Exception as db_error:
                    logger.warning(
                        f"Failed to track pipeline {pipeline_name} in database (UPDATE strategy - object should exist): {db_error}"
                    )
                created_db_records["pipelines"].append(pipeline_id_db)
        except Exception as db_error:
            logger.warning(
                f"Failed to track pipeline {pipeline_name} in database (UPDATE strategy - object should exist): {db_error}"
            )

        # Return Databricks pipeline_id
        return result.pipeline_id

    except Exception as e:
        logger.error(f"Failed to create pipeline {pipeline_name}: {e}")
        raise  # Re-raise exception to fail the entire provisioning process


async def _update_pipeline_configuration(
    workspace_url: str,
    pipeline_name: str,
    pipeline_id: str,
    pipeline_config: Dict,
    share_config: Dict,
    updated_resources: Dict,
):
    """
    Update pipeline configuration - ONLY mutable fields.

    Immutable fields (will raise error if changed):
    - source_asset (source table)
    - scd_type

    Mutable fields (can be updated):
    - target_asset (target table name)
    - key_columns (validated against source table schema)
    - notifications
    - serverless
    - tags
    """
    try:
        # Get existing pipeline details
        from dbrx_api.jobs.dbrx_pipelines import get_pipeline_by_name
        from dbrx_api.jobs.dbrx_pipelines import validate_pipeline_keys

        existing_pipeline = get_pipeline_by_name(workspace_url, pipeline_name)

        if isinstance(existing_pipeline, str):
            error_msg = f"Failed to get existing pipeline {pipeline_name}: {existing_pipeline}"
            logger.error(error_msg)
            raise RuntimeError(error_msg)

        if not existing_pipeline or not existing_pipeline.spec:
            error_msg = f"Pipeline {pipeline_name} exists but has no spec"
            logger.error(error_msg)
            raise RuntimeError(error_msg)

        # Extract existing configuration
        existing_config = dict(existing_pipeline.spec.configuration) if existing_pipeline.spec.configuration else {}
        existing_source = existing_config.get("pipelines.source_table")
        existing_scd_type = existing_config.get("pipelines.scd_type")
        existing_keys = existing_config.get("pipelines.keys")

        logger.info(
            f"Existing pipeline config: source={existing_source}, scd_type={existing_scd_type}, keys={existing_keys}"
        )

        # Extract new configuration values
        new_source = pipeline_config.get("source_asset")
        new_target = pipeline_config.get("target_asset")
        new_scd_type = pipeline_config.get("scd_type")
        new_keys = pipeline_config.get("key_columns")

        # VALIDATION 1: Prevent source_asset changes (immutable)
        if new_source and existing_source and new_source != existing_source:
            error_msg = (
                f"Cannot change source_asset for existing pipeline '{pipeline_name}'. "
                f"Existing: '{existing_source}', Requested: '{new_source}'. "
                f"Source asset is immutable - delete and recreate the pipeline if you need to change it."
            )
            logger.error(error_msg)
            raise ValueError(error_msg)

        # VALIDATION 2: Prevent scd_type changes (immutable)
        if new_scd_type and existing_scd_type and new_scd_type != existing_scd_type:
            error_msg = (
                f"Cannot change scd_type for existing pipeline '{pipeline_name}'. "
                f"Existing: '{existing_scd_type}', Requested: '{new_scd_type}'. "
                f"SCD type is immutable - delete and recreate the pipeline if you need to change it."
            )
            logger.error(error_msg)
            raise ValueError(error_msg)

        # VALIDATION 3: Validate key_columns if changed
        if new_keys and existing_keys and new_keys != existing_keys:
            logger.info(
                f"Key columns changed for {pipeline_name}: '{existing_keys}' → '{new_keys}', validating against source table"
            )

            # Use existing source (since we can't change it)
            source_table = existing_source or new_source

            if not source_table:
                error_msg = f"Cannot validate key_columns for {pipeline_name} - no source_asset found"
                logger.error(error_msg)
                raise ValueError(error_msg)

            # Get workspace client for validation
            from datetime import datetime
            from datetime import timezone

            from databricks.sdk import WorkspaceClient
            from dbrx_api.dbrx_auth.token_gen import get_auth_token

            session_token = get_auth_token(datetime.now(timezone.utc))[0]
            w_client = WorkspaceClient(host=workspace_url, token=session_token)

            # Validate keys against source table schema
            keys_validation = validate_pipeline_keys(
                w_client=w_client,
                source_table=source_table,
                keys=new_keys,
            )

            if not keys_validation["success"]:
                error_msg = (
                    f"Invalid key_columns for pipeline '{pipeline_name}': {keys_validation['message']}. "
                    f"Invalid keys: {keys_validation['invalid_keys']}"
                )
                logger.error(error_msg)
                raise ValueError(error_msg)

            logger.info(f"Key columns validation passed for {pipeline_name}: {keys_validation['valid_keys']}")

        # Build updated configuration (only mutable fields)
        configuration = existing_config.copy()  # Start with existing config

        # Update target_table if provided
        if new_target:
            configuration["pipelines.target_table"] = new_target
            logger.info(f"Updating target_table: {new_target}")

        # Update key_columns if provided and validated
        if new_keys:
            configuration["pipelines.keys"] = new_keys
            logger.info(f"Updating key_columns: {new_keys}")

        # Get catalog and schema (pipeline-level overrides or share-level defaults)
        delta_share = share_config.get("delta_share", {})
        ext_catalog = (
            pipeline_config.get("ext_catalog_name")
            or delta_share.get("ext_catalog_name")
            or existing_pipeline.spec.catalog
        )
        ext_schema = (
            pipeline_config.get("ext_schema_name")
            or delta_share.get("ext_schema_name")
            or existing_pipeline.spec.target
        )

        _ensure_pipeline_catalog_and_schema(workspace_url, pipeline_name, pipeline_config, share_config)

        logger.info(f"Updating pipeline configuration for {pipeline_name}")
        logger.debug(f"Updated configuration: {configuration}")

        # Extract libraries from existing pipeline (required by Databricks)
        libraries = existing_pipeline.spec.libraries if existing_pipeline.spec else None
        if not libraries:
            logger.warning(f"No libraries found in existing pipeline {pipeline_name}")

        # Build notifications list (merge notification + notification_to_add)
        notifications_list = pipeline_config.get("notification", [])
        _to_add = pipeline_config.get("notification_to_add") or []
        _merged_notif_list = list(dict.fromkeys(notifications_list + _to_add))
        notifications = None
        if _merged_notif_list:
            from databricks.sdk.service.pipelines import Notifications

            notifications = [
                Notifications(
                    email_recipients=_merged_notif_list,
                    alerts=[
                        "on-update-failure",
                        "on-update-fatal-failure",
                        "on-update-success",
                        "on-flow-failure",
                    ],
                )
            ]

        # Update pipeline configuration
        desired_serverless = pipeline_config.get("serverless")
        desired_cluster_config = pipeline_config.get("cluster_config") if desired_serverless is False else None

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
            serverless=desired_serverless,
            cluster_config=desired_cluster_config,
        )

        if isinstance(result, str):
            error_msg = f"Failed to update pipeline config for {pipeline_name}: {result}"
            logger.error(error_msg)
            raise RuntimeError(error_msg)
        else:
            logger.success(f"Updated configuration for pipeline: {pipeline_name}")
            updated_resources["pipelines"].append(f"{pipeline_name} (config)")

    except Exception as e:
        logger.error(f"Failed to update pipeline configuration for {pipeline_name}: {e}")
        raise  # Re-raise exception to fail the entire provisioning process


async def _update_pipeline_schedule(
    workspace_url: str,
    pipeline_name: str,
    pipeline_id: str,
    pipeline_config: Dict,
    updated_resources: Dict,
):
    """
    Update, add, or remove schedule for a pipeline.

    Supports four operations:
    1. **Remove**: ``{"action": "remove"}`` — deletes schedule jobs (DB row updated via ``ensure_pipelines``)
    2. **Pause**: ``{"action": "pause"}`` — pauses the Databricks schedule job (cron retained)
    3. **Add**: cron dict — creates new schedule (if none exists)
    4. **Update**: cron dict — updates existing schedule (if exists)

    Examples:
        # Remove schedule
        schedule:
          action: "remove"

        # Pause schedule
        schedule:
          action: "pause"

        # Add or update schedule
        schedule:
          cron: "0 0 0 * * ?"
          timezone: "UTC"
    """
    schedule = pipeline_config.get("schedule")

    if not schedule:
        logger.debug(f"No schedule config for {pipeline_name}, skipping schedule management")
        return

    try:
        # Get existing schedules for this pipeline
        schedules = list_schedules(
            dltshr_workspace_url=workspace_url,
            pipeline_id=pipeline_id,
        )

        if isinstance(schedule, dict):
            _sched_action = str(schedule.get("action") or "").strip().lower()
        else:
            _sched_action = ""

        if isinstance(schedule, dict) and _sched_action == "remove":
            if not schedules:
                logger.info(f"No schedules to remove for {pipeline_name}")
                return

            # Remove all schedules for this pipeline
            logger.info(f"Removing all schedules for {pipeline_name} ({len(schedules)} schedule(s))")
            from dbrx_api.jobs.dbrx_schedule import delete_schedule_for_pipeline

            result = delete_schedule_for_pipeline(
                dltshr_workspace_url=workspace_url,
                pipeline_id=pipeline_id,
            )

            # Check for success messages (deleted, successfully) or "no schedules found" (benign)
            if (
                "deleted" in result.lower()
                or "successfully" in result.lower()
                or "no schedules found" in result.lower()
            ):
                logger.success(f"Removed schedules for {pipeline_name}: {result}")
                updated_resources["schedules"].append(f"{pipeline_name} (removed)")
            elif "error" in result.lower():
                # Only raise if it's an actual error, not "no schedules found"
                error_msg = f"Failed to remove schedules for {pipeline_name}: {result}"
                logger.error(error_msg)
                raise RuntimeError(error_msg)
            else:
                # Unknown result - log and continue (don't fail)
                logger.warning(f"Schedule removal result for {pipeline_name}: {result}")
                updated_resources["schedules"].append(f"{pipeline_name} (removal attempted)")
            return

        if isinstance(schedule, dict) and _sched_action == "pause":
            if not schedules:
                logger.warning(f"No Databricks schedule job to pause for {pipeline_name}")
                return
            pause_job_id = str(schedules[0].get("job_id") or "")
            pr = pause_schedule(
                dltshr_workspace_url=workspace_url,
                job_id=pause_job_id,
                paused=True,
            )
            if isinstance(pr, str):
                raise RuntimeError(f"Failed to pause schedule for {pipeline_name}: {pr}")
            logger.success(f"Paused schedule for {pipeline_name} (job_id={pause_job_id})")
            updated_resources["schedules"].append(f"{pipeline_name} (paused)")
            return

        # Extract cron and timezone from schedule config
        if isinstance(schedule, dict):
            # Handle both v1.0 and v2.0 schedule formats
            new_cron = schedule.get("cron")
            new_timezone = schedule.get("timezone", "UTC")

            # v1.0 format: schedule has source_asset as key with nested cron/timezone
            if not new_cron:
                schedule_keys = [k for k in schedule.keys() if k not in ["cron", "timezone", "action"]]
                if len(schedule_keys) == 1:
                    source_asset_key = schedule_keys[0]
                    nested_schedule = schedule[source_asset_key]
                    if isinstance(nested_schedule, dict):
                        new_cron = nested_schedule.get("cron")
                        new_timezone = nested_schedule.get("timezone", "UTC")
                        logger.info(f"[v1.0 FORMAT] Extracted cron from nested schedule for {pipeline_name}")
                    elif isinstance(nested_schedule, str) and nested_schedule.lower() == "continuous":
                        logger.warning(f"[v1.0 FORMAT] Continuous schedule not yet supported for {pipeline_name}")
                        return

            if not new_cron:
                logger.warning(f"No cron expression found in schedule config for {pipeline_name}, skipping")
                return

            # Case 1: No existing schedules - CREATE new schedule
            if not schedules:
                logger.info(f"No schedule found for {pipeline_name}, creating new one")
                await _create_schedule(workspace_url, pipeline_name, pipeline_id, schedule, pipeline_config)
                updated_resources["schedules"].append(f"{pipeline_name} (created)")
                return

            # Case 2: Existing schedule(s) - UPDATE existing schedule
            job_id = schedules[0]["job_id"]
            job_name = schedules[0]["job_name"]
            existing_cron = schedules[0].get("cron_schedule", {})

            logger.info(f"Found existing schedule for {pipeline_name} (job: {job_name}), checking for updates")

            # Check if cron expression changed
            cron_changed = existing_cron.get("cron_expression") != new_cron
            timezone_changed = existing_cron.get("timezone") != new_timezone

            if cron_changed:
                logger.info(
                    f"Updating cron for {pipeline_name}: '{existing_cron.get('cron_expression')}' → '{new_cron}'"
                )
                result = update_schedule_for_pipeline(
                    dltshr_workspace_url=workspace_url,
                    job_id=job_id,
                    cron_expression=new_cron,
                )
                if isinstance(result, str) and "success" in result.lower():
                    logger.success(f"Updated cron for {pipeline_name}: {new_cron}")
                    updated_resources["schedules"].append(f"{pipeline_name} (cron updated)")
                elif isinstance(result, str):
                    error_msg = f"Failed to update cron for {pipeline_name}: {result}"
                    logger.error(error_msg)
                    raise RuntimeError(error_msg)
                else:
                    logger.success(f"Updated cron for {pipeline_name}: {new_cron}")
                    updated_resources["schedules"].append(f"{pipeline_name} (cron updated)")

            if timezone_changed:
                logger.info(
                    f"Updating timezone for {pipeline_name}: '{existing_cron.get('timezone')}' → '{new_timezone}'"
                )
                result = update_timezone_for_schedule(
                    dltshr_workspace_url=workspace_url,
                    job_id=job_id,
                    time_zone=new_timezone,
                )
                if isinstance(result, str) and "success" in result.lower():
                    logger.success(f"Updated timezone for {pipeline_name}: {new_timezone}")
                    updated_resources["schedules"].append(f"{pipeline_name} (timezone updated)")
                elif isinstance(result, str):
                    error_msg = f"Failed to update timezone for {pipeline_name}: {result}"
                    logger.error(error_msg)
                    raise RuntimeError(error_msg)
                else:
                    logger.success(f"Updated timezone for {pipeline_name}: {new_timezone}")
                    updated_resources["schedules"].append(f"{pipeline_name} (timezone updated)")

            if not cron_changed and not timezone_changed:
                logger.info(f"Schedule for {pipeline_name} unchanged (cron: {new_cron}, timezone: {new_timezone})")

        elif isinstance(schedule, str) and schedule.lower() == "continuous":
            logger.warning(f"Continuous schedules not yet supported for {pipeline_name}")

    except Exception as e:
        logger.error(f"Failed to update schedule for {pipeline_name}: {e}")
        raise  # Re-raise exception to fail the entire provisioning process


async def _create_schedule(
    workspace_url: str,
    pipeline_name: str,
    pipeline_id: str,
    schedule: Any,
    pipeline_config: Dict,
):
    """Create a new schedule for a pipeline."""
    logger.info(
        f"Attempting to create schedule for {pipeline_name}, schedule type: {type(schedule)}, value: {schedule}"
    )

    if isinstance(schedule, str) and schedule.lower() == "continuous":
        logger.warning(f"Continuous schedules not yet supported for {pipeline_name}")
        return

    if isinstance(schedule, dict):
        # Handle both v1.0 and v2.0 schedule formats
        cron_expression = schedule.get("cron")
        timezone = schedule.get("timezone", "UTC")

        # v1.0 format: schedule has source_asset as key with nested cron/timezone
        if not cron_expression:
            # Check if this is v1.0 format with source_asset as key
            schedule_keys = [k for k in schedule.keys() if k not in ["cron", "timezone"]]
            if len(schedule_keys) == 1:
                source_asset_key = schedule_keys[0]
                nested_schedule = schedule[source_asset_key]
                if isinstance(nested_schedule, dict):
                    cron_expression = nested_schedule.get("cron")
                    timezone = nested_schedule.get("timezone", "UTC")
                    logger.info(f"[v1.0 FORMAT] Extracted cron from nested schedule for {pipeline_name}")
                elif isinstance(nested_schedule, str):
                    # v1.0 continuous format
                    if nested_schedule.lower() == "continuous":
                        logger.warning(f"[v1.0 FORMAT] Continuous schedule not yet supported for {pipeline_name}")
                        cron_expression = None

        logger.debug(f"Extracted schedule for {pipeline_name} - cron: {cron_expression}, timezone: {timezone}")

        if cron_expression:
            job_name = f"{pipeline_name}_schedule"
            result = create_schedule_for_pipeline(
                dltshr_workspace_url=workspace_url,
                job_name=job_name,
                pipeline_id=pipeline_id,
                cron_expression=cron_expression,
                time_zone=timezone,
                paused=False,
                email_notifications=list(
                    dict.fromkeys(
                        (pipeline_config.get("notification") or [])
                        + (pipeline_config.get("notification_to_add") or [])
                    )
                ),
                tags=pipeline_config.get("tags", {}),
                description=pipeline_config.get("description"),
            )

            if isinstance(result, str):
                if "already exists" in result.lower():
                    logger.info(f"Job {job_name} already exists - verifying schedule is active")
                    # Verify the existing schedule
                    try:
                        schedules_verify = list_schedules(workspace_url, pipeline_id)
                        if schedules_verify:
                            logger.success(f"Schedule for {pipeline_name} exists and is active (job: {job_name})")
                        else:
                            logger.warning(
                                f"Job {job_name} exists but no active schedule found for pipeline - may need manual cleanup in Databricks Workflows"
                            )
                    except Exception as verify_error:
                        logger.warning(f"Could not verify schedule for {pipeline_name}: {verify_error}")
                elif "success" in result.lower() or "created" in result.lower():
                    logger.success(f"Created schedule for {pipeline_name} (job: {job_name}, cron: {cron_expression})")
                else:
                    error_msg = f"Failed to create schedule for {pipeline_name}: {result}"
                    logger.error(error_msg)
                    raise RuntimeError(error_msg)
            else:
                # Dict response - success
                logger.success(f"Created schedule for {pipeline_name} (job: {job_name})")
