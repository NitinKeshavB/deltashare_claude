"""
Unified share provisioning for workflow (strategy-agnostic).

- If share exists: update objects and recipients to match config; record for rollback.
- If share does not exist: create share, add objects, add recipients; record for rollback.
- On any failure: roll back all share changes and raise with exact error message.
"""

from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple
from uuid import uuid4

from dbrx_api.dltshr.share import add_data_object_to_share
from dbrx_api.dltshr.share import add_recipients_to_share
from dbrx_api.dltshr.share import all_share_asset_fqns
from dbrx_api.dltshr.share import create_share
from dbrx_api.dltshr.share import delete_share
from dbrx_api.dltshr.share import get_share_objects
from dbrx_api.dltshr.share import get_share_recipients
from dbrx_api.dltshr.share import get_shares
from dbrx_api.dltshr.share import remove_recipients_from_share
from dbrx_api.dltshr.share import revoke_data_object_from_share
from dbrx_api.dltshr.share import update_share_description
from dbrx_api.workflow.orchestrator.job_flow import _derive_target_asset
from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)


def _assets_to_objects_dict(share_assets: List[str]) -> Dict[str, List[str]]:
    """Build objects_to_add/objects_to_revoke dict from share_assets (tables vs schemas)."""
    tables: List[str] = []
    schemas: List[str] = []
    for asset in share_assets or []:
        parts = asset.split(".")
        if len(parts) >= 3:
            tables.append(asset)
        else:
            schemas.append(asset)
    return {"tables": tables, "views": [], "schemas": schemas}


def _classify_assets_for_revoke(
    assets_to_revoke: List[str],
    share_name: str,
    workspace_url: str,
) -> Dict[str, List[str]]:
    """Build revoke payload using actual object types from the Databricks share.

    Reads the share to determine whether each asset is TABLE, VIEW, or SCHEMA,
    then places it in the correct bucket.  Falls back to _assets_to_objects_dict
    (assumes TABLE) if the share read fails.
    """
    try:
        current_objects = get_share_objects(share_name=share_name, dltshr_workspace_url=workspace_url)
    except Exception:
        return _assets_to_objects_dict(assets_to_revoke)

    # Build a lowercase lookup: name -> revoke payload bucket
    _type_map: Dict[str, str] = {}
    for t in current_objects.get("tables", []):
        _type_map[t.lower()] = "tables"
    for v in current_objects.get("views", []):
        _type_map[v.lower()] = "views"
    for s in current_objects.get("schemas", []):
        _type_map[s.lower()] = "schemas"
    for st in current_objects.get("streaming_tables", []):
        _type_map[st.lower()] = "streaming_tables"
    for ft in current_objects.get("foreign_tables", []):
        _type_map[ft.lower()] = "foreign_tables"
    for nb in current_objects.get("notebooks", []):
        _type_map[nb.lower()] = "notebooks"
    for vol in current_objects.get("volumes", []):
        _type_map[vol.lower()] = "volumes"

    result: Dict[str, List[str]] = {
        "tables": [],
        "views": [],
        "schemas": [],
        "streaming_tables": [],
        "foreign_tables": [],
        "notebooks": [],
        "volumes": [],
    }
    for asset in assets_to_revoke:
        bucket = _type_map.get(asset.lower(), "tables")  # default TABLE if not found
        if bucket not in result:
            bucket = "tables"
        result[bucket].append(asset)
    return result


_VIEW_TABLE_TYPES = frozenset({"VIEW", "MATERIALIZED_VIEW"})


def apply_share_tags(
    workspace_url: str,
    catalog_name: str,
    schema_name: str,
    tags: List[str],
) -> Dict[str, List[str]]:
    """Apply tags to the share's catalog and schema in Databricks Unity Catalog.

    Databricks shares do not natively support tags, so tags declared in the
    ``delta_share`` section are applied to the *catalog* and *schema* instead
    using the ``entity_tag_assignments`` API.

    Existing tags with the same key are left untouched (idempotent).

    Args:
        workspace_url: Databricks workspace URL.
        catalog_name: Target catalog name.
        schema_name: Target schema name.
        tags: List of tag strings to apply (used as tag keys with empty values).

    Returns:
        Dict with ``catalog_tags_applied`` and ``schema_tags_applied`` lists
        indicating which tags were newly created.
    """
    from datetime import datetime
    from datetime import timezone

    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.catalog import EntityTagAssignment
    from dbrx_api.dbrx_auth.token_gen import get_auth_token

    catalog_applied: List[str] = []
    schema_applied: List[str] = []

    if not tags:
        return {"catalog_tags_applied": catalog_applied, "schema_tags_applied": schema_applied}

    session_token = get_auth_token(datetime.now(timezone.utc))[0]
    w_client = WorkspaceClient(host=workspace_url, token=session_token)
    full_schema = f"{catalog_name}.{schema_name}"

    for entity_type, entity_name, applied_list in [
        ("catalogs", catalog_name, catalog_applied),
        ("schemas", full_schema, schema_applied),
    ]:
        existing_keys: set = set()
        try:
            for assignment in w_client.entity_tag_assignments.list(
                entity_type=entity_type,
                entity_name=entity_name,
            ):
                if assignment.tag_key:
                    existing_keys.add(assignment.tag_key)
        except Exception as list_err:
            logger.warning(f"Could not list existing tags for {entity_type}/{entity_name}: {list_err}")

        for tag_key in tags:
            if tag_key in existing_keys:
                logger.debug(f"Tag '{tag_key}' already exists on {entity_type}/{entity_name}, skipping")
                continue
            try:
                w_client.entity_tag_assignments.create(
                    tag_assignment=EntityTagAssignment(
                        entity_type=entity_type,
                        entity_name=entity_name,
                        tag_key=tag_key,
                        tag_value="",
                    ),
                )
                applied_list.append(tag_key)
                logger.info(f"Applied tag '{tag_key}' to {entity_type}/{entity_name}")
            except Exception as tag_err:
                logger.warning(f"Failed to apply tag '{tag_key}' to {entity_type}/{entity_name}: {tag_err}")

    return {"catalog_tags_applied": catalog_applied, "schema_tags_applied": schema_applied}


def resolve_share_asset_types(
    share_assets: List[str],
    workspace_url: str,
) -> Dict[str, List[str]]:
    """Classify share assets by querying Databricks to determine the real object type.

    * 3-tier names (catalog.schema.table) are looked up via ``w_client.tables.get``
      and classified as TABLE or VIEW based on ``table_type``.
    * 2-tier names (catalog.schema) are looked up via ``w_client.schemas.get``
      and classified as SCHEMA.

    Args:
        share_assets: List of 2-tier or 3-tier qualified names.
        workspace_url: Databricks workspace URL.

    Returns:
        Dict with keys ``tables``, ``views``, ``schemas``.

    Raises:
        ValueError: If any asset does not exist in Databricks.
    """
    from datetime import datetime
    from datetime import timezone

    from databricks.sdk import WorkspaceClient
    from dbrx_api.dbrx_auth.token_gen import get_auth_token

    tables: List[str] = []
    views: List[str] = []
    schemas: List[str] = []

    if not share_assets:
        return {"tables": tables, "views": views, "schemas": schemas}

    session_token = get_auth_token(datetime.now(timezone.utc))[0]
    w_client = WorkspaceClient(host=workspace_url, token=session_token)

    for asset in share_assets:
        parts = asset.split(".")

        if len(parts) == 3:
            try:
                table_info = w_client.tables.get(full_name=asset)
                ttype = str(getattr(table_info, "table_type", "") or "").upper()
                if ttype in _VIEW_TABLE_TYPES:
                    views.append(asset)
                    logger.debug(f"Asset '{asset}' resolved as VIEW (table_type={ttype})")
                else:
                    tables.append(asset)
                    logger.debug(f"Asset '{asset}' resolved as TABLE (table_type={ttype})")
            except Exception as exc:
                err = str(exc).lower()
                if "does not exist" in err or "not found" in err:
                    raise ValueError(
                        f"Asset '{asset}' does not exist in Databricks. "
                        f"Verify the catalog, schema, and table/view name."
                    ) from exc
                raise

        elif len(parts) == 2:
            try:
                w_client.schemas.get(full_name=asset)
                schemas.append(asset)
                logger.debug(f"Asset '{asset}' resolved as SCHEMA")
            except Exception as exc:
                err = str(exc).lower()
                if "does not exist" in err or "not found" in err:
                    raise ValueError(
                        f"Schema '{asset}' does not exist in Databricks. " f"Verify the catalog and schema name."
                    ) from exc
                raise

        else:
            raise ValueError(
                f"Invalid asset '{asset}': expected 2-tier (catalog.schema) "
                f"or 3-tier (catalog.schema.table), got {len(parts)} part(s)"
            )

    return {"tables": tables, "views": views, "schemas": schemas}


def classify_single_asset_for_share_add(asset_fqn: str, workspace_url: str) -> Dict[str, List[str]]:
    """Classify one 3-tier UC name for Delta Sharing ``add_data_object_to_share``.

    DLT pipeline targets may be ``STREAMING_TABLE``, ``MATERIALIZED_VIEW``, ``VIEW``,
    or managed ``TABLE``. Uses ``tables.get`` so the share add uses the correct
    ``SharedDataObject`` kind (especially ``STREAMING_TABLE`` vs ``TABLE``).

    Args:
        asset_fqn: ``catalog.schema.object`` name.
        workspace_url: Databricks workspace URL.

    Returns:
        Dict with ``tables``, ``views``, ``schemas``, ``streaming_tables`` lists
        (exactly one list non-empty when classification succeeds; on failure,
        falls back to ``tables``).
    """
    from datetime import datetime
    from datetime import timezone

    from databricks.sdk import WorkspaceClient
    from dbrx_api.dbrx_auth.token_gen import get_auth_token

    out: Dict[str, List[str]] = {"tables": [], "views": [], "schemas": [], "streaming_tables": []}
    if not asset_fqn or asset_fqn.count(".") < 2:
        return out
    parts = asset_fqn.split(".")
    if len(parts) != 3:
        logger.warning(
            f"classify_single_asset_for_share_add: expected catalog.schema.table, got '{asset_fqn}' "
            "— using tables bucket"
        )
        out["tables"].append(asset_fqn)
        return out
    try:
        token = get_auth_token(datetime.now(timezone.utc))[0]
        wc = WorkspaceClient(host=workspace_url, token=token)
        info = wc.tables.get(full_name=asset_fqn)
        ttype = str(getattr(info, "table_type", "") or "").upper()
        if ttype == "STREAMING_TABLE":
            out["streaming_tables"].append(asset_fqn)
        elif ttype in _VIEW_TABLE_TYPES:
            out["views"].append(asset_fqn)
        else:
            out["tables"].append(asset_fqn)
        logger.debug(f"Share add classify '{asset_fqn}' -> table_type={ttype or 'UNKNOWN'}")
    except Exception as exc:
        logger.warning(
            f"classify_single_asset_for_share_add: tables.get failed for '{asset_fqn}' "
            f"({type(exc).__name__}: {exc}) — using tables bucket"
        )
        out["tables"].append(asset_fqn)
    return out


def _safe_rollback_op(fn: Any, success_msg: str, warn_ok: str = "") -> None:
    """Call fn(), check for error strings, log result. Never raises."""
    try:
        result = fn()
        if isinstance(result, str) and (not warn_ok or warn_ok.lower() not in result.lower()):
            logger.warning(f"Rollback warning: {result}")
        else:
            logger.info(success_msg)
    except Exception as exc:
        logger.error(f"Rollback error: {exc}")


def _has_objects(obj_dict: Dict[str, List[str]]) -> bool:
    if not obj_dict:
        return False
    return bool(
        obj_dict.get("tables")
        or obj_dict.get("views")
        or obj_dict.get("schemas")
        or obj_dict.get("streaming_tables")
        or obj_dict.get("foreign_tables")
        or obj_dict.get("notebooks")
        or obj_dict.get("volumes")
    )


def _rollback_share_update(
    share_name: str,
    objs_added: Dict[str, List[str]],
    objs_removed: Dict[str, List[str]],
    rec_added: List[str],
    rec_removed: List[str],
    workspace_url: str,
) -> None:
    """Undo a single share update. Each operation is independent of the others."""
    if _has_objects(objs_added):
        _safe_rollback_op(
            lambda: revoke_data_object_from_share(
                dltshr_workspace_url=workspace_url, share_name=share_name, objects_to_revoke=objs_added
            ),
            f"Rollback: revoked added objects from share '{share_name}'",
        )
    if _has_objects(objs_removed):
        _safe_rollback_op(
            lambda: add_data_object_to_share(
                dltshr_workspace_url=workspace_url, share_name=share_name, objects_to_add=objs_removed
            ),
            f"Rollback: re-added removed objects to share '{share_name}'",
            warn_ok="already",
        )
    for rec in rec_added or []:
        _safe_rollback_op(
            lambda r=rec: remove_recipients_from_share(
                dltshr_workspace_url=workspace_url, share_name=share_name, recipient_name=r
            ),
            f"Rollback: removed recipient '{rec}' from share '{share_name}'",
            warn_ok="not found",
        )
    for rec in rec_removed or []:
        _safe_rollback_op(
            lambda r=rec: add_recipients_to_share(
                dltshr_workspace_url=workspace_url, share_name=share_name, recipient_name=r
            ),
            f"Rollback: re-added recipient '{rec}' to share '{share_name}'",
            warn_ok="already",
        )


def _rollback_shares(
    rollback_list: List[Tuple[str, ...]],
    workspace_url: str,
) -> None:
    """Roll back share changes in reverse order."""
    for item in reversed(rollback_list):
        action = item[0]
        share_name = item[1]
        if action == "created":
            try:
                delete_share(dltshr_workspace_url=workspace_url, share_name=share_name)
                logger.info(f"Rollback: deleted newly created share {share_name}")
            except Exception as e:
                logger.error(f"Rollback: failed to delete share {share_name}: {e}")
        elif action == "updated":
            _rollback_share_update(
                share_name=share_name,
                objs_added=item[2],
                objs_removed=item[3],
                rec_added=item[4],
                rec_removed=item[5],
                workspace_url=workspace_url,
            )


async def ensure_shares(
    workspace_url: str,
    shares_config: List[Dict[str, Any]],
    rollback_list: List[Tuple[str, ...]],
    db_entries: List[Dict[str, Any]],
    created_resources: Optional[Dict[str, List]] = None,
    removed_assets_per_share: Optional[List[Dict[str, Any]]] = None,
    added_assets_per_share: Optional[List[Dict[str, Any]]] = None,
    defer_asset_additions: bool = False,
    pending_asset_additions: Optional[List[Dict[str, Any]]] = None,
    pipeline_repo: Optional[Any] = None,
    job_repo: Optional[Any] = None,
) -> None:
    """
    Ensure all shares exist with desired objects and recipients (strategy-agnostic).
    Databricks operations only — no DB writes. Populates mutable rollback_list and db_entries.
    On failure, raises without rollback — the orchestrator handles all rollback.

    When ``defer_asset_additions=True``, asset *additions* are NOT applied to
    the Databricks share.  Instead they are recorded in ``pending_asset_additions``
    so the caller can attach TARGET assets later (after pipeline refresh).
    Asset *removals* are still applied immediately.

    Raises:
        Exception: On first share create/update failure (orchestrator handles rollback).
    """
    if created_resources is None:
        created_resources = {"shares": []}

    for share_config in shares_config:
        share_name = share_config["name"]

        # Share Asset management - support both declarative and explicit approaches
        # Approach 1 (Declarative): Use 'share_assets' field as complete desired state
        # Approach 2 (Explicit): Use 'share_assets_to_add' and 'share_assets_to_remove' for incremental changes
        share_assets_declarative = share_config.get("share_assets", [])
        share_assets_to_add_explicit = share_config.get("share_assets_to_add", [])
        share_assets_to_remove_explicit = share_config.get("share_assets_to_remove", [])
        target_assets_to_remove_explicit = share_config.get("target_assets_to_remove", [])

        # ── Resolve share_assets_to_remove to 3-tier target names ────────
        #
        # COMPLIANCE: Shares are a compliance boundary.  Removing the wrong
        # asset is a governance breach.  Every entry MUST be resolved to an
        # exact 3-tier target name before touching Databricks or the DB.
        # Ambiguity always raises — never silently remove the wrong asset.
        #
        # share_assets_to_remove entries are treated as SOURCE assets first.
        # The resolution waterfall uses pipeline identity (from YAML and DB)
        # as the primary disambiguation tool:
        #
        #   Tier 1 — YAML pipeline or job match by source_asset
        #       If a pipeline or job in the YAML has source_asset == entry AND
        #       a target can be derived, resolve immediately.
        #       If >1 YAML pipeline/job shares the source, require the user
        #       to supply a name_prefix (pipeline or job_name_prefix) alongside the entry.
        #
        #   Tier 2 — DB pipeline match by source_table, or jobs by source_asset
        #       Query DB for pipelines whose source_table == entry, and jobs whose
        #       source_asset == entry (merged into the same resolution indexes).
        #       If 1 unique target → resolved.
        #       If >1 unique targets → ask user for pipeline name_prefix
        #       with source_asset and target_asset in the YAML so we can
        #       identify the exact pipeline to remove.
        #
        #   Tier 3 — Check if entry is itself a target name
        #       (a) Exact match in current Databricks share objects → it IS
        #           a target already attached to the share.  But could it
        #           also be a source?  If we already matched it as a source
        #           in Tier 1/2, use that result.  Otherwise check DB:
        #           if exactly 1 pipeline targets this entry, accept it as
        #           a target to remove.  If >1 pipelines target it, ask
        #           the user to be more precise.
        #       (b) DB lookup by target_table column.  If 1 pipeline →
        #           accept.  If >1 → ask for pipeline details.
        #           Also advise user to move the entry to
        #           target_assets_to_remove for clarity.
        #
        #   Tier 4 — Short-name match against current share objects
        #       Extract the table-name portion after the last dot and
        #       match against share objects.  Single match → resolved.
        #       Multiple matches → raise with disambiguation.
        #
        #   Tier 5 — Unresolved → hard error
        #       Refuse to guess.  List current share objects and ask the
        #       user to provide the exact 3-tier target name or include
        #       pipeline details in the YAML.

        _delta_meta_common = share_config.get("delta_share") or {}
        _ext_cat_common = _delta_meta_common.get("ext_catalog_name") or ""
        _ext_sch_common = _delta_meta_common.get("ext_schema_name") or ""

        # ── Build YAML pipeline indexes ─────────────────────────────────
        # Three indexes: source→[(pipeline_name, full_target)],
        #                pipeline_name→(source, full_target),
        #                full_target→[pipeline_name]
        _pipelines_yaml = share_config.get("pipelines") or []
        _yaml_src_to_pipes: dict[str, list[tuple[str, str]]] = {}
        _yaml_name_to_info: dict[str, tuple[str, str]] = {}
        _yaml_tgt_to_pipes: dict[str, list[str]] = {}
        for _pc in _pipelines_yaml:
            _pname = (_pc.get("name_prefix") or _pc.get("name") or "").strip()
            _sa = (_pc.get("source_asset") or "").strip()
            _ta = (_pc.get("target_asset") or "").strip()
            _pc_cat = (_pc.get("ext_catalog_name") or _ext_cat_common).strip()
            _pc_sch = (_pc.get("ext_schema_name") or _ext_sch_common).strip()
            if _sa and _ta and _pc_cat and _pc_sch:
                _full_tgt = f"{_pc_cat}.{_pc_sch}.{_ta}"
                _label = _pname or f"<unnamed:{_sa}>"
                _yaml_src_to_pipes.setdefault(_sa, []).append((_label, _full_tgt))
                if _pname:
                    _yaml_name_to_info[_pname] = (_sa, _full_tgt)
                _yaml_tgt_to_pipes.setdefault(_full_tgt, []).append(_label)

        # ── Merge YAML jobs into same indexes (source → target) ─────────
        # Jobs use job_name_prefix / source_asset / target_asset like pipelines;
        # share_assets_to_remove must resolve job-backed tables without a pipelines: section.
        _jobs_yaml = share_config.get("jobs") or []
        for _jc in _jobs_yaml:
            if not isinstance(_jc, dict):
                continue
            _jname = (_jc.get("job_name_prefix") or "").strip()
            _jsa = (_jc.get("source_asset") or "").strip()
            if not _jsa:
                continue
            _jc_cat = (_jc.get("ext_catalog_name") or _ext_cat_common).strip()
            _jc_sch = (_jc.get("ext_schema_name") or _ext_sch_common).strip()
            _jprefix = (_delta_meta_common.get("prefix_assetname") or "").strip()
            _jta_override = (_jc.get("target_asset") or "").strip() or None
            if not _jc_cat or not _jc_sch:
                continue
            _jsa_parts = _jsa.split(".")
            if len(_jsa_parts) == 3:
                _j_full_tgt = _derive_target_asset(
                    _jsa,
                    _jc_cat,
                    _jc_sch,
                    _jprefix,
                    _jta_override,
                    is_schema_expanded=False,
                )
                _jlabel = _jname or f"<unnamed-job:{_jsa}>"
                _yaml_src_to_pipes.setdefault(_jsa, []).append((_jlabel, _j_full_tgt))
                if _jname:
                    _yaml_name_to_info[_jname] = (_jsa, _j_full_tgt)
                _yaml_tgt_to_pipes.setdefault(_j_full_tgt, []).append(_jlabel)
            elif len(_jsa_parts) == 2:
                for _ov in _jc.get("object_overrides") or []:
                    if not isinstance(_ov, dict):
                        continue
                    _ov_name = (_ov.get("name") or "").strip()
                    if not _ov_name or len(_ov_name.split(".")) != 3:
                        continue
                    _ov_tgt = _derive_target_asset(
                        _ov_name,
                        _jc_cat,
                        _jc_sch,
                        _jprefix,
                        None,
                        is_schema_expanded=True,
                    )
                    _ov_label = _jname or f"<unnamed-job:{_ov_name}>"
                    _yaml_src_to_pipes.setdefault(_ov_name, []).append((_ov_label, _ov_tgt))
                    if _jname:
                        _yaml_name_to_info[_jname] = (_ov_name, _ov_tgt)
                    _yaml_tgt_to_pipes.setdefault(_ov_tgt, []).append(_ov_label)

        # ── Build DB pipeline indexes ───────────────────────────────────
        _db_src_to_pipes: dict[str, list[tuple[str, str]]] = {}
        _db_tgt_to_pipes: dict[str, list[str]] = {}
        _db_name_to_info: dict[str, tuple[str, str]] = {}
        _db_pipelines_all: list[dict] = []
        if pipeline_repo is not None:
            try:
                _db_pipelines_all = await pipeline_repo.list_by_share_name(share_name)
                for _row in _db_pipelines_all:
                    _db_pname = (_row.get("pipeline_name") or "").strip()
                    _db_src = (_row.get("source_table") or "").strip()
                    _db_tgt = (_row.get("target_table") or "").strip()
                    if _db_pname and _db_src and _db_tgt:
                        _db_src_to_pipes.setdefault(_db_src, []).append((_db_pname, _db_tgt))
                        _db_tgt_to_pipes.setdefault(_db_tgt, []).append(_db_pname)
                        _db_name_to_info[_db_pname] = (_db_src, _db_tgt)
            except Exception as _db_err:
                logger.warning(f"DB lookup for pipeline mapping failed: {_db_err}")

        if job_repo is not None:
            try:
                _db_jobs_all = await job_repo.list_by_share_name(share_name)
                for _jrow in _db_jobs_all:
                    _jn = (_jrow.get("job_name") or "").strip()
                    _j_src = (_jrow.get("source_asset") or "").strip()
                    _j_tgt = (_jrow.get("target_asset") or "").strip()
                    if _jn and _j_src and _j_tgt:
                        _db_src_to_pipes.setdefault(_j_src, []).append((_jn, _j_tgt))
                        _db_tgt_to_pipes.setdefault(_j_tgt, []).append(_jn)
                        _db_name_to_info[_jn] = (_j_src, _j_tgt)
            except Exception as _jdb_err:
                logger.warning(f"DB lookup for job mapping failed: {_jdb_err}")

        # ── Fetch current Databricks share objects for cross-validation ─
        _current_share_objects: set[str] = set()
        if share_assets_to_remove_explicit or target_assets_to_remove_explicit:
            try:
                _existing_for_remove = get_shares(share_name=share_name, dltshr_workspace_url=workspace_url)
                if _existing_for_remove:
                    _cur_objs = get_share_objects(share_name=share_name, dltshr_workspace_url=workspace_url)
                    _current_share_objects = set(all_share_asset_fqns(_cur_objs))
            except Exception as _obj_err:
                logger.warning(f"Failed to fetch share objects for removal validation: {_obj_err}")

        # ── Resolve each share_assets_to_remove entry ───────────────────
        assets_to_remove_expanded: set[str] = set()
        _source_names_for_pipeline_delete: list[str] = []

        def _ambiguity_error_source_multi_target(
            asset: str,
            pipe_target_pairs: list[tuple[str, str]],
            source_label: str,
        ) -> ValueError:
            """Raise when a source maps to multiple targets via different pipelines."""
            details = "\n".join(f"    - pipeline: {p}  →  target: {t}" for p, t in pipe_target_pairs)
            unique_targets = sorted({t for _, t in pipe_target_pairs})
            return ValueError(
                f"COMPLIANCE BLOCK: Cannot remove source asset '{asset}' from "
                f"share '{share_name}'.\n\n"
                f"{len(pipe_target_pairs)} pipeline(s) or job(s) ({source_label}) use this "
                f"source with different targets:\n{details}\n\n"
                f"To resolve, add the pipeline or job details in your YAML so we can "
                f"identify the exact target to remove:\n\n"
                f"  share_assets_to_remove:\n"
                f"    - {asset}\n"
                f"  pipelines:\n"
                + "".join(
                    f"    - name_prefix: {p}\n"
                    f"      source_asset: {asset}\n"
                    f"      target_asset: <confirm_target>\n"
                    for p, _ in pipe_target_pairs
                )
                + "  # or for Databricks Jobs sync:\n"
                "  jobs:\n"
                + "".join(
                    f"    - job_name_prefix: {p}\n"
                    f"      source_asset: {asset}\n"
                    f"      target_asset: <confirm_target>\n"
                    for p, _ in pipe_target_pairs
                )
                + "\nOr use 'target_assets_to_remove' with the exact 3-tier name:\n"
                "  target_assets_to_remove:\n" + "".join(f"    - {t}\n" for t in unique_targets)
            )

        def _ambiguity_error_target_multi_pipeline(
            asset: str,
            pipeline_names: list[str],
        ) -> ValueError:
            """Raise when a target name maps to multiple pipelines."""
            return ValueError(
                f"COMPLIANCE BLOCK: Cannot remove asset '{asset}' from share "
                f"'{share_name}'.\n\n"
                f"'{asset}' resolves as a target_table but is written by "
                f"{len(pipeline_names)} pipeline(s):\n"
                + "".join(f"    - {p}\n" for p in pipeline_names)
                + "\nPlease include pipeline details in the YAML to identify "
                "which pipeline's target to remove:\n\n"
                "  pipelines:\n"
                + "".join(
                    f"    - name_prefix: {p}\n" f"      source_asset: <source>\n" f"      target_asset: <target>\n"
                    for p in pipeline_names
                )
                + f"\nOr use 'target_assets_to_remove' with the exact 3-tier name "
                f"if you are certain which target to remove:\n"
                f"  target_assets_to_remove:\n"
                f"    - {asset}\n"
            )

        if share_assets_to_remove_explicit:
            for _raw_asset in share_assets_to_remove_explicit:
                asset = _raw_asset.strip()
                if not asset:
                    continue

                # ── Tier 1: YAML pipeline match by source_asset ─────────
                # Highest confidence: the user provided both the source in
                # share_assets_to_remove AND the pipeline definition in YAML.
                if asset in _yaml_src_to_pipes:
                    _yaml_matches = _yaml_src_to_pipes[asset]
                    _unique_targets_yaml = sorted({t for _, t in _yaml_matches})
                    if len(_unique_targets_yaml) == 1:
                        resolved = _unique_targets_yaml[0]
                        assets_to_remove_expanded.add(resolved)
                        _source_names_for_pipeline_delete.append(asset)
                        logger.info(
                            f"Share '{share_name}': Tier 1 — YAML pipeline "
                            f"matched source '{asset}' → target '{resolved}' "
                            f"(pipeline: {_yaml_matches[0][0]})"
                        )
                        continue
                    raise _ambiguity_error_source_multi_target(asset, _yaml_matches, "YAML")

                # ── Tier 2: DB pipeline match by source_table ───────────
                # The source is not in the current YAML pipelines, so fall
                # back to DB records for this share.
                if asset in _db_src_to_pipes:
                    _db_matches = _db_src_to_pipes[asset]
                    _unique_targets_db = sorted({t for _, t in _db_matches})
                    if len(_unique_targets_db) == 1:
                        resolved = _unique_targets_db[0]
                        assets_to_remove_expanded.add(resolved)
                        _source_names_for_pipeline_delete.append(asset)
                        logger.info(
                            f"Share '{share_name}': Tier 2 — DB pipeline "
                            f"matched source '{asset}' → target '{resolved}' "
                            f"(pipeline: {_db_matches[0][0]})"
                        )
                        continue
                    # Multiple unique targets — check if YAML has a pipeline
                    # name_prefix that narrows it down.
                    _yaml_pipe_names = (
                        {n for n, _ in _yaml_src_to_pipes.get(asset, [])}
                        | {p.get("name_prefix", "").strip() or p.get("name", "").strip() for p in _pipelines_yaml}
                        | {
                            j.get("job_name_prefix", "").strip()
                            for j in (share_config.get("jobs") or [])
                            if isinstance(j, dict) and (j.get("job_name_prefix") or "").strip()
                        }
                    )
                    _narrowed = [(pn, tgt) for pn, tgt in _db_matches if pn in _yaml_pipe_names]
                    if len(_narrowed) == 1:
                        resolved = _narrowed[0][1]
                        assets_to_remove_expanded.add(resolved)
                        _source_names_for_pipeline_delete.append(asset)
                        logger.info(
                            f"Share '{share_name}': Tier 2 — DB pipeline "
                            f"narrowed by YAML pipeline name "
                            f"'{_narrowed[0][0]}': source '{asset}' "
                            f"→ target '{resolved}'"
                        )
                        continue
                    raise _ambiguity_error_source_multi_target(asset, _db_matches, "DB")

                # ── Tier 3: Check if the entry is itself a target name ──
                # The entry didn't match any source — maybe the user passed
                # a target name (3-tier) in share_assets_to_remove.

                # 3a: exact match against current Databricks share objects
                _is_in_share = asset in _current_share_objects

                # 3b: how many pipelines reference this as target_table?
                _tgt_pipe_names: list[str] = _yaml_tgt_to_pipes.get(asset, []) + [
                    p for p in _db_tgt_to_pipes.get(asset, []) if p not in _yaml_tgt_to_pipes.get(asset, [])
                ]

                if _is_in_share or _tgt_pipe_names:
                    if len(_tgt_pipe_names) > 1:
                        raise _ambiguity_error_target_multi_pipeline(asset, _tgt_pipe_names)
                    # Exactly 0 or 1 pipeline → safe to remove as target.
                    assets_to_remove_expanded.add(asset)
                    _pipe_label = _tgt_pipe_names[0] if _tgt_pipe_names else "no-pipeline"
                    logger.info(
                        f"Share '{share_name}': Tier 3 — '{asset}' resolved "
                        f"as target asset (pipeline: {_pipe_label}, "
                        f"in_share: {_is_in_share}). "
                        f"Consider using 'target_assets_to_remove' for clarity."
                    )
                    continue

                # 3c: DB-wide lookup by target_table (across all shares)
                if pipeline_repo is not None:
                    try:
                        _db_tgt_rows = await pipeline_repo.list_by_target_table(asset, include_deleted=False)
                        if _db_tgt_rows:
                            _db_tgt_pnames = sorted(
                                {(r.get("pipeline_name") or "").strip() for r in _db_tgt_rows} - {""}
                            )
                            if len(_db_tgt_pnames) > 1:
                                raise _ambiguity_error_target_multi_pipeline(asset, _db_tgt_pnames)
                            assets_to_remove_expanded.add(asset)
                            logger.info(
                                f"Share '{share_name}': Tier 3c — '{asset}' "
                                f"matched as target_table in DB (pipeline: "
                                f"'{_db_tgt_pnames[0] if _db_tgt_pnames else '?'}'). "
                                f"Consider using 'target_assets_to_remove'."
                            )
                            continue
                    except Exception:
                        pass

                # ── Tier 4: Short-name match against share objects ──────
                if "." in asset:
                    _short_name = asset.rsplit(".", 1)[-1]
                    _matched = sorted(obj for obj in _current_share_objects if obj.rsplit(".", 1)[-1] == _short_name)
                    if len(_matched) == 1:
                        assets_to_remove_expanded.add(_matched[0])
                        _source_names_for_pipeline_delete.append(asset)
                        logger.info(
                            f"Share '{share_name}': Tier 4 — matched "
                            f"'{asset}' → share object '{_matched[0]}' "
                            f"by short table name."
                        )
                        continue
                    elif len(_matched) > 1:
                        raise ValueError(
                            f"COMPLIANCE BLOCK: Cannot remove asset '{asset}' "
                            f"from share '{share_name}'.\n\n"
                            f"Short name '{_short_name}' matches "
                            f"{len(_matched)} objects in the share:\n"
                            + "".join(f"    - {m}\n" for m in _matched)
                            + "\nPlease use 'target_assets_to_remove' with "
                            "the exact 3-tier target name:\n"
                            "  target_assets_to_remove:\n" + "".join(f"    - {m}\n" for m in _matched)
                        )

                # ── Tier 5: Unresolved — hard error ─────────────────────
                raise ValueError(
                    f"COMPLIANCE BLOCK: Cannot remove asset '{asset}' from "
                    f"share '{share_name}' — unable to determine the target "
                    f"asset name.\n\n"
                    f"'{asset}' is not found as:\n"
                    f"  - a source_asset in any YAML pipeline or jobs config\n"
                    f"  - a source_table / source_asset in any DB pipeline or job record\n"
                    f"  - a target in the current Databricks share\n"
                    f"  - a target_table in the database\n\n"
                    f"Please provide the pipeline or job details in your YAML:\n\n"
                    f"  share_assets_to_remove:\n"
                    f"    - {asset}\n"
                    f"  pipelines:\n"
                    f"    - name_prefix: <pipeline_name>\n"
                    f"      source_asset: {asset}\n"
                    f"      target_asset: <target_table_name>\n"
                    f"  # or for Databricks Jobs:\n"
                    f"  jobs:\n"
                    f"    - job_name_prefix: <job_name_prefix>\n"
                    f"      source_asset: {asset}\n"
                    f"      target_asset: <target_table_name>\n\n"
                    f"Or use 'target_assets_to_remove' with the exact 3-tier "
                    f"target name (ext_catalog.ext_schema.target_table).\n\n"
                    f"Current share objects:\n" + "".join(f"  - {o}\n" for o in sorted(_current_share_objects))
                )

        # target_assets_to_remove: always treated as already-resolved target names,
        # but validate each has at most 1 pipeline to avoid silent cross-pipeline damage.
        for _tgt_asset in target_assets_to_remove_explicit:
            _tgt_clean = _tgt_asset.strip()
            _tgt_pipes: list[str] = _yaml_tgt_to_pipes.get(_tgt_clean, []) + [
                p for p in _db_tgt_to_pipes.get(_tgt_clean, []) if p not in _yaml_tgt_to_pipes.get(_tgt_clean, [])
            ]
            if len(_tgt_pipes) > 1:
                raise _ambiguity_error_target_multi_pipeline(_tgt_clean, _tgt_pipes)
            assets_to_remove_expanded.add(_tgt_clean)

        if assets_to_remove_expanded:
            logger.info(
                f"Share '{share_name}': final removal set (target names only): " f"{sorted(assets_to_remove_expanded)}"
            )

        # Determine which approach is being used for share assets
        if share_assets_declarative:
            # Declarative approach: APPEND-ONLY — union with current assets.
            # Removals are honoured via share_assets_to_remove (already expanded above).
            current_assets_list_decl: list[str] = list(_current_share_objects)
            if not current_assets_list_decl:
                existing_check_decl = get_shares(share_name=share_name, dltshr_workspace_url=workspace_url)
                if existing_check_decl:
                    current_objects_decl = get_share_objects(share_name=share_name, dltshr_workspace_url=workspace_url)
                    current_assets_list_decl = list(all_share_asset_fqns(current_objects_decl))
            desired_share_assets = list(
                (set(current_assets_list_decl) | set(share_assets_declarative)) - assets_to_remove_expanded
            )
            manage_assets = True
            logger.debug(
                f"Share {share_name}: Using declarative share_assets (append-only). "
                f"Current={current_assets_list_decl}, Declared={share_assets_declarative}, "
                f"Remove={assets_to_remove_expanded}, Desired={desired_share_assets}"
            )
        elif share_assets_to_add_explicit or share_assets_to_remove_explicit or target_assets_to_remove_explicit:
            # Explicit approach: current + add − remove.
            # All source→target resolution already done in the common block.
            current_set = set(_current_share_objects)
            if not current_set:
                existing_check = get_shares(share_name=share_name, dltshr_workspace_url=workspace_url)
                if existing_check:
                    current_objects = get_share_objects(share_name=share_name, dltshr_workspace_url=workspace_url)
                    current_set = set(all_share_asset_fqns(current_objects))
            to_add_set = set(share_assets_to_add_explicit)

            desired_share_assets = list((current_set | to_add_set) - assets_to_remove_expanded)
            manage_assets = True
            logger.debug(
                f"Share {share_name}: Using explicit share_assets. "
                f"Current={current_set}, Add={to_add_set}, Remove={assets_to_remove_expanded}, "
                f"Desired={desired_share_assets}"
            )
        else:
            # Neither share_assets nor share_assets_to_add/remove specified in YAML.
            # Treat as "no change" — do NOT compute diffs or touch existing assets.
            desired_share_assets = []
            manage_assets = False
            logger.debug(f"Share {share_name}: No share_assets specified — existing assets preserved as-is")

        # Recipient management - support both declarative and explicit approaches
        # Approach 1 (Declarative): Use 'recipients' field as complete desired state
        # Approach 2 (Explicit): Use 'recipients_to_add' and 'recipients_to_remove' for incremental changes
        recipients_declarative = share_config.get("recipients", [])
        recipients_to_add_explicit = share_config.get("recipients_to_add", [])
        recipients_to_remove_explicit = share_config.get("recipients_to_remove", [])

        # Determine which approach is being used and compute desired recipients
        if recipients_declarative:
            # Declarative approach: APPEND-ONLY — union with current recipients.
            # Never removes existing recipients; use recipients_to_remove for that.
            current_recipients_list_decl: list[str] = []
            existing_check_decl_rec = get_shares(share_name=share_name, dltshr_workspace_url=workspace_url)
            if existing_check_decl_rec:
                current_rec_obj = get_share_recipients(share_name=share_name, dltshr_workspace_url=workspace_url)
                current_recipients_list_decl = current_rec_obj if isinstance(current_rec_obj, list) else []
            desired_recipients = list(set(current_recipients_list_decl) | set(recipients_declarative))
            manage_recipients = True  # explicitly configured — reconcile recipients
            logger.debug(
                f"Share {share_name}: Using declarative recipients (append-only). "
                f"Current={current_recipients_list_decl}, Declared={recipients_declarative}, "
                f"Desired={desired_recipients}"
            )
        elif recipients_to_add_explicit or recipients_to_remove_explicit:
            # Explicit approach: compute based on current + add - remove
            # For NEW strategy on non-existent share, current = empty set
            current_recipients_list = []
            existing_check = get_shares(share_name=share_name, dltshr_workspace_url=workspace_url)
            if existing_check:
                current_recipients_obj = get_share_recipients(
                    share_name=share_name, dltshr_workspace_url=workspace_url
                )
                current_recipients_list = current_recipients_obj if isinstance(current_recipients_obj, list) else []

            current_set = set(current_recipients_list)
            to_add_set = set(recipients_to_add_explicit)
            to_remove_set = set(recipients_to_remove_explicit)

            desired_recipients = list((current_set | to_add_set) - to_remove_set)
            manage_recipients = True  # explicitly configured — reconcile recipients
            logger.debug(
                f"Share {share_name}: Using explicit recipients. "
                f"Current={current_set}, Add={to_add_set}, Remove={to_remove_set}, "
                f"Desired={desired_recipients}"
            )
        else:
            # Neither recipients nor recipients_to_add/remove specified in YAML.
            # Treat as "no change" — do NOT compute diffs or touch existing recipients.
            desired_recipients = []
            manage_recipients = False
            logger.debug(f"Share {share_name}: No recipients specified — existing recipients preserved as-is")

        delta_share_meta = share_config.get("delta_share") or {}
        ext_catalog_name = delta_share_meta.get("ext_catalog_name") or ""
        ext_schema_name = delta_share_meta.get("ext_schema_name") or ""
        prefix_assetname = delta_share_meta.get("prefix_assetname") or ""
        share_tags = delta_share_meta.get("tags") or share_config.get("tags") or []
        desc = share_config.get("description") or share_config.get("comment", "")

        logger.info(f"Ensuring share: {share_name}")

        existing = get_shares(share_name=share_name, dltshr_workspace_url=workspace_url)

        if existing is None:
            # Share does not exist: create, add objects, add recipients (or treat "already exists" as update)
            result = create_share(
                dltshr_workspace_url=workspace_url,
                share_name=share_name,
                description=desc,
            )
            if isinstance(result, str):
                if "already exists" in result.lower() or "already present" in result.lower():
                    logger.warning(f"Share {share_name} already exists, treating as update")
                    existing = get_shares(share_name=share_name, dltshr_workspace_url=workspace_url)
                    if existing is None:
                        raise RuntimeError(f"Share {share_name} reported as existing but get_shares returned None")
                else:
                    raise RuntimeError(f"Failed to create share {share_name}: {result}")
            if existing is None:
                # We actually created the share
                rollback_list.append(("created", share_name))
                created_resources["shares"].append(share_name)
                logger.success(f"Created share: {share_name}")

                # Governance guard: when pipelines are configured for this share,
                # share_assets in YAML are SOURCE asset names.  These must NEVER be
                # attached to the Databricks share — only TARGET assets (produced by
                # pipeline refresh) belong in the share.  Force deferral regardless
                # of the caller's defer_asset_additions flag.
                share_has_pipelines = bool(share_config.get("pipelines"))
                share_has_jobs = bool(share_config.get("jobs"))
                effective_defer = defer_asset_additions or share_has_pipelines or share_has_jobs

                if not effective_defer:
                    objects_dict = resolve_share_asset_types(desired_share_assets, workspace_url)
                    if objects_dict.get("tables") or objects_dict.get("views") or objects_dict.get("schemas"):
                        add_result = add_data_object_to_share(
                            dltshr_workspace_url=workspace_url,
                            share_name=share_name,
                            objects_to_add=objects_dict,
                        )
                        if isinstance(add_result, str) and "already" not in add_result.lower():
                            raise RuntimeError(f"Failed to add data objects to share {share_name}: {add_result}")
                    direct_assets = list(desired_share_assets)
                    deferred_assets: list[str] = []
                elif share_has_pipelines or share_has_jobs:
                    _all_sources_new: set[str] = set()
                    _schema_prefixes_new: set[str] = set()  # 2-tier job schemas
                    for _pc in share_config.get("pipelines") or []:
                        _ps = str(_pc.get("source_asset") or "").strip().lower() if isinstance(_pc, dict) else ""
                        if _ps:
                            _all_sources_new.add(_ps)
                    for _jc in share_config.get("jobs") or []:
                        _js = str(_jc.get("source_asset") or "").strip().lower() if isinstance(_jc, dict) else ""
                        if _js:
                            _all_sources_new.add(_js)
                            if len(_js.split(".")) == 2:
                                _schema_prefixes_new.add(_js + ".")

                    def _is_source_or_covered(asset: str) -> bool:
                        al = asset.strip().lower()
                        if al in _all_sources_new:
                            return True
                        return any(al.startswith(sp) for sp in _schema_prefixes_new)

                    direct_assets = [a for a in desired_share_assets if not _is_source_or_covered(a)]
                    deferred_assets = [a for a in desired_share_assets if _is_source_or_covered(a)]

                    if direct_assets:
                        objects_dict = resolve_share_asset_types(direct_assets, workspace_url)
                        if objects_dict.get("tables") or objects_dict.get("views") or objects_dict.get("schemas"):
                            logger.info(
                                f"Share '{share_name}': immediately adding {len(direct_assets)} "
                                f"non-source asset(s)"
                            )
                            add_result = add_data_object_to_share(
                                dltshr_workspace_url=workspace_url,
                                share_name=share_name,
                                objects_to_add=objects_dict,
                            )
                            if isinstance(add_result, str) and "already" not in add_result.lower():
                                raise RuntimeError(
                                    f"Failed to add non-source data objects to share {share_name}: {add_result}"
                                )

                    if deferred_assets:
                        logger.info(
                            f"Share '{share_name}': deferring {len(deferred_assets)} source asset(s) "
                            f"— pipeline-first flow. Target assets will be attached after pipeline refresh."
                        )
                    if deferred_assets and pending_asset_additions is not None:
                        pending_asset_additions.append(
                            {
                                "share_name": share_name,
                                "source_assets": list(deferred_assets),
                                "ext_catalog_name": ext_catalog_name,
                                "ext_schema_name": ext_schema_name,
                            }
                        )
                else:
                    direct_assets = []
                    deferred_assets = list(desired_share_assets)
                    if deferred_assets:
                        logger.info(
                            f"Share '{share_name}': deferring asset additions "
                            f"({len(deferred_assets)} assets) — deferred. "
                            f"Target assets will be attached after pipeline refresh."
                        )
                    if deferred_assets and pending_asset_additions is not None:
                        pending_asset_additions.append(
                            {
                                "share_name": share_name,
                                "source_assets": list(deferred_assets),
                                "ext_catalog_name": ext_catalog_name,
                                "ext_schema_name": ext_schema_name,
                            }
                        )

                for recipient_name in desired_recipients:
                    add_rec_result = add_recipients_to_share(
                        dltshr_workspace_url=workspace_url,
                        share_name=share_name,
                        recipient_name=recipient_name,
                    )
                    if isinstance(add_rec_result, str) and "already" not in add_rec_result.lower():
                        raise RuntimeError(
                            f"Failed to add recipient {recipient_name} to share {share_name}: " f"{add_rec_result}"
                        )

                share_id = uuid4()
                # When deferring, only directly-added (non-source) assets are
                # recorded now; pipeline targets are added later by
                # refresh_and_attach_pipeline_targets().
                if effective_defer:
                    recorded_share_assets = direct_assets if direct_assets else []
                else:
                    recorded_share_assets = desired_share_assets
                db_entries.append(
                    {
                        "action": "created",
                        "share_id": share_id,
                        "share_name": share_name,
                        "databricks_share_id": result.name if hasattr(result, "name") else share_name,
                        "description": desc,
                        "storage_root": "",
                        "share_assets": recorded_share_assets,
                        "recipients_attached": desired_recipients,
                        "ext_catalog_name": ext_catalog_name,
                        "ext_schema_name": ext_schema_name,
                        "prefix_assetname": prefix_assetname,
                        "share_tags": share_tags,
                    }
                )
                # All assets on a newly created share are "added" — track for pipeline check
                if desired_share_assets and added_assets_per_share is not None:
                    added_assets_per_share.append(
                        {
                            "share_name": share_name,
                            "added_assets": list(desired_share_assets),
                            "ext_catalog_name": ext_catalog_name,
                            "ext_schema_name": ext_schema_name,
                        }
                    )
                continue

        # Share exists: update objects and recipients to match config
        current_objects = get_share_objects(share_name=share_name, dltshr_workspace_url=workspace_url)
        current_recipients = get_share_recipients(share_name=share_name, dltshr_workspace_url=workspace_url)

        current_tables = set(current_objects.get("tables", []))
        current_views = set(current_objects.get("views", []))
        current_schemas = set(current_objects.get("schemas", []))
        current_streaming = set(current_objects.get("streaming_tables", []))
        current_foreign = set(current_objects.get("foreign_tables", []))
        current_notebooks = set(current_objects.get("notebooks", []))
        current_volumes = set(current_objects.get("volumes", []))
        current_rec_set = set(current_recipients)

        # Only compute asset diffs when the YAML explicitly configures share_assets.
        # manage_assets=False means the field was absent/empty in YAML — leave existing assets unchanged
        # to avoid accidentally removing them and deleting their pipelines.
        if manage_assets:
            desired_set = set(desired_share_assets)
            all_current = set(all_share_asset_fqns(current_objects))

            # Removals: assets in the current share but NOT in the desired set.
            # Classify by type using the already-known current_objects (no
            # Databricks lookup needed — these assets are already in the share).
            assets_to_drop = all_current - desired_set
            to_remove_tables = list(assets_to_drop & current_tables)
            to_remove_views = list(assets_to_drop & current_views)
            to_remove_schemas = list(assets_to_drop & current_schemas)
            to_remove_streaming = list(assets_to_drop & current_streaming)
            to_remove_foreign = list(assets_to_drop & current_foreign)
            to_remove_notebooks = list(assets_to_drop & current_notebooks)
            to_remove_volumes = list(assets_to_drop & current_volumes)

            # Additions: assets in the desired set but NOT in the current share.
            # These need a Databricks lookup to classify as table/view/schema.
            assets_to_add = desired_set - all_current
            if assets_to_add:
                added_objects = resolve_share_asset_types(list(assets_to_add), workspace_url)
                to_add_tables = added_objects.get("tables", [])
                to_add_views = added_objects.get("views", [])
                to_add_schemas = added_objects.get("schemas", [])
            else:
                to_add_tables = []
                to_add_views = []
                to_add_schemas = []
        else:
            to_add_tables, to_add_views, to_add_schemas = [], [], []
            to_remove_tables, to_remove_views, to_remove_schemas = [], [], []
            to_remove_streaming, to_remove_foreign = [], []
            to_remove_notebooks, to_remove_volumes = [], []

        objects_added = {
            "tables": to_add_tables,
            "views": to_add_views,
            "schemas": to_add_schemas,
        }
        objects_removed = {
            "tables": to_remove_tables,
            "views": to_remove_views,
            "schemas": to_remove_schemas,
            "streaming_tables": to_remove_streaming,
            "foreign_tables": to_remove_foreign,
            "notebooks": to_remove_notebooks,
            "volumes": to_remove_volumes,
        }

        # Only compute recipient diffs when the YAML explicitly configures recipients.
        # manage_recipients=False means the field was absent/empty in YAML — leave existing recipients unchanged.
        if manage_recipients:
            desired_rec_set = set(desired_recipients)
            recipients_added = list(desired_rec_set - current_rec_set)
            recipients_removed = list(current_rec_set - desired_rec_set)
        else:
            recipients_added = recipients_removed = []

        if not (
            to_add_tables
            or to_remove_tables
            or to_add_views
            or to_remove_views
            or to_add_schemas
            or to_remove_schemas
            or to_remove_streaming
            or to_remove_foreign
            or to_remove_notebooks
            or to_remove_volumes
            or recipients_added
            or recipients_removed
        ):
            logger.info(f"Share '{share_name}' objects and recipients already match config; no update needed")
            # Update description in Databricks if changed
            current_desc = (
                (existing.comment or "").strip() if hasattr(existing, "comment") and existing.comment else ""
            )
            if desc.strip() and desc.strip() != current_desc:
                desc_result = update_share_description(
                    dltshr_workspace_url=workspace_url,
                    share_name=share_name,
                    description=desc.strip(),
                )
                if desc_result is not None:
                    logger.warning(f"Share description update for '{share_name}': {desc_result}")

            # For matching shares, use the actual Databricks share_assets (not
            # the YAML-derived desired_share_assets which may be empty when the
            # user didn't specify share_assets).  refresh_and_attach_pipeline_targets
            # will merge in new target assets later; starting from the real
            # current state ensures nothing is lost.
            # Subtract expanded removal targets so DB reflects removals even
            # if the diff showed zero changes (matching path).
            matching_share_assets = [
                a for a in all_share_asset_fqns(current_objects) if a.strip().lower() not in assets_to_remove_expanded
            ]
            matching_recipients = list(current_rec_set) if current_rec_set else desired_recipients
            db_entries.append(
                {
                    "action": "matching",
                    "share_name": share_name,
                    "databricks_share_id": (
                        existing.name if hasattr(existing, "name") and existing.name else share_name
                    ),
                    "description": desc,
                    "storage_root": "",
                    "share_assets": matching_share_assets,
                    "recipients_attached": matching_recipients,
                    "ext_catalog_name": ext_catalog_name,
                    "ext_schema_name": ext_schema_name,
                    "prefix_assetname": prefix_assetname,
                    "share_tags": share_tags,
                }
            )
            created_resources["shares"].append(f"{share_name} (already matching)")

            if assets_to_remove_expanded:
                _preflight_targets = sorted(
                    set(assets_to_remove_expanded) | set(target_assets_to_remove_explicit or [])
                )
                _preflight_sources = list(dict.fromkeys(_source_names_for_pipeline_delete))
                if (_preflight_targets or _preflight_sources) and (pipeline_repo or job_repo):
                    from dbrx_api.workflow.orchestrator.removal_verify import verify_share_removal_compute_cleanup

                    await verify_share_removal_compute_cleanup(
                        share_name=share_name,
                        resolved_target_fqns=_preflight_targets,
                        removed_sources_for_delete=_preflight_sources,
                        share_config=share_config,
                        pipeline_repo=pipeline_repo,
                        job_repo=job_repo,
                    )
                # Revoke the fully-resolved target names from the Databricks
                # share.  assets_to_remove_expanded contains ONLY confirmed
                # target names after the tiered resolution above.
                # Use _classify_assets_for_revoke to send the correct object
                # type (TABLE vs VIEW) — a TABLE-typed REMOVE will silently
                # skip assets registered as VIEWs in the share.
                _direct_revoke_targets: List[str] = sorted(assets_to_remove_expanded)
                _direct_objs = _classify_assets_for_revoke(_direct_revoke_targets, share_name, workspace_url)
                if _has_objects(_direct_objs):
                    try:
                        revoke_data_object_from_share(
                            dltshr_workspace_url=workspace_url,
                            share_name=share_name,
                            objects_to_revoke=_direct_objs,
                        )
                        logger.info(
                            f"Share '{share_name}' (matching path): directly revoked "
                            f"{len(_direct_revoke_targets)} asset(s) from Databricks share"
                        )
                    except Exception as _rev_err:
                        _msg = str(_rev_err)
                        if "does not exist" in _msg.lower():
                            logger.debug(
                                f"Share '{share_name}' (matching path): asset(s) already "
                                f"absent from share — treating as success"
                            )
                        else:
                            logger.error(
                                f"Share '{share_name}' (matching path): revoke FAILED — "
                                f"asset(s) may still be attached to Databricks share: {_rev_err}"
                            )

                    # Re-read share state after revoke (whether it succeeded or not)
                    # so db_entries reflects the actual Databricks state.
                    try:
                        _post_revoke = get_share_objects(share_name=share_name, dltshr_workspace_url=workspace_url)
                        db_entries[-1]["share_assets"] = all_share_asset_fqns(_post_revoke)
                    except Exception:
                        pass

                if removed_assets_per_share is not None:
                    removed_assets_per_share.append(
                        {
                            "share_name": share_name,
                            "removed_assets": _source_names_for_pipeline_delete,
                            "removed_target_assets": list(assets_to_remove_expanded),
                            "target_assets": list(target_assets_to_remove_explicit or []),
                            "ext_catalog_name": ext_catalog_name,
                            "ext_schema_name": ext_schema_name,
                        }
                    )
            continue

        # Governance guard (existing-share path): same logic as new-share path
        share_has_pipelines = bool(share_config.get("pipelines"))
        share_has_jobs = bool(share_config.get("jobs"))
        effective_defer = defer_asset_additions or share_has_pipelines or share_has_jobs

        # When deferring asset additions (or guarding against source assets),
        # the rollback tuple should record objects_added as empty.
        rollback_objects_added = {"tables": [], "views": [], "schemas": []} if effective_defer else objects_added
        rollback_list.append(
            (
                "updated",
                share_name,
                rollback_objects_added,
                objects_removed,
                recipients_added,
                recipients_removed,
            )
        )

        # Update description in Databricks if changed
        current_desc = (existing.comment or "").strip() if hasattr(existing, "comment") and existing.comment else ""
        if desc.strip() and desc.strip() != current_desc:
            desc_result = update_share_description(
                dltshr_workspace_url=workspace_url,
                share_name=share_name,
                description=desc.strip(),
            )
            if desc_result is not None:
                logger.warning(f"Share description update for '{share_name}': {desc_result}")

        # Asset additions: when pipelines exist, only SOURCE assets should be
        # deferred (the pipeline-first flow will attach their targets).
        # Non-source assets from share_assets_to_add are added immediately.
        if not effective_defer:
            if objects_added.get("tables") or objects_added.get("views") or objects_added.get("schemas"):
                add_result = add_data_object_to_share(
                    dltshr_workspace_url=workspace_url,
                    share_name=share_name,
                    objects_to_add=objects_added,
                )
                if isinstance(add_result, str) and "already" not in add_result.lower():
                    raise RuntimeError(f"Failed to add data objects to share {share_name}: {add_result}")
        elif share_has_pipelines or share_has_jobs:
            # Deferral is due to pipelines/jobs — split source vs non-source assets.
            # Source assets are deferred; non-source assets are added immediately.
            # Also defer 3-tier assets that fall under a 2-tier job schema source.
            _all_sources: set[str] = set()
            _schema_prefixes: set[str] = set()  # 2-tier job schemas
            for _pc in share_config.get("pipelines") or []:
                _ps = str(_pc.get("source_asset") or "").strip().lower() if isinstance(_pc, dict) else ""
                if _ps:
                    _all_sources.add(_ps)
            for _jc in share_config.get("jobs") or []:
                _js = str(_jc.get("source_asset") or "").strip().lower() if isinstance(_jc, dict) else ""
                if _js:
                    _all_sources.add(_js)
                    if len(_js.split(".")) == 2:
                        _schema_prefixes.add(_js + ".")

            def _is_source_or_covered_upd(asset: str) -> bool:
                al = asset.strip().lower()
                if al in _all_sources:
                    return True
                return any(al.startswith(sp) for sp in _schema_prefixes)

            all_pending_tables = objects_added.get("tables", [])
            all_pending_views = objects_added.get("views", [])
            all_pending_schemas = objects_added.get("schemas", [])

            direct_add_tables = [t for t in all_pending_tables if not _is_source_or_covered_upd(t)]
            direct_add_views = [v for v in all_pending_views if not _is_source_or_covered_upd(v)]
            direct_add_schemas = [s for s in all_pending_schemas if not _is_source_or_covered_upd(s)]
            deferred_tables = [t for t in all_pending_tables if _is_source_or_covered_upd(t)]
            deferred_views = [v for v in all_pending_views if _is_source_or_covered_upd(v)]
            deferred_schemas = [s for s in all_pending_schemas if _is_source_or_covered_upd(s)]

            direct_add_objects = {
                "tables": direct_add_tables,
                "views": direct_add_views,
                "schemas": direct_add_schemas,
            }
            if direct_add_tables or direct_add_views or direct_add_schemas:
                logger.info(
                    f"Share '{share_name}': immediately adding "
                    f"{len(direct_add_tables) + len(direct_add_views) + len(direct_add_schemas)} "
                    f"non-source asset(s) from share_assets_to_add"
                )
                add_result = add_data_object_to_share(
                    dltshr_workspace_url=workspace_url,
                    share_name=share_name,
                    objects_to_add=direct_add_objects,
                )
                if isinstance(add_result, str) and "already" not in add_result.lower():
                    raise RuntimeError(f"Failed to add non-source data objects to share {share_name}: {add_result}")

            all_deferred = deferred_tables + deferred_views + deferred_schemas
            if all_deferred:
                logger.info(
                    f"Share '{share_name}': deferring {len(all_deferred)} source asset(s) "
                    f"— pipeline-first flow. Target assets will be attached after pipeline refresh."
                )
                if pending_asset_additions is not None:
                    pending_asset_additions.append(
                        {
                            "share_name": share_name,
                            "source_assets": all_deferred,
                            "ext_catalog_name": ext_catalog_name,
                            "ext_schema_name": ext_schema_name,
                        }
                    )
        else:
            # Explicit defer_asset_additions without pipelines — defer everything.
            all_pending = (
                objects_added.get("tables", []) + objects_added.get("views", []) + objects_added.get("schemas", [])
            )
            if all_pending:
                logger.info(
                    f"Share '{share_name}': deferring {len(all_pending)} asset addition(s) "
                    f"— deferred. Target assets will be attached after pipeline refresh."
                )
                if pending_asset_additions is not None:
                    pending_asset_additions.append(
                        {
                            "share_name": share_name,
                            "source_assets": all_pending,
                            "ext_catalog_name": ext_catalog_name,
                            "ext_schema_name": ext_schema_name,
                        }
                    )

        for rec in recipients_added:
            add_rec_result = add_recipients_to_share(
                dltshr_workspace_url=workspace_url,
                share_name=share_name,
                recipient_name=rec,
            )
            if isinstance(add_rec_result, str) and "already" not in add_rec_result.lower():
                raise RuntimeError(f"Failed to add recipient {rec} to share {share_name}: {add_rec_result}")

        # Collect removed assets for pipeline/job deletion downstream (before revoke — preflight).
        # diff-derived removals are targets (already 3-tier from Databricks).
        all_diff_removed = (
            to_remove_tables
            + to_remove_views
            + to_remove_schemas
            + to_remove_streaming
            + to_remove_foreign
            + to_remove_notebooks
            + to_remove_volumes
        )
        all_source_names = list(dict.fromkeys(_source_names_for_pipeline_delete + all_diff_removed))
        _update_preflight_targets = sorted(
            set(assets_to_remove_expanded) | set(target_assets_to_remove_explicit or [])
        )
        if (all_source_names or _update_preflight_targets) and (pipeline_repo or job_repo):
            from dbrx_api.workflow.orchestrator.removal_verify import verify_share_removal_compute_cleanup

            await verify_share_removal_compute_cleanup(
                share_name=share_name,
                resolved_target_fqns=_update_preflight_targets,
                removed_sources_for_delete=all_source_names,
                share_config=share_config,
                pipeline_repo=pipeline_repo,
                job_repo=job_repo,
            )

        # Asset removals always apply immediately (even when deferring additions)
        if _has_objects(objects_removed):
            revoke_result = revoke_data_object_from_share(
                dltshr_workspace_url=workspace_url,
                share_name=share_name,
                objects_to_revoke=objects_removed,
            )
            if isinstance(revoke_result, str):
                raise RuntimeError(f"Failed to revoke data objects from share {share_name}: {revoke_result}")
        for rec in recipients_removed:
            rem_result = remove_recipients_from_share(
                dltshr_workspace_url=workspace_url,
                share_name=share_name,
                recipient_name=rec,
            )
            if isinstance(rem_result, str) and "not found" not in rem_result.lower():
                raise RuntimeError(f"Failed to remove recipient {rec} from share {share_name}: {rem_result}")

        if (all_source_names or assets_to_remove_expanded) and (removed_assets_per_share is not None):
            removed_assets_per_share.append(
                {
                    "share_name": share_name,
                    "removed_assets": all_source_names,
                    "removed_target_assets": list(assets_to_remove_expanded),
                    "target_assets": list(target_assets_to_remove_explicit or []),
                    "ext_catalog_name": ext_catalog_name,
                    "ext_schema_name": ext_schema_name,
                }
            )

        # Collect newly added assets so the orchestrator can verify/sync their pipelines.
        all_added_assets = to_add_tables + to_add_views + to_add_schemas
        if all_added_assets and added_assets_per_share is not None:
            added_assets_per_share.append(
                {
                    "share_name": share_name,
                    "added_assets": all_added_assets,
                    "ext_catalog_name": ext_catalog_name,
                    "ext_schema_name": ext_schema_name,
                }
            )

        created_resources["shares"].append(f"{share_name} (updated)")
        logger.success(f"Updated share: {share_name}")

        # Re-read actual objects from Databricks after modifications for accurate DB state
        actual_objects = get_share_objects(share_name=share_name, dltshr_workspace_url=workspace_url)
        actual_assets = all_share_asset_fqns(actual_objects)
        actual_recipients = get_share_recipients(share_name=share_name, dltshr_workspace_url=workspace_url)

        db_entries.append(
            {
                "action": "updated",
                "share_name": share_name,
                # Use existing.name (Databricks-returned value) to match what was stored on creation.
                # share_name from YAML may differ in case, causing false SCD2 versions.
                "databricks_share_id": existing.name if hasattr(existing, "name") and existing.name else share_name,
                "description": desc,
                "storage_root": "",
                "share_assets": actual_assets,
                "recipients_attached": actual_recipients,
                "ext_catalog_name": ext_catalog_name,
                "ext_schema_name": ext_schema_name,
                "prefix_assetname": prefix_assetname,
                "share_tags": share_tags,
            }
        )
