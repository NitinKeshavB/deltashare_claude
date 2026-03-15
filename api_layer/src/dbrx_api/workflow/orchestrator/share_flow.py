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
from dbrx_api.dltshr.share import create_share
from dbrx_api.dltshr.share import delete_share
from dbrx_api.dltshr.share import get_share_objects
from dbrx_api.dltshr.share import get_share_recipients
from dbrx_api.dltshr.share import get_shares
from dbrx_api.dltshr.share import remove_recipients_from_share
from dbrx_api.dltshr.share import revoke_data_object_from_share
from dbrx_api.dltshr.share import update_share_description
from loguru import logger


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
    return bool(obj_dict and (obj_dict.get("tables") or obj_dict.get("views") or obj_dict.get("schemas")))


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

        # Determine which approach is being used for share assets
        assets_to_remove_expanded: set[str] = set()
        if share_assets_declarative:
            # Declarative approach: APPEND-ONLY — union with current assets.
            # Never removes existing assets; use share_assets_to_remove for that.
            current_assets_list_decl: list[str] = []
            existing_check_decl = get_shares(share_name=share_name, dltshr_workspace_url=workspace_url)
            if existing_check_decl:
                current_objects_decl = get_share_objects(share_name=share_name, dltshr_workspace_url=workspace_url)
                current_assets_list_decl = (
                    current_objects_decl.get("tables", [])
                    + current_objects_decl.get("views", [])
                    + current_objects_decl.get("schemas", [])
                )
            desired_share_assets = list(set(current_assets_list_decl) | set(share_assets_declarative))
            manage_assets = True  # explicitly configured — reconcile assets
            logger.debug(
                f"Share {share_name}: Using declarative share_assets (append-only). "
                f"Current={current_assets_list_decl}, Declared={share_assets_declarative}, "
                f"Desired={desired_share_assets}"
            )
        elif share_assets_to_add_explicit or share_assets_to_remove_explicit or target_assets_to_remove_explicit:
            # Explicit approach: compute based on current + add - remove
            # For NEW strategy on non-existent share, current = empty set
            current_assets_list = []
            existing_check = get_shares(share_name=share_name, dltshr_workspace_url=workspace_url)
            if existing_check:
                current_objects = get_share_objects(share_name=share_name, dltshr_workspace_url=workspace_url)
                current_assets_list = (
                    current_objects.get("tables", [])
                    + current_objects.get("views", [])
                    + current_objects.get("schemas", [])
                )

            current_set = set(current_assets_list)
            to_add_set = set(share_assets_to_add_explicit)
            to_remove_set = set(share_assets_to_remove_explicit)

            # share_assets_to_remove may contain SOURCE table names
            # (e.g. dltshr_dev.02_silver.category_data_2) which are not in
            # the share (the share holds TARGET tables).  Map source names
            # to their corresponding target table names so they are properly
            # removed from the Databricks share.
            _delta_meta = share_config.get("delta_share") or {}
            _ext_cat = _delta_meta.get("ext_catalog_name") or ""
            _ext_sch = _delta_meta.get("ext_schema_name") or ""

            # Build source→targets map from YAML pipeline configs (1:many —
            # the same source asset can feed multiple target tables via
            # different pipelines).
            _pipelines = share_config.get("pipelines") or []
            _src_to_targets: dict[str, list[str]] = {}
            for _pc in _pipelines:
                _sa = (_pc.get("source_asset") or "").strip()
                _ta = (_pc.get("target_asset") or "").strip()
                _pc_cat = (_pc.get("ext_catalog_name") or _ext_cat).strip()
                _pc_sch = (_pc.get("ext_schema_name") or _ext_sch).strip()
                if _sa and _ta and _pc_cat and _pc_sch:
                    _full_tgt = f"{_pc_cat}.{_pc_sch}.{_ta}"
                    _src_to_targets.setdefault(_sa, []).append(_full_tgt)

            # Also build from DB pipeline records (covers pipelines not in
            # the current YAML, e.g. being removed)
            if pipeline_repo is not None:
                try:
                    _db_pipelines = await pipeline_repo.list_by_share_name(share_name)
                    for _row in _db_pipelines:
                        _db_src = (_row.get("source_table") or "").strip()
                        _db_tgt = (_row.get("target_table") or "").strip()
                        if _db_src and _db_tgt:
                            existing_targets = _src_to_targets.get(_db_src, [])
                            if _db_tgt not in existing_targets:
                                _src_to_targets.setdefault(_db_src, []).append(_db_tgt)
                except Exception as _db_err:
                    logger.warning(f"DB lookup for source→target mapping failed: {_db_err}")

            # target_assets_to_remove: always treated as target names — no
            # source→target mapping needed, added directly to removal set.
            for _tgt_asset in target_assets_to_remove_explicit:
                to_remove_set.add(_tgt_asset.strip())

            # share_assets_to_remove: may contain SOURCE names, TARGET
            # names, or a mix.  Strategy:
            #   1. If it matches a current share object directly → target name
            #   2. If found in source→target mapping → expand
            #   3. Fallback heuristics (ext_cat/ext_sch, short-name match)
            expanded_remove: set[str] = set()
            for asset in to_remove_set:
                expanded_remove.add(asset)

                if asset in current_set:
                    # Already a valid target name in the share
                    logger.debug(f"Share '{share_name}': '{asset}' is already a share object (target name).")
                    continue

                if asset in _src_to_targets:
                    targets = _src_to_targets[asset]
                    if len(targets) > 1:
                        target_details = "\n".join(f"    - {t}" for t in targets)
                        raise ValueError(
                            f"Cannot remove source asset '{asset}' from share "
                            f"'{share_name}': {len(targets)} pipelines use this "
                            f"source with different targets:\n{target_details}\n\n"
                            "AMBIGUITY — to avoid a governance breach, use "
                            "'target_assets_to_remove' with the 3-tier target name "
                            "(ext_catalog.ext_schema.target_table).\n\n"
                            "Example:\n"
                            "  target_assets_to_remove:\n" + "".join(f"    - {t}\n" for t in targets)
                        )
                    expanded_remove.add(targets[0])
                    continue

                # DB fallback: maybe the user supplied a target name not
                # currently in the share but recorded in the DB.
                if pipeline_repo is not None:
                    try:
                        _db_tgt_match = await pipeline_repo.list_by_target_table(asset, include_deleted=False)
                        if _db_tgt_match:
                            logger.info(
                                f"Share '{share_name}': '{asset}' matched as target_table in DB "
                                f"(pipeline='{_db_tgt_match[0].get('pipeline_name', '?')}')."
                            )
                            continue
                    except Exception:
                        pass

                if _ext_cat and _ext_sch and "." in asset:
                    table_name = asset.rsplit(".", 1)[-1]
                    expanded_remove.add(f"{_ext_cat}.{_ext_sch}.{table_name}")
                elif "." in asset:
                    _short_name = asset.rsplit(".", 1)[-1]
                    _matched = [obj for obj in current_set if obj.rsplit(".", 1)[-1] == _short_name]
                    if len(_matched) == 1:
                        expanded_remove.add(_matched[0])
                        logger.info(
                            f"Share '{share_name}': matched source '{asset}' to "
                            f"share object '{_matched[0]}' by table name."
                        )
                    elif len(_matched) > 1:
                        logger.warning(
                            f"Share '{share_name}': asset '{asset}' matches "
                            f"{len(_matched)} share objects: {_matched}. "
                            "AMBIGUITY — use target_assets_to_remove with the full "
                            "3-tier name to avoid governance breach."
                        )

            if expanded_remove != to_remove_set:
                logger.info(
                    f"Share {share_name}: expanded removal set with target names: "
                    f"{expanded_remove - to_remove_set}"
                )
            to_remove_set = expanded_remove
            assets_to_remove_expanded = set(expanded_remove)

            desired_share_assets = list((current_set | to_add_set) - to_remove_set)
            manage_assets = True  # explicitly configured — reconcile assets
            logger.debug(
                f"Share {share_name}: Using explicit share_assets. "
                f"Current={current_set}, Add={to_add_set}, Remove={to_remove_set}, "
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
                effective_defer = defer_asset_additions or share_has_pipelines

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
                else:
                    if desired_share_assets:
                        reason = "pipeline-first flow" if share_has_pipelines else "deferred"
                        logger.info(
                            f"Share '{share_name}': deferring asset additions "
                            f"({len(desired_share_assets)} source assets) — {reason}. "
                            f"Target assets will be attached after pipeline refresh."
                        )
                    if desired_share_assets and pending_asset_additions is not None:
                        pending_asset_additions.append(
                            {
                                "share_name": share_name,
                                "source_assets": list(desired_share_assets),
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
                # When deferring or when pipelines are present, share starts
                # empty — share_assets populated later by
                # refresh_and_attach_pipeline_targets() with TARGET assets.
                recorded_share_assets = [] if effective_defer else desired_share_assets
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
        current_rec_set = set(current_recipients)

        # Only compute asset diffs when the YAML explicitly configures share_assets.
        # manage_assets=False means the field was absent/empty in YAML — leave existing assets unchanged
        # to avoid accidentally removing them and deleting their pipelines.
        if manage_assets:
            desired_set = set(desired_share_assets)
            all_current = current_tables | current_views | current_schemas

            # Removals: assets in the current share but NOT in the desired set.
            # Classify by type using the already-known current_objects (no
            # Databricks lookup needed — these assets are already in the share).
            assets_to_drop = all_current - desired_set
            to_remove_tables = list(assets_to_drop & current_tables)
            to_remove_views = list(assets_to_drop & current_views)
            to_remove_schemas = list(assets_to_drop & current_schemas)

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
            to_add_tables = to_remove_tables = []
            to_add_views = to_remove_views = []
            to_add_schemas = to_remove_schemas = []

        objects_added = {
            "tables": to_add_tables,
            "views": to_add_views,
            "schemas": to_add_schemas,
        }
        objects_removed = {
            "tables": to_remove_tables,
            "views": to_remove_views,
            "schemas": to_remove_schemas,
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
            matching_share_assets = list(current_tables | current_views | current_schemas)
            matching_recipients = list(current_rec_set) if current_rec_set else desired_recipients
            db_entries.append(
                {
                    "action": "matching",
                    "share_name": share_name,
                    "databricks_share_id": existing.name
                    if hasattr(existing, "name") and existing.name
                    else share_name,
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

            explicit_source_remove = share_config.get("share_assets_to_remove", [])
            explicit_target_remove = share_config.get("target_assets_to_remove", [])
            if explicit_source_remove or explicit_target_remove:
                # Directly revoke the expanded target names from the
                # Databricks share as a safety net. The diff may show zero
                # changes if the expansion produced names with different
                # casing or format than Databricks returns.  Revoking a
                # non-existent object is a benign no-op.
                _direct_revoke_targets: List[str] = list(explicit_target_remove)
                if manage_assets and assets_to_remove_expanded:
                    _direct_revoke_targets.extend(
                        t for t in assets_to_remove_expanded if t not in _direct_revoke_targets
                    )
                if _direct_revoke_targets:
                    _direct_objs = _assets_to_objects_dict(_direct_revoke_targets)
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
                            # Update db_entry with post-revoke state
                            _post_revoke = get_share_objects(share_name=share_name, dltshr_workspace_url=workspace_url)
                            db_entries[-1]["share_assets"] = (
                                _post_revoke.get("tables", [])
                                + _post_revoke.get("views", [])
                                + _post_revoke.get("schemas", [])
                            )
                        except Exception as _rev_err:
                            _msg = str(_rev_err)
                            if "does not exist" not in _msg.lower():
                                logger.warning(f"Share '{share_name}' (matching path): " f"revoke failed: {_rev_err}")

                if removed_assets_per_share is not None:
                    removed_assets_per_share.append(
                        {
                            "share_name": share_name,
                            "removed_assets": list(explicit_source_remove),
                            "target_assets": list(explicit_target_remove),
                            "ext_catalog_name": ext_catalog_name,
                            "ext_schema_name": ext_schema_name,
                        }
                    )
            continue

        # Governance guard (existing-share path): same logic as new-share path
        share_has_pipelines = bool(share_config.get("pipelines"))
        effective_defer = defer_asset_additions or share_has_pipelines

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

        # Asset additions: apply immediately only when NOT deferring and NOT
        # guarded by pipeline-first flow.  Source assets must never be attached
        # to Databricks shares — only target assets (after pipeline refresh).
        if not effective_defer:
            if objects_added.get("tables") or objects_added.get("views") or objects_added.get("schemas"):
                add_result = add_data_object_to_share(
                    dltshr_workspace_url=workspace_url,
                    share_name=share_name,
                    objects_to_add=objects_added,
                )
                if isinstance(add_result, str) and "already" not in add_result.lower():
                    raise RuntimeError(f"Failed to add data objects to share {share_name}: {add_result}")
        else:
            all_pending = (
                objects_added.get("tables", []) + objects_added.get("views", []) + objects_added.get("schemas", [])
            )
            if all_pending:
                reason = "pipeline-first flow" if share_has_pipelines else "deferred"
                logger.info(
                    f"Share '{share_name}': deferring {len(all_pending)} asset addition(s) "
                    f"— {reason}. Target assets will be attached after pipeline refresh."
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

        # Asset removals always apply immediately (even when deferring additions)
        if objects_removed.get("tables") or objects_removed.get("views") or objects_removed.get("schemas"):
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

        # Collect removed assets so the orchestrator can delete their pipelines
        # (DB-first, Databricks fallback) after all share Databricks ops succeed.
        all_removed_assets = to_remove_tables + to_remove_views + to_remove_schemas

        # share_assets_to_remove entries are SOURCE names — include them so
        # delete_pipelines_for_removed_assets can match by source_table in DB.
        explicit_source_remove = share_config.get("share_assets_to_remove", [])
        if explicit_source_remove:
            all_removed_assets = list(dict.fromkeys(all_removed_assets + explicit_source_remove))

        # target_assets_to_remove entries are TARGET names — pass separately
        # so the pipeline deletion function matches strictly by target_table.
        explicit_target_remove = share_config.get("target_assets_to_remove", [])

        if (all_removed_assets or explicit_target_remove) and removed_assets_per_share is not None:
            removed_assets_per_share.append(
                {
                    "share_name": share_name,
                    "removed_assets": all_removed_assets,
                    "target_assets": explicit_target_remove,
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
        actual_assets = (
            actual_objects.get("tables", []) + actual_objects.get("views", []) + actual_objects.get("schemas", [])
        )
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
