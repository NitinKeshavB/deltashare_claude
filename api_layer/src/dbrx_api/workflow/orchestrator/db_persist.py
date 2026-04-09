"""
Database persistence functions for the share pack orchestrator.

Each persist function is called incrementally after its corresponding
Databricks operation succeeds. On failure, the orchestrator soft-deletes
any already-persisted DB records alongside Databricks rollback.
"""

import json
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import TYPE_CHECKING
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from uuid import UUID
from uuid import uuid4

if TYPE_CHECKING:
    from dbrx_api.settings import Settings

from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)


def _coerce_uuid_optional(value: Any) -> Optional[UUID]:
    """Parse a domain entity id from UUID, str, or None.

    Returns None if missing or not a valid UUID string.
    """
    if value is None:
        return None
    if isinstance(value, UUID):
        return value
    try:
        return UUID(str(value))
    except (ValueError, TypeError, AttributeError):
        return None


def _format_token_expiry_for_email(expiry_dt: Optional[datetime]) -> str:
    """Format token_expiry_in_databricks for email display.

    Databricks uses 9999-12-31 as a sentinel for tokens that never expire.
    Returns a human-readable string like "April 15, 2026 at 14:00 UTC" or
    "Never expires" for None / far-future sentinel values.
    """
    if expiry_dt is None:
        return "Never expires"
    if expiry_dt.year >= 9999:
        return "Never expires"
    return expiry_dt.strftime("%B %d, %Y at %H:%M UTC")


async def persist_recipients_to_db(
    db_entries: List[Dict[str, Any]],
    share_pack_id: UUID,
    created_by: str,
    recipient_repo: Any,
) -> List[UUID]:
    """Persist recipient db_entries to the database. Returns list of persisted recipient_ids."""
    persisted_ids: List[UUID] = []
    for entry in db_entries:
        action = entry["action"]
        recipient_name = entry["recipient_name"]
        recipient_id = entry.get("recipient_id")

        # If recipient_id not in entry, look it up by name
        if not recipient_id:
            try:
                existing = await recipient_repo.list_by_recipient_name(recipient_name)
                if existing:
                    recipient_id = existing[0]["recipient_id"]
            except Exception:
                pass

        try:
            if action == "skipped":
                entry["action"] = "skipped"
                logger.info(f"Persisted recipient '{recipient_name}' to DB (skipped)")
                continue

            # For "matching" action, Databricks is already in the correct state.
            # Only skip the DB write when a record already exists — if the recipient
            # has never been persisted (e.g. created outside a share pack, or a prior
            # run failed before DB persist), we must create the initial DB record.
            if action == "matching":
                has_db_record = False
                if recipient_id:
                    existing_rec = await recipient_repo.get_current(recipient_id, include_deleted=False)
                    has_db_record = existing_rec is not None
                if not has_db_record:
                    try:
                        by_name = await recipient_repo.list_by_recipient_name(recipient_name)
                        has_db_record = bool(by_name)
                        if by_name:
                            recipient_id = by_name[0]["recipient_id"]
                    except Exception:
                        pass
                if has_db_record:
                    entry["action"] = "unchanged"
                    logger.info(f"Persisted recipient '{recipient_name}' to DB (unchanged)")
                    continue
                else:
                    logger.info(f"Recipient '{recipient_name}' matches Databricks but has no DB record — creating one")
                    action = "created"
                    entry["action"] = "created"

            # Get current version before operation (to detect if versioning occurred)
            current_before = None
            current_record_id_before = None
            if recipient_id:
                current_before = await recipient_repo.get_current(recipient_id, include_deleted=False)
                current_record_id_before = current_before.get("record_id") if current_before else None

            # For updates: carry forward ALL recipient fields from the current DB record
            # when not explicitly provided in the YAML.  Rule: omitted fields in an
            # UPDATE must NEVER overwrite existing values with blanks/defaults.
            # None signals "not specified in YAML"; any concrete value (including 0
            # or False) means "user explicitly set this".
            if action != "created" and current_before:
                # description: preserve if not provided
                if not entry.get("description") and current_before.get("description"):
                    entry["description"] = current_before["description"]

                # recipient_type: preserve if not provided
                if not entry.get("recipient_type") and current_before.get("recipient_type"):
                    entry["recipient_type"] = current_before["recipient_type"]

                # recipient_databricks_org: preserve if not provided (important for D2D)
                if not entry.get("recipient_databricks_org") and current_before.get("recipient_databricks_org"):
                    entry["recipient_databricks_org"] = current_before["recipient_databricks_org"]

                # ip_access_list: preserve if not provided (empty list means "not specified")
                if not entry.get("ip_access_list"):
                    _raw_ips = current_before.get("client_ip_addresses") or current_before.get("ip_access_list")
                    if _raw_ips:
                        if isinstance(_raw_ips, str):
                            try:
                                _parsed_ips = json.loads(_raw_ips)
                                if _parsed_ips:
                                    entry["ip_access_list"] = _parsed_ips
                            except (json.JSONDecodeError, TypeError, ValueError):
                                pass
                        elif isinstance(_raw_ips, list) and _raw_ips:
                            entry["ip_access_list"] = _raw_ips

                # token_expiry_days: carry forward so we always know the rotation interval.
                if entry.get("token_expiry_days") is None and current_before.get("token_expiry_days") is not None:
                    entry["token_expiry_days"] = current_before["token_expiry_days"]

                # token_rotation_enabled: carry forward
                if entry.get("token_rotation_enabled") is None:
                    prev_rotation = current_before.get("token_rotation") or current_before.get(
                        "token_rotation_enabled"
                    )
                    if prev_rotation is not None:
                        entry["token_rotation_enabled"] = prev_rotation

                # token_expires_on: always carry forward from previous version unless
                # this update explicitly set a new value.
                if entry.get("token_expires_on") is None and current_before.get("token_expires_on") is not None:
                    entry["token_expires_on"] = current_before["token_expires_on"]

                # databricks_recipient_id: preserve
                if not entry.get("databricks_recipient_id") and current_before.get("recipient_databricks_id"):
                    entry["databricks_recipient_id"] = current_before["recipient_databricks_id"]

            _resolved_expiry = entry.get("token_expiry_days")
            _resolved_rotation = entry.get("token_rotation_enabled")

            if action == "created":
                await recipient_repo.create_from_config(
                    recipient_id=recipient_id,
                    share_pack_id=share_pack_id,
                    recipient_name=recipient_name,
                    databricks_recipient_id=entry["databricks_recipient_id"],
                    recipient_contact_email=created_by,
                    recipient_type=entry["recipient_type"],
                    recipient_databricks_org=entry.get("recipient_databricks_org"),
                    ip_access_list=entry.get("ip_access_list", []),
                    token_expiry_days=_resolved_expiry if _resolved_expiry is not None else 0,
                    token_rotation_enabled=_resolved_rotation if _resolved_rotation is not None else False,
                    token_expires_on=entry.get("token_expires_on"),
                    description=entry.get("description", ""),
                    created_by=created_by,
                )
            else:
                await recipient_repo.upsert_from_config(
                    share_pack_id=share_pack_id,
                    recipient_name=recipient_name,
                    databricks_recipient_id=entry["databricks_recipient_id"],
                    recipient_contact_email=created_by,
                    recipient_type=entry["recipient_type"],
                    recipient_databricks_org=entry.get("recipient_databricks_org"),
                    ip_access_list=entry.get("ip_access_list", []),
                    token_expiry_days=_resolved_expiry if _resolved_expiry is not None else 0,
                    token_rotation_enabled=_resolved_rotation if _resolved_rotation is not None else False,
                    token_expires_on=entry.get("token_expires_on"),
                    description=entry.get("description", ""),
                    created_by=created_by,
                    recipient_id=None,
                )

            # Check if versioning actually occurred
            # If we still don't have recipient_id, look it up again after upsert
            if not recipient_id:
                try:
                    existing = await recipient_repo.list_by_recipient_name(recipient_name)
                    if existing:
                        recipient_id = existing[0]["recipient_id"]
                except Exception:
                    pass

            if recipient_id:
                current_after = await recipient_repo.get_current(recipient_id, include_deleted=False)
                current_record_id_after = current_after.get("record_id") if current_after else None

                # Update action based on what actually happened
                if current_record_id_before is None and current_record_id_after:
                    entry["action"] = "created"
                elif current_record_id_before == current_record_id_after:
                    entry["action"] = "unchanged"
                else:
                    entry["action"] = "updated"

            if recipient_id:
                persisted_ids.append(recipient_id)
            logger.info(f"Persisted recipient '{recipient_name}' to DB " f"({entry.get('action', 'unknown')})")
        except Exception as db_err:
            logger.opt(exception=True).warning(
                f"Failed to persist recipient '{recipient_name}' ({action}) to DB: {db_err}"
            )
    return persisted_ids


async def persist_activation_tokens_to_db(
    activation_token_entries: List[Dict[str, Any]],
    recipient_db_entries: List[Dict[str, Any]],
    activation_token_repo: Any,
    created_by: str = "orchestrator",
    settings: Optional["Settings"] = None,
) -> tuple:
    """Persist D2O activation token entries.

    Returns (persisted_ids, email_warnings) where:
        persisted_ids: List of persisted activation_token_id UUIDs
        email_warnings: List of warning strings for D2O recipients whose activation
                        email could not be sent (no configurator emails configured)

    Resolves recipient_id from recipient_db_entries by matching on recipient_name.
    For token rotations, marks the previous token as ROTATED before recording the new one.

    Args:
        activation_token_entries: Token info dicts from recipient_flow._extract_token_info
        recipient_db_entries: Recipient db_entries (to resolve recipient_id)
        activation_token_repo: RecipientActivationTokenRepository instance
        created_by: Who triggered the operation (requestor email for share packs, 'api' for API)
        settings: Optional merged Settings for D2O email / SendGrid (queue worker)
    """
    persisted_ids: List[UUID] = []
    email_warnings: List[str] = []
    _emailed_recipients: set = set()  # Track recipients already emailed (one email per recipient)
    # Build name -> recipient_id mapping from recipient_db_entries
    name_to_recipient_id: Dict[str, UUID] = {}
    for entry in recipient_db_entries:
        rid = entry.get("recipient_id")
        rname = entry.get("recipient_name")
        if rid and rname:
            name_to_recipient_id[rname] = rid

    for token_entry in activation_token_entries:
        recipient_name = token_entry["recipient_name"]
        try:
            # Resolve recipient_id
            recipient_id = name_to_recipient_id.get(recipient_name)
            if not recipient_id:
                # Fallback: look up by name in the activation token repo
                existing = await activation_token_repo.list_by_recipient_name(recipient_name)
                if existing:
                    recipient_id = existing[0]["recipient_id"]
                else:
                    # Look up from recipient repo (it must exist by now)
                    recipient_id = UUID(int=0)
                    logger.warning(f"Could not resolve recipient_id for activation token '{recipient_name}'")

            change_reason = token_entry.get("change_reason", "Token generated")
            _reason_lower = change_reason.lower()
            is_rotation = "rotat" in _reason_lower
            is_expiry_extension = (
                "expiry" in _reason_lower and "rotat" not in _reason_lower and "creation" not in _reason_lower
            )

            _old_expires_at: Optional[datetime] = None
            if is_rotation:
                _old_expire_secs = token_entry.get("old_token_expire_in_seconds", 0)
                _old_expires_at = datetime.now(timezone.utc)
                if _old_expire_secs > 0:
                    _old_expires_at = datetime.now(timezone.utc) + timedelta(seconds=_old_expire_secs)
                await activation_token_repo.mark_rotated(
                    recipient_name,
                    created_by=created_by,
                    old_token_expires_at=_old_expires_at,
                )

            _record_id = None
            _entity_activation_token_id = None
            if is_expiry_extension:
                existing_tokens = await activation_token_repo.list_by_recipient_name(recipient_name)
                if existing_tokens:
                    current = existing_tokens[0]
                    _entity_activation_token_id = current.get("activation_token_id")
                    _record_id = await activation_token_repo.record_token(
                        recipient_id=recipient_id,
                        recipient_name=recipient_name,
                        activation_url=current.get("activation_url"),
                        token_generated_at=current.get("token_generated_at"),
                        token_expiry_in_days=token_entry.get("token_expiry_in_days"),
                        token_expiry_in_databricks=token_entry.get("token_expiry_in_databricks"),
                        token_status=current.get("token_status", "ACTIVE"),
                        databricks_token_id=current.get("databricks_token_id"),
                        activated=current.get("activated", False),
                        request_source=token_entry.get("request_source", "share_pack"),
                        created_by=created_by,
                        change_reason=change_reason,
                        activation_token_id=_entity_activation_token_id,
                    )
                else:
                    _record_id = await activation_token_repo.record_token(
                        recipient_id=recipient_id,
                        recipient_name=recipient_name,
                        activation_url=token_entry.get("activation_url"),
                        token_generated_at=token_entry.get("token_generated_at"),
                        token_expiry_in_days=token_entry.get("token_expiry_in_days"),
                        token_expiry_in_databricks=token_entry.get("token_expiry_in_databricks"),
                        token_status="ACTIVE",
                        databricks_token_id=token_entry.get("databricks_token_id"),
                        activated=token_entry.get("activated", False),
                        request_source=token_entry.get("request_source", "share_pack"),
                        created_by=created_by,
                        change_reason=change_reason,
                    )
            else:
                # Carry forward activation_url, token_generated_at,
                # databricks_token_id, and old_token_expires_at from the
                # existing DB record when the token_entry doesn't have them.
                _prev: Dict[str, Any] = {}
                _prev_list = await activation_token_repo.list_by_recipient_name(recipient_name)
                if _prev_list:
                    _prev = _prev_list[0]

                _act_url = token_entry.get("activation_url") or _prev.get("activation_url")
                _gen_at = token_entry.get("token_generated_at") or _prev.get("token_generated_at")
                _tok_id = token_entry.get("databricks_token_id") or _prev.get("databricks_token_id")
                _old_exp = _old_expires_at or _prev.get("old_token_expires_at")
                _activated = token_entry.get("activated")
                if _activated is None:
                    _activated = _prev.get("activated", False)

                _record_id = await activation_token_repo.record_token(
                    recipient_id=recipient_id,
                    recipient_name=recipient_name,
                    activation_url=_act_url,
                    token_generated_at=_gen_at,
                    token_expiry_in_days=token_entry.get("token_expiry_in_days"),
                    token_expiry_in_databricks=token_entry.get("token_expiry_in_databricks"),
                    old_token_expires_at=_old_exp,
                    token_status=token_entry.get("token_status", "ACTIVE"),
                    databricks_token_id=_tok_id,
                    activated=_activated,
                    request_source=token_entry.get("request_source", "share_pack"),
                    created_by=created_by,
                    change_reason=change_reason,
                )

            # Resolve entity activation_token_id if not yet known (non-expiry-extension path)
            if not _entity_activation_token_id and _record_id:
                try:
                    _persisted_tokens = await activation_token_repo.list_by_recipient_name(recipient_name)
                    if _persisted_tokens:
                        _entity_activation_token_id = _persisted_tokens[0].get("activation_token_id")
                except Exception:
                    pass

            if _record_id:
                persisted_ids.append(_record_id)
            logger.info(f"Persisted activation token for '{recipient_name}' ({change_reason})")

            # Send D2O activation URL email — one email per recipient
            if recipient_name not in _emailed_recipients:
                _recipient_type = next(
                    (
                        r.get("recipient_type", "")
                        for r in recipient_db_entries
                        if r.get("recipient_name") == recipient_name
                    ),
                    "",
                )
                if str(_recipient_type).upper() == "D2O":
                    # Read activation URL + token expiry from the DB record we just persisted
                    # (not from token_entry which may lack activation_url for the second recipient)
                    _act_url = None
                    _db_token_expiry = None
                    try:
                        _persisted = await activation_token_repo.list_by_recipient_name(recipient_name)
                        if _persisted:
                            _act_url = _persisted[0].get("activation_url")
                            _db_token_expiry = _persisted[0].get("token_expiry_in_databricks")
                    except Exception:
                        pass

                    if not _act_url:
                        logger.warning(f"D2O email skipped for '{recipient_name}': no activation_url in DB record")
                    else:
                        try:
                            from dbrx_api.workflow.email.d2o_notifier import notify_d2o_activation

                            _event = "ROTATED" if change_reason and "rotat" in change_reason.lower() else "NEW"
                            if change_reason and "extend" in change_reason.lower():
                                _event = "EXTENDED"

                            # Resolve configurator emails for THIS recipient
                            _config_emails: list = []
                            _config_source = "none"
                            for _re in recipient_db_entries:
                                if _re.get("recipient_name") == recipient_name and _re.get("configurator_emails"):
                                    _config_emails = _re["configurator_emails"]
                                    _config_source = "matched_recipient"
                                    break
                            # Fallback: use any recipient's configurator emails
                            if not _config_emails:
                                for _re in recipient_db_entries:
                                    if _re.get("configurator_emails"):
                                        _config_emails = _re["configurator_emails"]
                                        _config_source = "fallback_any_recipient"
                                        break

                            logger.info(
                                "D2O activation email: resolved configurator list",
                                recipient_name=recipient_name,
                                configurator_count=len(_config_emails) if _config_emails else 0,
                                configurator_source=_config_source,
                            )

                            if not _config_emails:
                                _warn = (
                                    f"D2O activation email NOT sent for recipient '{recipient_name}': "
                                    f"no configurator emails configured. "
                                    f"Please request credentials from your admin or add a configurator "
                                    f"to the tenant/project via tenant onboarding."
                                )
                                email_warnings.append(_warn)
                                logger.warning(_warn)

                            if _config_emails:
                                await notify_d2o_activation(
                                    pool=activation_token_repo.pool,
                                    recipient_name=recipient_name,
                                    activation_url=_act_url,
                                    token_expiry=_format_token_expiry_for_email(_db_token_expiry),
                                    event_type=_event,
                                    requestor=created_by,
                                    configurator_emails=_config_emails,
                                    activation_token_id=_entity_activation_token_id,
                                    settings=settings,
                                )
                                _emailed_recipients.add(recipient_name)
                        except Exception as email_err:
                            logger.opt(exception=True).error(f"D2O email failed for '{recipient_name}': {email_err}")

        except Exception as db_err:
            logger.opt(exception=True).warning(f"Failed to persist activation token for '{recipient_name}': {db_err}")
    return persisted_ids, email_warnings


async def persist_shares_to_db(
    db_entries: List[Dict[str, Any]],
    share_pack_id: UUID,
    share_repo: Any,
    created_by: str = "orchestrator",
    removed_targets_by_share: Optional[Dict[str, set]] = None,
) -> Dict[str, UUID]:
    """
    Persist share db_entries to the database after all Databricks ops succeed.

    Args:
        removed_targets_by_share: Per-share set of 3-tier target names that
            were revoked in this request.  Used to prevent carry-forward
            logic from restoring removed assets from old DB records.

    Returns:
        Mapping of share_name -> share_id for pipeline DB writes.
    """
    share_name_to_id: Dict[str, UUID] = {}

    for entry in db_entries:
        action = entry["action"]
        share_name = entry["share_name"]
        share_id = entry.get("share_id")

        # If share_id not in entry, look it up by name
        if not share_id:
            try:
                existing = await share_repo.list_by_share_name(share_name)
                if existing:
                    share_id = existing[0]["share_id"]
            except Exception:
                pass

        try:
            # For "matching" action, Databricks is already in the correct state.
            # Only skip the DB write when a record already exists — if the share
            # has never been persisted (e.g. created outside a share pack, or a prior
            # run failed before DB persist), we must create the initial DB record.
            if action == "matching":
                has_db_record = False
                _existing_db_rec = None
                if share_id:
                    _existing_db_rec = await share_repo.get_current(share_id, include_deleted=False)
                    has_db_record = _existing_db_rec is not None
                if not has_db_record:
                    try:
                        by_name = await share_repo.list_by_share_name(share_name)
                        has_db_record = bool(by_name)
                        if by_name:
                            share_id = by_name[0]["share_id"]
                            _existing_db_rec = by_name[0]
                    except Exception:
                        pass
                if has_db_record:
                    # Check if share_assets changed (e.g. targets added/removed
                    # by refresh_and_attach_pipeline_targets or asset removal).
                    # If they differ, proceed with upsert instead of skipping.
                    _db_raw_assets = (_existing_db_rec or {}).get("share_assets")
                    if isinstance(_db_raw_assets, str):
                        try:
                            _db_raw_assets = json.loads(_db_raw_assets)
                        except (json.JSONDecodeError, TypeError, ValueError):
                            _db_raw_assets = []
                    _db_asset_set = set(_db_raw_assets or [])
                    _entry_asset_set = set(entry.get("share_assets") or [])
                    if _db_asset_set == _entry_asset_set:
                        share_name_to_id[share_name] = share_id
                        entry["action"] = "unchanged"
                        logger.info(f"Persisted share '{share_name}' to DB (unchanged)")
                        continue
                    else:
                        logger.info(
                            f"Share '{share_name}' matches Databricks but share_assets "
                            f"changed in DB. DB={sorted(_db_asset_set)}, "
                            f"Entry={sorted(_entry_asset_set)}. Updating DB record."
                        )
                        action = "updated"
                        entry["action"] = "updated"
                else:
                    logger.info(f"Share '{share_name}' matches Databricks but has no DB record — creating one")
                    action = "created"
                    entry["action"] = "created"

            # Get current version before operation (to detect if versioning occurred)
            current_before = None
            current_record_id_before = None
            if share_id:
                current_before = await share_repo.get_current(share_id, include_deleted=False)
                current_record_id_before = current_before.get("record_id") if current_before else None

            # For updates: carry forward ALL share fields from the current DB record
            # when not explicitly provided in the YAML.  Rule: omitted fields in an
            # UPDATE must NEVER overwrite existing values with blanks/defaults.
            if action != "created" and current_before:
                # --- databricks_share_id case fix ---
                stored_dbrx_id = (current_before.get("databricks_share_id") or "").strip()
                new_dbrx_id = (entry.get("databricks_share_id") or "").strip()
                if stored_dbrx_id and new_dbrx_id and stored_dbrx_id.lower() == new_dbrx_id.lower():
                    if stored_dbrx_id != new_dbrx_id:
                        logger.debug(
                            f"Share '{share_name}': preserving databricks_share_id case from DB "
                            f"('{new_dbrx_id}' → '{stored_dbrx_id}')"
                        )
                    entry["databricks_share_id"] = stored_dbrx_id

                # --- preserve ALL optional metadata fields when not provided in YAML ---
                for _field in ("ext_catalog_name", "ext_schema_name", "prefix_assetname"):
                    if not entry.get(_field) and current_before.get(_field):
                        entry[_field] = current_before[_field]

                # description: preserve if not provided in YAML
                if not entry.get("description") and current_before.get("description"):
                    entry["description"] = current_before["description"]

                # storage_root: preserve if not provided
                if not entry.get("storage_root") and current_before.get("storage_root"):
                    entry["storage_root"] = current_before["storage_root"]

                # share_assets: preserve if not provided (empty list means "not specified")
                # Note: for UPDATE, the orchestrator computes effective assets from Databricks
                # state. Only carry forward when the entry has an empty/missing list AND the
                # DB has a recorded value.
                if not entry.get("share_assets"):
                    _raw_assets = current_before.get("share_assets")
                    if _raw_assets:
                        if isinstance(_raw_assets, str):
                            try:
                                _parsed_assets = json.loads(_raw_assets)
                                if _parsed_assets:
                                    entry["share_assets"] = _parsed_assets
                            except (json.JSONDecodeError, TypeError, ValueError):
                                pass
                        elif isinstance(_raw_assets, list) and _raw_assets:
                            entry["share_assets"] = _raw_assets

                # After carry-forward, scrub any assets that were explicitly
                # removed in this request to prevent the old DB record from
                # resurrecting revoked targets.
                _revoked = (removed_targets_by_share or {}).get(share_name, set())
                if _revoked and entry.get("share_assets"):
                    _before_len = len(entry["share_assets"])
                    entry["share_assets"] = [a for a in entry["share_assets"] if a.strip().lower() not in _revoked]
                    _scrubbed = _before_len - len(entry["share_assets"])
                    if _scrubbed:
                        logger.info(
                            f"Share '{share_name}': carry-forward scrubbed {_scrubbed} "
                            f"revoked target(s) from share_assets"
                        )

                # recipients_attached: preserve if not provided
                if not entry.get("recipients_attached"):
                    _raw_recips = current_before.get("recipients")
                    if _raw_recips:
                        if isinstance(_raw_recips, str):
                            try:
                                _parsed_recips = json.loads(_raw_recips)
                                if _parsed_recips:
                                    entry["recipients_attached"] = _parsed_recips
                            except (json.JSONDecodeError, TypeError, ValueError):
                                pass
                        elif isinstance(_raw_recips, list) and _raw_recips:
                            entry["recipients_attached"] = _raw_recips

                # share_tags: entry holds a list ([] when absent from YAML); DB holds a JSON string.
                if not entry.get("share_tags"):
                    _raw_tags = current_before.get("share_tags")
                    if _raw_tags:
                        if isinstance(_raw_tags, str):
                            try:
                                _parsed = json.loads(_raw_tags)
                                if _parsed:
                                    entry["share_tags"] = _parsed
                            except (json.JSONDecodeError, TypeError, ValueError):
                                pass
                        elif isinstance(_raw_tags, list) and _raw_tags:
                            entry["share_tags"] = _raw_tags

            if action == "created":
                returned_id = await share_repo.create_from_config(
                    share_id=share_id,
                    share_pack_id=share_pack_id,
                    share_name=share_name,
                    databricks_share_id=entry["databricks_share_id"],
                    description=entry.get("description", ""),
                    storage_root=entry.get("storage_root", ""),
                    share_assets=entry.get("share_assets", []),
                    recipients_attached=entry.get("recipients_attached", []),
                    ext_catalog_name=entry.get("ext_catalog_name", ""),
                    ext_schema_name=entry.get("ext_schema_name", ""),
                    prefix_assetname=entry.get("prefix_assetname", ""),
                    share_tags=entry.get("share_tags", []),
                    created_by=created_by,
                )
            else:
                returned_id = await share_repo.upsert_from_config(
                    share_pack_id=share_pack_id,
                    share_name=share_name,
                    databricks_share_id=entry["databricks_share_id"],
                    share_assets=entry.get("share_assets", []),
                    recipients_attached=entry.get("recipients_attached", []),
                    description=entry.get("description", ""),
                    ext_catalog_name=entry.get("ext_catalog_name", ""),
                    ext_schema_name=entry.get("ext_schema_name", ""),
                    prefix_assetname=entry.get("prefix_assetname", ""),
                    share_tags=entry.get("share_tags", []),
                    created_by=created_by,
                    share_id=None,
                )

            # CRITICAL: ALWAYS look up the permanent share_id from the DB after the write.
            # create_from_config may override the passed share_id when an existing or
            # soft-deleted record with the same share_name already exists (to reuse the
            # existing entity key and avoid unique constraint violations). The entry's
            # share_id (a fresh uuid4() from ensure_shares) may therefore differ from the
            # actual share_id stored in the DB. Using the stale uuid4() for pipeline
            # references causes share_id mismatches that break DELETE provisioning lookups.
            try:
                existing = await share_repo.list_by_share_name(share_name)
                if existing:
                    actual_share_id = existing[0]["share_id"]
                    if share_id and actual_share_id != share_id:
                        logger.info(
                            f"Share '{share_name}': create_from_config used existing share_id "
                            f"{actual_share_id} (entry had {share_id})"
                        )
                    share_id = actual_share_id
                else:
                    # Check soft-deleted too — create_from_config reuses soft-deleted share_ids
                    deleted = await share_repo.list_by_share_name(share_name, include_deleted=True)
                    if deleted:
                        actual_share_id = deleted[0]["share_id"]
                        if share_id and actual_share_id != share_id:
                            logger.info(
                                f"Share '{share_name}': create_from_config used soft-deleted share_id "
                                f"{actual_share_id} (entry had {share_id})"
                            )
                        share_id = actual_share_id
            except Exception:
                pass

            # NOW set the mapping with the permanent share_id (or returned_id as last resort)
            # CRITICAL: Use permanent share_id for foreign key references, NOT record_id
            final_id = share_id if share_id else returned_id
            share_name_to_id[share_name] = final_id
            if share_id != returned_id and returned_id:
                logger.info(
                    f"Share '{share_name}': Using permanent share_id={share_id} "
                    f"(not record_id={returned_id}) for pipeline references"
                )

            if share_id:
                current_after = await share_repo.get_current(share_id, include_deleted=False)
                current_record_id_after = current_after.get("record_id") if current_after else None

                # Update action based on what actually happened
                if current_record_id_before is None and current_record_id_after:
                    entry["action"] = "created"
                elif current_record_id_before == current_record_id_after:
                    entry["action"] = "unchanged"
                else:
                    entry["action"] = "updated"

            logger.info(f"Persisted share '{share_name}' to DB ({entry['action']})")
        except Exception as db_err:
            logger.opt(exception=True).warning(f"Failed to persist share '{share_name}' ({action}) to DB: {db_err}")

    return share_name_to_id


async def persist_pipelines_to_db(
    db_entries: List[Dict[str, Any]],
    share_pack_id: UUID,
    share_name_to_id: Dict[str, UUID],
    share_repo: Any,
    pipeline_repo: Any,
    created_by: str = "orchestrator",
    workspace_url: Optional[str] = None,
) -> List[UUID]:
    """Persist pipeline db_entries to the database. Returns list of persisted pipeline_ids."""
    persisted_ids: List[UUID] = []
    for entry in db_entries:
        action = entry["action"]
        pipeline_name = entry["pipeline_name"]
        pipeline_id = entry.get("pipeline_id")
        share_name = entry["share_name"]

        # If pipeline_id not in entry, look it up by name.
        # CRITICAL: Always prefer the record belonging to the SAME share so
        # cross-share (reused) pipelines update the correct DB row.
        if not pipeline_id:
            try:
                existing = await pipeline_repo.list_by_pipeline_name(pipeline_name)
                if existing:
                    _target_share_id = share_name_to_id.get(share_name)
                    same_share = (
                        [r for r in existing if r.get("share_id") == _target_share_id] if _target_share_id else []
                    )
                    if same_share:
                        if len(same_share) > 1:
                            logger.error(
                                f"Pipeline '{pipeline_name}': multiple current DB rows for share "
                                f"'{share_name}' (count={len(same_share)}); "
                                f"using pipeline_id={same_share[0]['pipeline_id']}. "
                                "Resolve duplicate is_current rows for this share and pipeline_name."
                            )
                        pipeline_id = same_share[0]["pipeline_id"]
                    elif action == "created":
                        pass  # leave pipeline_id as None → fresh independent entry
                    else:
                        pipeline_id = existing[0]["pipeline_id"]
            except Exception:
                pass

        # Resolve share_id - CRITICAL: Always use the most recent current share_id
        share_id = share_name_to_id.get(share_name)
        if not share_id:
            # Fallback: Query database for current share
            # First try: shares in this share pack
            try:
                share_pack_shares = await share_repo.list_by_share_pack(share_pack_id)
                match = next((s for s in share_pack_shares if s["share_name"] == share_name), None)
                if match:
                    share_id = match["share_id"]
                else:
                    # Second try: shares across all share packs
                    all_share_records = await share_repo.list_by_share_name(share_name)
                    # Prefer share from same share_pack if multiple exist
                    for record in all_share_records:
                        if record.get("share_pack_id") == share_pack_id:
                            share_id = record["share_id"]
                            break
                    # If no match in same share_pack, use first current share
                    if not share_id and all_share_records:
                        share_id = all_share_records[0]["share_id"]
            except Exception:
                pass

        if not share_id:
            logger.warning(
                f"Pipeline DB write skipped for '{pipeline_name}': " f"no share_id found for share_name={share_name}"
            )
            continue

        # CRITICAL: Check if pipeline's share_id needs updating (stale reference)
        if pipeline_id:
            current_pipeline = await pipeline_repo.get_current(pipeline_id, include_deleted=False)
            if current_pipeline:
                old_share_id = current_pipeline.get("share_id")
                if old_share_id != share_id:
                    logger.warning(
                        f"Pipeline '{pipeline_name}' has STALE share_id: " f"{old_share_id} → {share_id}. Will update."
                    )
                    # Force action to 'updated' to ensure upsert updates share_id
                    entry["action"] = "updated"

        try:
            # For "matching" action (and not overridden to "updated" by the stale
            # share_id check above), pipeline is up-to-date in Databricks and DB.
            # Only skip when a DB record already exists.
            if entry["action"] == "matching":
                has_db_record = False
                if pipeline_id:
                    existing_rec = await pipeline_repo.get_current(pipeline_id, include_deleted=False)
                    has_db_record = existing_rec is not None
                if not has_db_record:
                    try:
                        by_name = await pipeline_repo.list_by_pipeline_name(pipeline_name)
                        has_db_record = bool(by_name)
                        if by_name:
                            pipeline_id = by_name[0]["pipeline_id"]
                    except Exception:
                        pass
                if has_db_record:
                    entry["action"] = "unchanged"
                    logger.info(f"Persisted pipeline '{pipeline_name}' to DB (unchanged)")
                    continue
                else:
                    logger.info(f"Pipeline '{pipeline_name}' matches Databricks but has no DB record — creating one")
                    action = "created"
                    entry["action"] = "created"

            # Get current version before operation (to detect if versioning occurred)
            current_before = None
            current_record_id_before = None
            if pipeline_id:
                current_before = await pipeline_repo.get_current(pipeline_id, include_deleted=False)
                current_record_id_before = current_before.get("record_id") if current_before else None

            # For updates: carry forward ALL pipeline fields from the current DB record
            # when not explicitly provided in the YAML.  Rule: omitted fields in an
            # UPDATE must NEVER overwrite existing values with blanks/defaults.
            if action != "created" and current_before:
                # notification_emails: DB column is "notification_list" (JSON string).
                # New format: structured {"on_success","on_failure","on_start"} lists.
                # Legacy format: flat ["email1", "email2", ...] → same recipients on all channels.
                _entry_notifs = entry.get("notification_emails")
                _notif_is_empty = not _entry_notifs or (
                    isinstance(_entry_notifs, dict) and not any(_entry_notifs.values())
                )
                if _notif_is_empty:
                    _raw_notifs = current_before.get("notification_list") or "{}"
                    try:
                        _parsed_notifs = (
                            json.loads(_raw_notifs) if isinstance(_raw_notifs, str) else (_raw_notifs or {})
                        )
                        if _parsed_notifs:
                            if isinstance(_parsed_notifs, list):
                                _lst = list(_parsed_notifs)
                                _parsed_notifs = {
                                    "on_success": list(_lst),
                                    "on_failure": list(_lst),
                                    "on_start": list(_lst),
                                }
                            entry["notification_emails"] = _parsed_notifs
                    except (json.JSONDecodeError, TypeError, ValueError):
                        pass

                # tags: DB column is "tags" (JSON string)
                if entry.get("tags") is None or entry.get("tags") == {}:
                    _raw_tags = current_before.get("tags") or "{}"
                    try:
                        _parsed_tags = json.loads(_raw_tags) if isinstance(_raw_tags, str) else (_raw_tags or {})
                        if _parsed_tags:
                            entry["tags"] = _parsed_tags
                    except (json.JSONDecodeError, TypeError, ValueError):
                        pass

                # cron_expression and timezone: DB column for timezone is "cron_timezone"
                if not entry.get("cron_expression") and current_before.get("cron_expression"):
                    entry["cron_expression"] = current_before["cron_expression"]
                if not entry.get("timezone") and current_before.get("cron_timezone"):
                    entry["timezone"] = current_before["cron_timezone"]

                # key_columns: preserve if absent in YAML
                if not entry.get("key_columns") and current_before.get("key_columns"):
                    entry["key_columns"] = current_before["key_columns"]

                # scd_type: preserve if absent in YAML
                if not entry.get("scd_type") and current_before.get("scd_type"):
                    entry["scd_type"] = str(current_before["scd_type"])

                # serverless: preserve from prior DB record when not explicitly set in YAML,
                # so an absent key doesn't accidentally flip a serverless pipeline to cluster.
                if "serverless" not in entry or entry.get("serverless") is None:
                    if current_before.get("serverless") is not None:
                        entry["serverless"] = current_before["serverless"]

                # continuous: preserve from prior DB record when absent
                if "continuous" not in entry or entry.get("continuous") is None:
                    if current_before.get("continuous") is not None:
                        entry["continuous"] = current_before["continuous"]

                # schedule_type: preserve from prior DB record when absent
                if not entry.get("schedule_type") and current_before.get("schedule_type"):
                    entry["schedule_type"] = current_before["schedule_type"]

                # cluster_config: preserve from prior DB record when absent in YAML
                if entry.get("cluster_config") is None:
                    _raw_cc = current_before.get("cluster_config")
                    if _raw_cc:
                        try:
                            _parsed_cc = json.loads(_raw_cc) if isinstance(_raw_cc, str) else _raw_cc
                            if _parsed_cc:
                                if isinstance(_parsed_cc, dict):
                                    _parsed_cc.pop("label", None)
                                entry["cluster_config"] = _parsed_cc
                        except (json.JSONDecodeError, TypeError, ValueError):
                            pass

                # databricks_job_id: preserve from prior DB record when absent
                if not entry.get("databricks_job_id") and current_before.get("databricks_job_id"):
                    entry["databricks_job_id"] = current_before["databricks_job_id"]

                # source_table: preserve (immutable but should never go blank)
                if not entry.get("source_table") and current_before.get("source_table"):
                    entry["source_table"] = current_before["source_table"]

                # target_table: preserve
                if not entry.get("target_table") and current_before.get("target_table"):
                    entry["target_table"] = current_before["target_table"]

                # databricks_pipeline_id: preserve
                if not entry.get("databricks_pipeline_id") and current_before.get("databricks_pipeline_id"):
                    entry["databricks_pipeline_id"] = current_before["databricks_pipeline_id"]

            # Cross-share reuse: new business-key pipeline_id with action "created" may still
            # have empty tags if snapshot missed schedule-only tags; copy from a sibling row.
            if action == "created":
                _e_tags_cf = entry.get("tags")
                _tags_still_empty = (
                    _e_tags_cf is None or _e_tags_cf == {} or (isinstance(_e_tags_cf, dict) and not _e_tags_cf)
                )
                if _tags_still_empty and entry.get("databricks_pipeline_id"):
                    try:
                        _siblings = await pipeline_repo.list_by_databricks_pipeline_id(
                            str(entry["databricks_pipeline_id"]),
                            include_deleted=False,
                        )
                        for _srow in _siblings or []:
                            _raw_t = _srow.get("tags") or "{}"
                            _parsed_t = json.loads(_raw_t) if isinstance(_raw_t, str) else (_raw_t or {})
                            if isinstance(_parsed_t, dict) and _parsed_t:
                                entry["tags"] = _parsed_t
                                logger.info(
                                    f"Pipeline '{pipeline_name}': carry-forward {len(_parsed_t)} tag(s) "
                                    "from sibling DB row (reuse create)"
                                )
                                break
                    except Exception as _sib_exc:
                        logger.debug(f"Sibling tag carry-forward skipped for '{pipeline_name}': {_sib_exc}")

            if action == "created":
                await pipeline_repo.create_from_config(
                    pipeline_id=pipeline_id or uuid4(),
                    share_id=share_id,
                    share_pack_id=share_pack_id,
                    pipeline_name=pipeline_name,
                    databricks_pipeline_id=entry["databricks_pipeline_id"],
                    source_table=entry.get("source_table", ""),
                    target_table=entry.get("target_table", ""),
                    scd_type=entry.get("scd_type", "2"),
                    key_columns=entry.get("key_columns", ""),
                    schedule_type=entry.get("schedule_type", "CRON"),
                    cron_expression=entry.get("cron_expression", ""),
                    timezone=entry.get("timezone", "UTC"),
                    serverless=entry.get("serverless", False),
                    cluster_config=entry.get("cluster_config"),
                    tags=entry.get("tags", {}),
                    notification_emails=entry.get("notification_emails", []),
                    created_by=created_by,
                    databricks_job_id=entry.get("databricks_job_id"),
                    pre_continuous_serverless=entry.get("pre_continuous_serverless"),
                    pre_continuous_cluster_config=entry.get("pre_continuous_cluster_config"),
                )
                # create_from_config may remap to an existing same-share row; refresh canonical id.
                try:
                    _post_create = await pipeline_repo.list_by_pipeline_name(pipeline_name)
                    if _post_create:
                        _same_after = [r for r in _post_create if r.get("share_id") == share_id]
                        if _same_after:
                            pipeline_id = _same_after[0]["pipeline_id"]
                except Exception:
                    pass
            else:
                await pipeline_repo.upsert_from_config(
                    share_id=share_id,
                    share_pack_id=share_pack_id,
                    pipeline_name=pipeline_name,
                    databricks_pipeline_id=entry["databricks_pipeline_id"],
                    source_table=entry.get("source_table", ""),
                    target_table=entry.get("target_table", ""),
                    scd_type=entry.get("scd_type", "2"),
                    key_columns=entry.get("key_columns", ""),
                    schedule_type=entry.get("schedule_type", "CRON"),
                    cron_expression=entry.get("cron_expression", ""),
                    timezone=entry.get("timezone", "UTC"),
                    serverless=entry.get("serverless", False),
                    cluster_config=entry.get("cluster_config"),
                    tags=entry.get("tags"),
                    notification_emails=entry.get("notification_emails", []),
                    created_by=created_by,
                    databricks_job_id=entry.get("databricks_job_id"),
                    change_reason=entry.get("change_reason_override"),
                )

            # Check if versioning actually occurred
            # If we still don't have pipeline_id, look it up again after upsert.
            # Prefer the record belonging to this share to avoid cross-share
            # pipeline_id collisions.
            if not pipeline_id:
                try:
                    existing = await pipeline_repo.list_by_pipeline_name(pipeline_name)
                    if existing:
                        same_share_post = [r for r in existing if r.get("share_id") == share_id]
                        if same_share_post:
                            pipeline_id = same_share_post[0]["pipeline_id"]
                        else:
                            pipeline_id = existing[0]["pipeline_id"]
                except Exception:
                    pass

            if pipeline_id:
                current_after = await pipeline_repo.get_current(pipeline_id, include_deleted=False)
                current_record_id_after = current_after.get("record_id") if current_after else None

                # Update action based on what actually happened
                if current_record_id_before is None and current_record_id_after:
                    entry["action"] = "created"
                elif current_record_id_before == current_record_id_after:
                    entry["action"] = "unchanged"
                else:
                    entry["action"] = "updated"

            if pipeline_id:
                persisted_ids.append(pipeline_id)
            logger.info(f"Persisted pipeline '{pipeline_name}' to DB ({entry['action']})")

            # ── Cross-share sync: propagate mutable fields to other shares ──
            # Sync on "created", "updated", AND "unchanged" — the parent entry
            # may be unchanged in SCD2 terms but siblings from a previous run
            # may still have stale field values that need updating.
            dbrx_pid = entry.get("databricks_pipeline_id")
            if dbrx_pid and entry["action"] in ("created", "updated", "unchanged"):
                await _sync_cross_share_pipeline_entries(
                    pipeline_repo=pipeline_repo,
                    databricks_pipeline_id=dbrx_pid,
                    source_pipeline_id=pipeline_id,
                    entry=entry,
                    created_by=created_by,
                    workspace_url=workspace_url,
                )
        except Exception as db_err:
            logger.opt(exception=True).warning(
                f"Failed to persist pipeline '{pipeline_name}' ({action}) " f"to DB: {db_err}"
            )
    return persisted_ids


async def persist_jobs_to_db(
    db_entries: List[Dict[str, Any]],
    share_pack_id: UUID,
    share_name_to_id: Dict[str, UUID],
    share_repo: Any,
    job_repo: Any,
    created_by: str = "orchestrator",
    workspace_url: Optional[str] = None,
) -> List[UUID]:
    """Persist job db_entries to the database in batches of 5. Returns list of persisted job_ids.

    Processes entries in batches to avoid overloading the DB with bulk SCD2 writes.
    Mirrors persist_pipelines_to_db pattern:
    - Resolves job_id by name + share match
    - Resolves share_id from share_name_to_id or DB fallback
    - For upgrade_new: creates new record with upgrade tracking fields
    - For reuse: creates cross-share DB record
    - For created: creates new job record
    """
    import asyncio

    PERSIST_BATCH_SIZE = 5
    persisted_ids: List[UUID] = []
    total = len(db_entries)

    for batch_start in range(0, total, PERSIST_BATCH_SIZE):
        batch = db_entries[batch_start : batch_start + PERSIST_BATCH_SIZE]
        if total > PERSIST_BATCH_SIZE:
            batch_num = (batch_start // PERSIST_BATCH_SIZE) + 1
            total_batches = (total + PERSIST_BATCH_SIZE - 1) // PERSIST_BATCH_SIZE
            logger.debug(f"Persisting job DB batch {batch_num}/{total_batches} ({len(batch)} entries)")

        for entry in batch:
            action = entry["action"]
            job_name = entry["job_name"]
            job_id = entry.get("job_id")
            share_name = entry["share_name"]

            # Resolve job_id by name + share
            if not job_id:
                try:
                    existing = await job_repo.list_by_job_name(job_name)
                    if existing:
                        _target_share_id = share_name_to_id.get(share_name)
                        same_share = (
                            [r for r in existing if r.get("share_id") == _target_share_id] if _target_share_id else []
                        )
                        if same_share:
                            job_id = same_share[0]["job_id"]
                        elif action in ("created", "upgrade_new", "reuse"):
                            pass  # Fresh entry — reuse pre-sets job_id in _db_entry
                        else:
                            job_id = existing[0]["job_id"]
                except Exception:
                    pass

            # Resolve share_id
            share_id = share_name_to_id.get(share_name)
            if not share_id:
                try:
                    share_pack_shares = await share_repo.list_by_share_pack(share_pack_id)
                    match = next((s for s in share_pack_shares if s["share_name"] == share_name), None)
                    if match:
                        share_id = match["share_id"]
                    else:
                        all_share_records = await share_repo.list_by_share_name(share_name)
                        for record in all_share_records:
                            if record.get("share_pack_id") == share_pack_id:
                                share_id = record["share_id"]
                                break
                        if not share_id and all_share_records:
                            share_id = all_share_records[0]["share_id"]
                except Exception:
                    pass

            if not share_id:
                logger.warning(f"Job DB write skipped for '{job_name}': no share_id found for share_name={share_name}")
                continue

            job_persist_succeeded = False
            try:
                if action == "updated":
                    if not job_id:
                        logger.warning(
                            f"Job '{job_name}': action=updated but job_id not resolved — "
                            f"cannot update DB record. Skipping."
                        )
                    else:
                        change_reason = (
                            f"Updated in-place: serverless/schedule/notifications/tags changed "
                            f"(share_pack: {share_pack_id})"
                        )
                        result_id = await job_repo.upsert_from_config(
                            share_id=share_id,
                            share_pack_id=share_pack_id,
                            job_name=job_name,
                            databricks_job_id=entry.get("databricks_job_id", ""),
                            source_asset=entry.get("source_asset", ""),
                            target_asset=entry.get("target_asset", ""),
                            job_type=entry.get("job_type", "FULL_REFRESH"),
                            load_strategy=entry.get("load_strategy", "full_refresh"),
                            key_columns=entry.get("key_columns", ""),
                            watermark_column=entry.get("watermark_column", ""),
                            schedule_type=entry.get("schedule_type"),
                            cron_expression=entry.get("cron_expression", ""),
                            cron_timezone=entry.get("cron_timezone", "UTC"),
                            serverless=entry.get("serverless", True),
                            cluster_config=entry.get("cluster_config"),
                            tags=entry.get("tags"),
                            notification_list=entry.get("notification_list"),
                            source_schema=entry.get("source_schema"),
                            initial_run_status=entry.get("initial_run_status"),
                            initial_run_at=entry.get("initial_run_at"),
                            initial_run_error=entry.get("initial_run_error"),
                            created_by=created_by,
                            job_id=job_id,
                            # Always version on share-pack UPDATE so DB reflects the run even when
                            # JSON-normalized values match the prior row (operators expect a new version).
                            skip_if_unchanged=False,
                        )
                        persisted_ids.append(result_id)
                        logger.info(f"Persisted job '{job_name}' to DB (updated in-place)")
                        job_persist_succeeded = True

                elif action in ("created", "upgrade_new", "reuse"):
                    change_reason = {
                        "created": f"Created {entry.get('job_type', 'UNKNOWN')} job for "
                        f"{entry.get('source_asset', '?')} → {entry.get('target_asset', '?')} "
                        f"(share_pack: {share_pack_id})",
                        "upgrade_new": entry.get("upgrade_reason", "Upgraded from share pack"),
                        "reuse": f"Reused existing job '{job_name}' for share '{share_name}' "
                        f"(share_pack: {share_pack_id})",
                    }.get(action, "Provisioned from share pack")

                    if action == "upgrade_new" and entry.get("source_schema"):
                        change_reason += f" (auto-expanded from schema {entry['source_schema']})"

                    result_id = await job_repo.create_from_config(
                        job_id=job_id or uuid4(),
                        share_id=share_id,
                        share_pack_id=share_pack_id,
                        job_name=job_name,
                        databricks_job_id=entry.get("databricks_job_id", ""),
                        source_asset=entry.get("source_asset", ""),
                        target_asset=entry.get("target_asset", ""),
                        job_type=entry.get("job_type", "FULL_REFRESH"),
                        load_strategy=entry.get("load_strategy", "full_refresh"),
                        key_columns=entry.get("key_columns", ""),
                        watermark_column=entry.get("watermark_column", ""),
                        schedule_type=entry.get("schedule_type"),
                        cron_expression=entry.get("cron_expression", ""),
                        cron_timezone=entry.get("cron_timezone", "UTC"),
                        serverless=entry.get("serverless", True),
                        cluster_config=entry.get("cluster_config"),
                        tags=entry.get("tags"),
                        notification_list=entry.get("notification_list"),
                        source_schema=entry.get("source_schema"),
                        initial_run_status=entry.get("initial_run_status"),
                        initial_run_at=entry.get("initial_run_at"),
                        initial_run_error=entry.get("initial_run_error"),
                        previous_job_name=entry.get("previous_job_name"),
                        previous_databricks_job_id=entry.get("previous_databricks_job_id"),
                        previous_load_strategy=entry.get("previous_load_strategy"),
                        upgrade_reason=entry.get("upgrade_reason"),
                        created_by=created_by,
                        change_reason=change_reason,
                    )
                    persisted_ids.append(result_id)
                    _canonical_job = await job_repo.find_job_row_for_share_and_name(
                        share_id,
                        share_pack_id,
                        job_name,
                    )
                    if _canonical_job:
                        job_id = _canonical_job["job_id"]
                    logger.info(f"Persisted job '{job_name}' to DB ({action})")
                    job_persist_succeeded = True

                    # For upgrades: inactivate old job record and delete old Databricks job
                    if action == "upgrade_new":
                        old_dbrx_id = entry.get("_old_databricks_job_id")
                        old_job_name = entry.get("_old_job_name")
                        if old_dbrx_id and old_job_name:
                            old_records = await job_repo.list_by_job_name(old_job_name, include_deleted=False)
                            for old_rec in old_records:
                                if old_rec.get("share_id") == share_id:
                                    await job_repo.soft_delete(
                                        old_rec["job_id"],
                                        created_by,
                                        f"Inactivated: replaced by upgraded job '{job_name}'. "
                                        f"Old databricks_job_id: {old_dbrx_id}, deleted from Databricks. "
                                        f"Target asset preserved: {entry.get('target_asset', '?')}. "
                                        f"(share_pack: {share_pack_id})",
                                    )
                            if workspace_url:
                                from dbrx_api.workflow.orchestrator.job_flow import _delete_databricks_job

                                _delete_databricks_job(workspace_url, old_dbrx_id)

            except Exception as db_err:
                logger.opt(exception=True).warning(f"Failed to persist job '{job_name}' ({action}) to DB: {db_err}")

            # Cross-share sync only after a successful persist (avoids pushing stale entry on failure).
            _dbrx_id = entry.get("databricks_job_id", "")
            # Skip upgrade_new: databricks_job_id changes on upgrade; siblings point to old id.
            # Cross-share upgrade is blocked, so no siblings should exist for the new id.
            if job_persist_succeeded and _dbrx_id and action in ("created", "updated", "reuse"):
                _sync_source_job_id = job_id
                if action == "updated":
                    _canonical = await job_repo.find_job_row_for_share_and_name(
                        share_id,
                        share_pack_id,
                        job_name,
                    )
                    if _canonical:
                        _sync_source_job_id = _canonical["job_id"]
                try:
                    await _sync_cross_share_job_entries(
                        job_repo=job_repo,
                        databricks_job_id=_dbrx_id,
                        source_job_id=_sync_source_job_id,
                        entry=entry,
                        created_by=created_by,
                    )
                except Exception as sync_err:
                    logger.debug(f"Cross-share job sync skipped for '{job_name}': {sync_err}")

        # Yield between batches to avoid DB connection saturation
        if batch_start + PERSIST_BATCH_SIZE < total:
            await asyncio.sleep(0.1)

    return persisted_ids


async def _sync_cross_share_job_entries(
    job_repo,
    databricks_job_id: str,
    source_job_id: Optional[UUID],
    entry: Dict[str, Any],
    created_by: str = "orchestrator",
) -> None:
    """Sync mutable job fields to all other shares referencing the same Databricks job.

    Mirrors _sync_cross_share_pipeline_entries: one Databricks job → N domain rows.
    After any persist, push mutable state to all sibling rows with that databricks_job_id.

    Synced (mutable): schedule_type, cron_expression, cron_timezone, serverless,
    cluster_config, tags, notification_list, initial_run_status/at/error.

    Preserved (per-share): source_asset, target_asset, source_schema, load_strategy,
    key_columns, watermark_column, job_type, job_name, share_id, share_pack_id, job_id.
    """
    try:
        all_records = await job_repo.list_by_databricks_job_id(databricks_job_id, include_deleted=False)
    except Exception as err:
        logger.debug(f"Cross-share job sync skipped (DB lookup failed): {err}")
        return

    source_norm = _coerce_uuid_optional(source_job_id)
    if source_norm is None:
        logger.debug(
            "Cross-share job sync skipped: source_job_id missing or invalid "
            f"(databricks_job_id={databricks_job_id})"
        )
        return

    other_records = [r for r in all_records if _coerce_uuid_optional(r.get("job_id")) != source_norm]
    if not other_records:
        return

    logger.info(
        f"Cross-share job sync: databricks_job_id={databricks_job_id} has "
        f"{len(other_records)} sibling record(s) in other share(s). Syncing..."
    )

    for rec in other_records:
        try:
            await job_repo.upsert_from_config(
                share_id=rec["share_id"],
                share_pack_id=rec.get("share_pack_id"),
                job_name=rec["job_name"],
                databricks_job_id=databricks_job_id,
                # Per-share identity — preserved from sibling's own record
                source_asset=rec.get("source_asset", ""),
                target_asset=rec.get("target_asset", ""),
                source_schema=rec.get("source_schema"),
                # Databricks truth — all mutable fields from the entry just persisted
                job_type=entry.get("job_type") or rec.get("job_type", "FULL_REFRESH"),
                load_strategy=entry.get("load_strategy") or rec.get("load_strategy", "full_refresh"),
                key_columns=(
                    entry.get("key_columns") if entry.get("key_columns") is not None else rec.get("key_columns", "")
                ),
                watermark_column=(
                    entry.get("watermark_column")
                    if entry.get("watermark_column") is not None
                    else rec.get("watermark_column", "")
                ),
                schedule_type=entry.get("schedule_type"),
                cron_expression=entry.get("cron_expression", ""),
                cron_timezone=entry.get("cron_timezone", "UTC"),
                serverless=entry.get("serverless", True),
                cluster_config=entry.get("cluster_config"),
                tags=entry.get("tags"),
                notification_list=entry.get("notification_list"),
                initial_run_status=entry.get("initial_run_status") or rec.get("initial_run_status"),
                initial_run_at=entry.get("initial_run_at") or rec.get("initial_run_at"),
                initial_run_error=entry.get("initial_run_error") or rec.get("initial_run_error"),
                created_by=created_by,
                job_id=rec["job_id"],
                skip_if_unchanged=False,
            )
            logger.info(
                f"Cross-share job sync: updated sibling '{rec['job_name']}' "
                f"(job_id={rec['job_id']}, share_id={rec.get('share_id')})"
            )
        except Exception as sync_err:
            logger.warning(
                f"Cross-share job sync failed for sibling '{rec.get('job_name')}' "
                f"(job_id={rec.get('job_id')}): {sync_err}"
            )


async def _sync_cross_share_pipeline_entries(
    pipeline_repo: Any,
    databricks_pipeline_id: str,
    source_pipeline_id: Optional[UUID],
    entry: Dict[str, Any],
    created_by: str = "orchestrator",
    workspace_url: Optional[str] = None,
) -> None:
    """Sync pipeline fields to all other shares referencing the same Databricks pipeline.

    When a Databricks pipeline is shared across multiple shares, each share has
    its own DB row (different ``pipeline_id``).  After one share's entry is
    updated, this function finds all OTHER active records for the same
    ``databricks_pipeline_id`` and applies the same field values so the
    DB stays consistent with Databricks state.

    Synced fields (mutable): schedule_type, cron_expression, timezone,
    serverless, cluster_config, notification_emails, tags, continuous,
    target_table, key_columns, databricks_job_id.

    Immutable fields (preserved from sibling's own record): source_table,
    scd_type.
    """
    try:
        all_records = await pipeline_repo.list_by_databricks_pipeline_id(
            databricks_pipeline_id,
            include_deleted=False,
        )
    except Exception as err:
        logger.debug(f"Cross-share sync skipped (DB lookup failed): {err}")
        return

    source_norm = _coerce_uuid_optional(source_pipeline_id)
    if source_norm is None:
        logger.debug(
            "Cross-share pipeline sync skipped: source_pipeline_id missing or invalid "
            f"(databricks_pipeline_id={databricks_pipeline_id})"
        )
        return

    other_records = [r for r in all_records if _coerce_uuid_optional(r.get("pipeline_id")) != source_norm]
    if not other_records:
        return

    logger.info(
        f"Cross-share sync: pipeline '{entry.get('pipeline_name')}' "
        f"(databricks_pipeline_id={databricks_pipeline_id}) has "
        f"{len(other_records)} sibling record(s) in other share(s). Syncing..."
    )

    for rec in other_records:
        sibling_pipeline_id = rec["pipeline_id"]
        sibling_share_id = rec.get("share_id")
        sibling_share_pack_id = rec.get("share_pack_id")
        sibling_pipeline_name = rec.get("pipeline_name", "")

        # Mutable fields come from the source entry (the update that just happened).
        # Immutable fields (source_table, target_table, scd_type, key_columns)
        # are preserved from the sibling's existing record.
        _cc = entry.get("cluster_config")
        if isinstance(_cc, str):
            try:
                _cc = json.loads(_cc)
            except (json.JSONDecodeError, TypeError, ValueError):
                _cc = None
        if not _cc:
            _sibling_raw_cc = rec.get("cluster_config")
            if _sibling_raw_cc:
                if isinstance(_sibling_raw_cc, str):
                    try:
                        _cc = json.loads(_sibling_raw_cc)
                    except (json.JSONDecodeError, TypeError, ValueError):
                        _cc = None
                elif isinstance(_sibling_raw_cc, dict):
                    _cc = _sibling_raw_cc

        _tags = entry.get("tags")
        if isinstance(_tags, str):
            try:
                _tags = json.loads(_tags)
            except (json.JSONDecodeError, TypeError, ValueError):
                _tags = {}
        if not _tags:
            _sibling_raw = rec.get("tags")
            if _sibling_raw:
                if isinstance(_sibling_raw, str):
                    try:
                        _tags = json.loads(_sibling_raw)
                    except (json.JSONDecodeError, TypeError, ValueError):
                        _tags = None
                elif isinstance(_sibling_raw, dict):
                    _tags = _sibling_raw

        try:
            await pipeline_repo.upsert_from_config(
                share_id=sibling_share_id,
                share_pack_id=sibling_share_pack_id,
                pipeline_name=sibling_pipeline_name,
                databricks_pipeline_id=databricks_pipeline_id,
                source_table=rec.get("source_table", ""),
                target_table=entry.get("target_table") or rec.get("target_table", ""),
                scd_type=rec.get("scd_type", "2"),
                key_columns=entry.get("key_columns") or rec.get("key_columns", ""),
                schedule_type=entry.get("schedule_type", "CRON"),
                cron_expression=entry.get("cron_expression", ""),
                timezone=entry.get("timezone", "UTC"),
                serverless=entry.get("serverless", False),
                cluster_config=_cc,
                tags=_tags,
                notification_emails=entry.get("notification_emails", []),
                created_by=created_by,
                pipeline_id=sibling_pipeline_id,
                databricks_job_id=entry.get("databricks_job_id"),
                change_reason=entry.get("change_reason_override"),
            )
            logger.info(
                f"Cross-share sync: updated sibling pipeline '{sibling_pipeline_name}' "
                f"(pipeline_id={sibling_pipeline_id}, share_id={sibling_share_id})"
            )
        except Exception as sync_err:
            logger.warning(
                f"Cross-share sync failed for sibling pipeline '{sibling_pipeline_name}' "
                f"(pipeline_id={sibling_pipeline_id}): {sync_err}"
            )

    # Verify DB state matches Databricks (source of truth)
    if workspace_url and databricks_pipeline_id:
        await _verify_pipeline_against_databricks(
            pipeline_repo=pipeline_repo,
            databricks_pipeline_id=databricks_pipeline_id,
            entry=entry,
            workspace_url=workspace_url,
            created_by=created_by,
        )


async def _verify_pipeline_against_databricks(
    pipeline_repo: Any,
    databricks_pipeline_id: str,
    entry: Dict[str, Any],
    workspace_url: str,
    created_by: str = "orchestrator",
) -> None:
    """Best-effort: re-read pipeline from Databricks and correct DB if drifted.

    Compares pipeline-level fields (serverless, target table config) against
    what was just written to DB. On mismatch, updates ALL DB records for this
    ``databricks_pipeline_id`` to match Databricks (source of truth).

    Wrapped in try/except — never causes persist to fail.
    """
    try:
        from databricks.sdk import WorkspaceClient
        from dbrx_api.dbrx_auth.token_gen import get_auth_token

        token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=token)
        full = w_client.pipelines.get(pipeline_id=databricks_pipeline_id)

        if not full or not full.spec:
            return

        # Compare serverless
        dbrx_serverless = bool(full.spec.serverless) if full.spec.serverless is not None else False
        db_serverless = bool(entry.get("serverless", False))

        # Compare target table from pipeline config.
        # Databricks stores the 1-tier table name in pipelines.target_table
        # (e.g. "my_table"), while the DB stores the fully qualified 3-tier
        # name (e.g. "catalog.schema.my_table").  Only flag a mismatch when
        # the 1-tier portion differs — never overwrite a 3-tier DB value
        # with a 1-tier Databricks value.
        config = dict(full.spec.configuration) if full.spec.configuration else {}
        dbrx_target_1tier = config.get("pipelines.target_table", "")
        db_target = entry.get("target_table", "")
        db_target_1tier = db_target.rsplit(".", 1)[-1] if db_target else ""

        mismatches: list[str] = []
        updates: Dict[str, Any] = {}

        if dbrx_serverless != db_serverless:
            mismatches.append(f"serverless: DB={db_serverless}, Databricks={dbrx_serverless}")
            updates["serverless"] = dbrx_serverless

        dbrx_catalog = full.spec.catalog or ""
        dbrx_schema = full.spec.target or ""

        if dbrx_target_1tier and db_target_1tier and dbrx_target_1tier != db_target_1tier:
            if dbrx_catalog and dbrx_schema:
                corrected_3tier = f"{dbrx_catalog}.{dbrx_schema}.{dbrx_target_1tier}"
            else:
                corrected_3tier = dbrx_target_1tier
            mismatches.append(f"target_table: DB={db_target}, Databricks={corrected_3tier}")
            updates["target_table"] = corrected_3tier
        elif db_target and "." not in db_target and dbrx_catalog and dbrx_schema:
            corrected_3tier = f"{dbrx_catalog}.{dbrx_schema}.{db_target}"
            mismatches.append(
                f"target_table: DB has 1-tier '{db_target}', " f"upgrading to 3-tier '{corrected_3tier}'"
            )
            updates["target_table"] = corrected_3tier

        if not mismatches:
            logger.debug(
                f"Databricks verify: pipeline '{entry.get('pipeline_name')}' "
                f"(id={databricks_pipeline_id}) — DB matches Databricks"
            )
            return

        logger.warning(
            f"Databricks verify: pipeline '{entry.get('pipeline_name')}' "
            f"(id={databricks_pipeline_id}) — DB drift detected: {', '.join(mismatches)}. "
            "Correcting DB to match Databricks."
        )

        # Update ALL records for this pipeline to match Databricks
        all_records = await pipeline_repo.list_by_databricks_pipeline_id(databricks_pipeline_id, include_deleted=False)
        for rec in all_records:
            try:
                update_kwargs = {
                    "share_id": rec.get("share_id"),
                    "share_pack_id": rec.get("share_pack_id"),
                    "pipeline_name": rec.get("pipeline_name", ""),
                    "databricks_pipeline_id": databricks_pipeline_id,
                    "source_table": rec.get("source_table", ""),
                    "target_table": updates.get("target_table", rec.get("target_table", "")),
                    "scd_type": rec.get("scd_type", "2"),
                    "key_columns": rec.get("key_columns", ""),
                    "schedule_type": rec.get("schedule_type", "CRON"),
                    "cron_expression": rec.get("cron_expression", ""),
                    "timezone": rec.get("timezone", "UTC"),
                    "serverless": updates.get("serverless", rec.get("serverless", False)),
                    "created_by": created_by,
                    "pipeline_id": rec.get("pipeline_id"),
                }
                await pipeline_repo.upsert_from_config(**update_kwargs)
            except Exception as upd_err:
                logger.warning(
                    f"Databricks verify: failed to correct pipeline record "
                    f"(pipeline_id={rec.get('pipeline_id')}): {upd_err}"
                )
    except Exception as verify_err:
        logger.debug(f"Databricks verify skipped for pipeline '{entry.get('pipeline_name')}': {verify_err}")


async def propagate_share_ids_to_pipelines(
    share_name_to_id: Dict[str, UUID],
    pipeline_repo: Any,
    created_by: str = "orchestrator",
) -> None:
    """
    Ensure all active pipeline records use the current share_id for their share.

    When a share is recreated and gets a new share_id, pipeline records created
    under the previous provisioning still reference the old share_id. These stale
    references prevent share_id-based lookups (e.g. during DELETE provisioning) from
    finding all pipelines that belong to the share.

    This function is called after persist_shares_to_db and persist_pipelines_to_db.
    At that point share_name_to_id contains the definitive current share_id for every
    share that was just provisioned. For each share we:

    1. Query all active pipelines via list_by_share_name, which internally searches
       across ALL historical share_ids for the share name, so stale records are found.
    2. For any pipeline whose share_id differs from the current share_id, rewrite the
       record via upsert_from_config, producing a new SCD2 version with the correct
       share_id and otherwise identical fields.

    Pipelines that were explicitly written by persist_pipelines_to_db in this same run
    will already have the correct share_id and are silently skipped (no duplicate write).
    """
    for share_name, current_share_id in share_name_to_id.items():
        try:
            all_pipelines = await pipeline_repo.list_by_share_name(share_name)
            stale = [p for p in all_pipelines if p.get("share_id") != current_share_id]
            if not stale:
                continue

            logger.info(
                "Propagating share_id {} to {} stale pipeline record(s) for share '{}'",
                current_share_id,
                len(stale),
                share_name,
            )
            for pipeline_rec in stale:
                pipeline_name = pipeline_rec["pipeline_name"]
                try:
                    raw_tags = pipeline_rec.get("tags") or "{}"
                    tags = json.loads(raw_tags) if isinstance(raw_tags, str) else (raw_tags or {})
                    raw_notifs = pipeline_rec.get("notification_list") or "{}"
                    notifs = json.loads(raw_notifs) if isinstance(raw_notifs, str) else (raw_notifs or {})
                    if isinstance(notifs, list):
                        notifs = {
                            "on_start": list(notifs),
                            "on_success": list(notifs),
                            "on_failure": list(notifs),
                        }
                    raw_cluster = pipeline_rec.get("cluster_config") or "{}"
                    cluster_cfg = json.loads(raw_cluster) if isinstance(raw_cluster, str) else (raw_cluster or {})
                    await pipeline_repo.upsert_from_config(
                        share_id=current_share_id,
                        share_pack_id=pipeline_rec.get("share_pack_id"),
                        pipeline_name=pipeline_name,
                        databricks_pipeline_id=pipeline_rec.get("databricks_pipeline_id", ""),
                        source_table=pipeline_rec.get("source_table", ""),
                        target_table=pipeline_rec.get("target_table", ""),
                        scd_type=str(pipeline_rec.get("scd_type") or "2"),
                        key_columns=pipeline_rec.get("key_columns", ""),
                        schedule_type=pipeline_rec.get("schedule_type", "CRON"),
                        cron_expression=pipeline_rec.get("cron_expression", ""),
                        timezone=pipeline_rec.get("cron_timezone", "UTC"),
                        serverless=bool(pipeline_rec.get("serverless", False)),
                        cluster_config=cluster_cfg if cluster_cfg else None,
                        tags=tags,
                        notification_emails=notifs,
                        created_by=created_by,
                        pipeline_id=pipeline_rec["pipeline_id"],
                    )
                    logger.info(
                        "Updated share_id for pipeline '{}': {} → {}",
                        pipeline_name,
                        pipeline_rec.get("share_id"),
                        current_share_id,
                    )
                except Exception as pipe_err:  # pylint: disable=broad-except
                    logger.warning(
                        "Failed to propagate share_id to pipeline '{}': {}",
                        pipeline_name,
                        pipe_err,
                    )
        except Exception as share_err:  # pylint: disable=broad-except
            logger.warning(
                "Failed to propagate share_id for share '{}': {}",
                share_name,
                share_err,
            )
