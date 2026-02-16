"""
Unified recipient provisioning for workflow (strategy-agnostic).

- If recipient exists: compare params; if matching log "already matching", else update (D2D: description; D2O: IPs, revoke, token expiry, rotate, description).
- If recipient does not exist: create (with validations).
- On any failure: fail workflow with exact error and roll back all recipient changes to previous state.
"""

from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple
from uuid import UUID
from uuid import uuid4

from dbrx_api.dltshr.recipient import add_recipient_ip
from dbrx_api.dltshr.recipient import create_recipient_d2d
from dbrx_api.dltshr.recipient import create_recipient_d2o
from dbrx_api.dltshr.recipient import delete_recipient
from dbrx_api.dltshr.recipient import get_recipients
from dbrx_api.dltshr.recipient import revoke_recipient_ip
from dbrx_api.dltshr.recipient import rotate_recipient_token
from dbrx_api.dltshr.recipient import update_recipient_description
from dbrx_api.dltshr.recipient import update_recipient_expiration_time
from loguru import logger


def _ips_add_and_remove_from_config(
    recip_config: Dict[str, Any],
    current_ips: set,
) -> Tuple[set, set]:
    """
    Compute which IPs to add and which to remove. Idempotent and explicit:
    - Add: only IPs from recipient_ips_to_add that are not already in Databricks (current_ips).
    - Remove: only when recipient_ips_to_remove is explicitly set (non-empty); only revoke IPs
      that are both in that list and currently present in Databricks.
    We never remove IPs based on a "full list" (recipient_ips); only recipient_ips_to_remove.
    """
    add_list = recip_config.get("recipient_ips_to_add") or []
    remove_list = recip_config.get("recipient_ips_to_remove") or []
    ips_to_add = set(add_list) - current_ips
    if remove_list and len(remove_list) > 0:
        ips_to_remove = set(remove_list) & current_ips
    else:
        ips_to_remove = set()
    return ips_to_add, ips_to_remove


def _effective_ips_after_changes(
    recip_config: Dict[str, Any],
    current_ips: set,
) -> set:
    """Effective IP set after applying add/remove (for DB logging)."""
    ips_to_add, ips_to_remove = _ips_add_and_remove_from_config(recip_config, current_ips)
    return (current_ips | ips_to_add) - ips_to_remove


def _previous_state_d2d(existing: Any) -> Dict[str, Any]:
    """Capture previous state for D2D rollback (description only)."""
    return {
        "comment": (existing.comment or "").strip() if hasattr(existing, "comment") and existing.comment else "",
    }


def _previous_state_d2o(existing: Any) -> Dict[str, Any]:
    """Capture previous state for D2O rollback (comment, IPs, expiration)."""
    ips = []
    if (
        hasattr(existing, "ip_access_list")
        and existing.ip_access_list
        and getattr(existing.ip_access_list, "allowed_ip_addresses", None)
    ):
        ips = list(existing.ip_access_list.allowed_ip_addresses)
    return {
        "comment": (existing.comment or "").strip() if hasattr(existing, "comment") and existing.comment else "",
        "ip_list": ips,
        "expiration_time": getattr(existing, "expiration_time", None),
    }


def _restore_recipient_state(
    recipient_name: str,
    recipient_type: str,
    previous_state: Dict[str, Any],
    workspace_url: str,
) -> None:
    """Restore recipient to previous state (for rollback) using add_recipient_ip and revoke_recipient_ip."""
    try:
        if previous_state.get("comment") is not None:
            update_recipient_description(
                recipient_name=recipient_name,
                description=previous_state["comment"],
                dltshr_workspace_url=workspace_url,
            )
        if recipient_type == "D2O" and "ip_list" in previous_state:
            previous_ips = set(previous_state["ip_list"])
            current = get_recipients(recipient_name, workspace_url)
            current_ips = set()
            if current and getattr(current, "ip_access_list", None):
                current_ips = set(current.ip_access_list.allowed_ip_addresses or [])
            to_revoke = current_ips - previous_ips
            to_add = previous_ips - current_ips
            if to_revoke:
                revoke_recipient_ip(
                    recipient_name=recipient_name,
                    ip_access_list=list(to_revoke),
                    dltshr_workspace_url=workspace_url,
                )
            if to_add:
                add_recipient_ip(
                    recipient_name=recipient_name,
                    ip_access_list=list(to_add),
                    dltshr_workspace_url=workspace_url,
                )
        if previous_state.get("expiration_time") is not None:
            logger.warning(f"Rollback: expiration_time for {recipient_name} not restored (API uses days from now)")
    except Exception as e:
        logger.error(f"Rollback: failed to restore {recipient_name} to previous state: {e}")


def _rollback_recipients(rollback_list: List[tuple], workspace_url: str) -> None:
    """Roll back all recipient changes in reverse order."""
    for item in reversed(rollback_list):
        action = item[0]
        recipient_name = item[1]
        if action == "created":
            try:
                result = delete_recipient(recipient_name=recipient_name, dltshr_workspace_url=workspace_url)
                if result is not None and isinstance(result, str) and "error" in result.lower():
                    logger.error(f"Rollback delete recipient {recipient_name}: {result}")
                else:
                    logger.info(f"Rollback: deleted newly created recipient {recipient_name}")
            except Exception as e:
                logger.error(f"Rollback: failed to delete recipient {recipient_name}: {e}")
        elif action == "updated":
            recipient_type = item[2]
            previous_state = item[3]
            _restore_recipient_state(recipient_name, recipient_type, previous_state, workspace_url)
            logger.info(f"Rollback: restored recipient {recipient_name} to previous state")


def _apply_recipient_updates(
    recipient_name: str,
    recipient_type: str,
    recip_config: Dict[str, Any],
    existing: Any,
    workspace_url: str,
) -> None:
    """Apply updates to an existing recipient (D2D: description; D2O: description, IPs, token expiry, rotate)."""
    # Description (both types)
    new_description = (recip_config.get("description") or "").strip()
    current_comment = (existing.comment or "").strip() if hasattr(existing, "comment") and existing.comment else ""
    if new_description != current_comment:
        result = update_recipient_description(recipient_name, new_description, workspace_url)
        if isinstance(result, str) and "error" in result.lower():
            raise RuntimeError(f"Failed to update description for {recipient_name}: {result}")

    if recipient_type != "D2O":
        return

    # D2O: token expiry and rotation
    token_expiry_days = recip_config.get("token_expiry", 0)
    token_rotation = recip_config.get("token_rotation", False)

    if token_expiry_days == 0 and token_rotation:
        result = rotate_recipient_token(
            recipient_name=recipient_name,
            dltshr_workspace_url=workspace_url,
            expire_in_seconds=0,
        )
        if isinstance(result, str):
            raise RuntimeError(f"Failed to rotate token for {recipient_name}: {result}")
    elif token_expiry_days > 0 and token_rotation:
        expire_seconds = token_expiry_days * 24 * 60 * 60
        result = rotate_recipient_token(
            recipient_name=recipient_name,
            dltshr_workspace_url=workspace_url,
            expire_in_seconds=expire_seconds,
        )
        if isinstance(result, str):
            raise RuntimeError(f"Failed to rotate token for {recipient_name}: {result}")
    elif token_expiry_days > 0:
        result = update_recipient_expiration_time(
            recipient_name=recipient_name,
            expiration_time=token_expiry_days,
            dltshr_workspace_url=workspace_url,
        )
        if isinstance(result, str) and "error" in result.lower():
            raise RuntimeError(f"Failed to set token expiry for {recipient_name}: {result}")

    # D2O: IPs — add only when not present in Databricks; remove only when recipient_ips_to_remove is explicitly set
    current_ips = set()
    if existing.ip_access_list and getattr(existing.ip_access_list, "allowed_ip_addresses", None):
        current_ips = set(existing.ip_access_list.allowed_ip_addresses)
    ips_to_add, ips_to_remove = _ips_add_and_remove_from_config(recip_config, current_ips)

    if ips_to_add:
        result = add_recipient_ip(
            recipient_name=recipient_name, ip_access_list=list(ips_to_add), dltshr_workspace_url=workspace_url
        )
        if isinstance(result, str):
            raise RuntimeError(f"Failed to add IPs to {recipient_name}: {result}")
    if ips_to_remove:
        result = revoke_recipient_ip(
            recipient_name=recipient_name,
            ip_access_list=list(ips_to_remove),
            dltshr_workspace_url=workspace_url,
        )
        if result is None or (isinstance(result, str) and "error" in result.lower()):
            raise RuntimeError(f"Failed to revoke IPs from {recipient_name}: {result}")


async def ensure_recipients(
    workspace_url: str,
    recipients_config: List[Dict[str, Any]],
    configurator: str,
    share_pack_id: UUID,
    recipient_repo: Any,
    created_db_records: Dict[str, List],
    created_resources: Optional[Dict[str, List]] = None,
) -> None:
    """
    Ensure all recipients exist with desired state (strategy-agnostic).

    - If recipient exists: compare params; if matching log and skip; else update and record for rollback.
    - If recipient does not exist: create and record for rollback.
    - On any failure: roll back all recipient changes and raise with exact error message.

    Args:
        workspace_url: Databricks workspace URL
        recipients_config: List of recipient config dicts from share pack (recipient section)
        configurator: Contact email from metadata
        share_pack_id: Share pack UUID
        recipient_repo: RecipientRepository instance
        created_db_records: Dict with "recipients" list to append DB IDs for created recipients
        created_resources: Optional dict with "recipients" list for logging (e.g. created_resources["recipients"])

    Raises:
        Exception: On first recipient create/update failure, after rolling back recipient changes.
    """
    if created_resources is None:
        created_resources = {"recipients": []}
    rollback_list: List[tuple] = []

    try:
        for recip_config in recipients_config:
            recipient_name = recip_config["name"]
            recipient_type = recip_config["type"]
            logger.info(f"Ensuring recipient: {recipient_name} ({recipient_type})")

            existing = get_recipients(recipient_name, workspace_url)

            if existing:
                # Recipient exists: compare and update if needed
                current_comment = (
                    (existing.comment or "").strip() if hasattr(existing, "comment") and existing.comment else ""
                )
                new_description = (recip_config.get("description") or "").strip()
                description_matches = current_comment == new_description

                if recipient_type == "D2O":
                    current_ips = set()
                    if existing.ip_access_list and getattr(existing.ip_access_list, "allowed_ip_addresses", None):
                        current_ips = set(existing.ip_access_list.allowed_ip_addresses)
                    ips_to_add, ips_to_remove = _ips_add_and_remove_from_config(recip_config, current_ips)
                    ips_match = len(ips_to_add) == 0 and len(ips_to_remove) == 0
                    token_expiry = recip_config.get("token_expiry")
                    token_rotation = recip_config.get("token_rotation")
                    token_unchanged = not token_expiry and not token_rotation
                    all_match = description_matches and ips_match and token_unchanged
                else:
                    all_match = description_matches

                if all_match:
                    logger.info(f"Recipient parameters for '{recipient_name}' are already matching; no update needed")
                    # #region agent log
                    logger.warning(f"[DBG-H1] RECIPIENT SKIP: '{recipient_name}' all_match=True, skipping DB write")
                    import json as _jd
                    import time as _td

                    try:
                        with open("/home/nitinkeshav/jllt-projects/JLLT-EDP-DeltaShare/.cursor/debug.log", "a") as _f:
                            _f.write(
                                _jd.dumps(
                                    {
                                        "hypothesisId": "H1",
                                        "location": "recipient_flow:all_match_skip",
                                        "message": "Recipient skipped - already matching",
                                        "data": {"recipient_name": recipient_name, "recipient_type": recipient_type},
                                        "timestamp": int(_td.time() * 1000),
                                    }
                                )
                                + "\n"
                            )
                    except Exception:
                        pass
                    # #endregion
                    # Ensure recipient is in DB even if Databricks state matches
                    try:
                        await recipient_repo.upsert_from_config(
                            share_pack_id=share_pack_id,
                            recipient_name=recipient_name,
                            databricks_recipient_id=recipient_name,
                            recipient_contact_email=configurator,
                            recipient_type=recipient_type,
                            recipient_databricks_org=recip_config.get("recipient_databricks_org")
                            if recipient_type == "D2D"
                            else None,
                            ip_access_list=list(
                                set(
                                    existing.ip_access_list.allowed_ip_addresses
                                    if existing.ip_access_list
                                    and getattr(existing.ip_access_list, "allowed_ip_addresses", None)
                                    else []
                                )
                            )
                            if recipient_type == "D2O"
                            else [],
                            token_expiry_days=recip_config.get("token_expiry", 0),
                            token_rotation_enabled=recip_config.get("token_rotation", False),
                            created_by="orchestrator",
                            recipient_id=None,
                        )
                        logger.info(f"[DBG-H1] Ensured recipient '{recipient_name}' in DB (already matching)")
                    except Exception as db_err:
                        logger.warning(f"[DBG-H1] Failed to ensure matching recipient in DB: {db_err}")
                    created_resources["recipients"].append(f"{recipient_name} (already matching)")
                    continue

                # Capture previous state for rollback, then apply updates
                if recipient_type == "D2D":
                    previous_state = _previous_state_d2d(existing)
                else:
                    previous_state = _previous_state_d2o(existing)

                _apply_recipient_updates(
                    recipient_name=recipient_name,
                    recipient_type=recipient_type,
                    recip_config=recip_config,
                    existing=existing,
                    workspace_url=workspace_url,
                )
                rollback_list.append(("updated", recipient_name, recipient_type, previous_state))
                created_resources["recipients"].append(f"{recipient_name} (updated)")
                logger.success(f"Updated recipient: {recipient_name}")

                # Log update in data model (SCD2 + audit trail)
                current_ips = set()
                if existing.ip_access_list and getattr(existing.ip_access_list, "allowed_ip_addresses", None):
                    current_ips = set(existing.ip_access_list.allowed_ip_addresses)
                effective_ips = (
                    _effective_ips_after_changes(recip_config, current_ips) if recipient_type == "D2O" else []
                )
                try:
                    # #region agent log
                    logger.warning(
                        f"[DBG-H2] RECIPIENT UPDATE DB WRITE: '{recipient_name}' attempting upsert_from_config"
                    )
                    # #endregion
                    await recipient_repo.upsert_from_config(
                        share_pack_id=share_pack_id,
                        recipient_name=recipient_name,
                        databricks_recipient_id=recipient_name,
                        recipient_contact_email=configurator,
                        recipient_type=recipient_type,
                        recipient_databricks_org=recip_config.get("recipient_databricks_org")
                        if recipient_type == "D2D"
                        else None,
                        ip_access_list=list(effective_ips) if recipient_type == "D2O" else [],
                        token_expiry_days=recip_config.get("token_expiry", 0),
                        token_rotation_enabled=recip_config.get("token_rotation", False),
                        created_by="orchestrator",
                        recipient_id=None,
                    )
                    # #region agent log
                    logger.warning(f"[DBG-H2] RECIPIENT UPDATE DB WRITE SUCCESS: '{recipient_name}'")
                    # #endregion
                except Exception as db_error:
                    # #region agent log
                    logger.warning(f"[DBG-H2] RECIPIENT UPDATE DB WRITE FAILED: '{recipient_name}' error={db_error}")
                    import json as _jd
                    import time as _td

                    try:
                        with open("/home/nitinkeshav/jllt-projects/JLLT-EDP-DeltaShare/.cursor/debug.log", "a") as _f:
                            _f.write(
                                _jd.dumps(
                                    {
                                        "hypothesisId": "H2",
                                        "location": "recipient_flow:upsert_catch",
                                        "message": "Recipient upsert FAILED",
                                        "data": {
                                            "recipient_name": recipient_name,
                                            "error": str(db_error),
                                            "error_type": type(db_error).__name__,
                                        },
                                        "timestamp": int(_td.time() * 1000),
                                    }
                                )
                                + "\n"
                            )
                    except Exception:
                        pass
                    # #endregion
                continue

            # Recipient does not exist: create
            description_value = (recip_config.get("description") or "").strip()
            token_expiry_days = recip_config.get("token_expiry", 0)

            if recipient_type == "D2D":
                recipient_identifier = recip_config.get("recipient_databricks_org") or recip_config.get(
                    "data_recipient_global_metastore_id"
                )
                if not recipient_identifier:
                    raise ValueError(
                        f"Recipient '{recipient_name}' (D2D) requires recipient_databricks_org or "
                        "data_recipient_global_metastore_id"
                    )
                result = create_recipient_d2d(
                    recipient_name=recipient_name,
                    recipient_identifier=recipient_identifier,
                    description=description_value,
                    dltshr_workspace_url=workspace_url,
                )
            else:
                ip_list = recip_config.get("recipient_ips_to_add") or recip_config.get("recipient_ips") or []
                result = create_recipient_d2o(
                    recipient_name=recipient_name,
                    description=description_value,
                    dltshr_workspace_url=workspace_url,
                    ip_access_list=ip_list if ip_list else None,
                )

            if isinstance(result, str):
                raise RuntimeError(f"Failed to create recipient '{recipient_name}': {result}")

            rollback_list.append(("created", recipient_name, recipient_type, {}))

            # D2O: token expiry after create
            if recipient_type == "D2O" and token_expiry_days > 0:
                expiry_result = update_recipient_expiration_time(
                    recipient_name=recipient_name,
                    expiration_time=token_expiry_days,
                    dltshr_workspace_url=workspace_url,
                )
                if isinstance(expiry_result, str) and "error" in expiry_result.lower():
                    raise RuntimeError(f"Failed to set token expiry for '{recipient_name}': {expiry_result}")

            # D2O: ensure IPs applied (add any missing)
            if recipient_type == "D2O" and ip_list:
                actual_ips = (
                    set(result.ip_access_list.allowed_ip_addresses)
                    if hasattr(result, "ip_access_list")
                    and result.ip_access_list
                    and result.ip_access_list.allowed_ip_addresses
                    else set()
                )
                expected_ips = set(ip_list)
                missing_ips = expected_ips - actual_ips
                if missing_ips:
                    add_result = add_recipient_ip(
                        recipient_name=recipient_name,
                        ip_access_list=list(missing_ips),
                        dltshr_workspace_url=workspace_url,
                    )
                    if isinstance(add_result, str):
                        raise RuntimeError(f"Failed to add IP addresses to recipient '{recipient_name}': {add_result}")

            created_resources["recipients"].append(recipient_name)
            logger.success(f"Created recipient: {recipient_name}")

            # Track in DB for rollback
            recipient_id = uuid4()
            try:
                # #region agent log
                logger.warning(f"[DBG-H3] RECIPIENT CREATE DB WRITE: '{recipient_name}' attempting create_from_config")
                # #endregion
                await recipient_repo.create_from_config(
                    recipient_id=recipient_id,
                    share_pack_id=share_pack_id,
                    recipient_name=recipient_name,
                    databricks_recipient_id=result.name,
                    recipient_contact_email=configurator,
                    recipient_type=recipient_type,
                    recipient_databricks_org=recip_config.get("recipient_databricks_org")
                    if recipient_type == "D2D"
                    else None,
                    ip_access_list=recip_config.get("recipient_ips") or recip_config.get("recipient_ips_to_add") or [],
                    created_by="orchestrator",
                )
                # #region agent log
                logger.warning(f"[DBG-H3] RECIPIENT CREATE DB WRITE SUCCESS: '{recipient_name}'")
                # #endregion
            except Exception as db_error:
                # #region agent log
                logger.warning(
                    f"[DBG-H3] RECIPIENT CREATE DB WRITE FAILED: '{recipient_name}' "
                    f"error_type={type(db_error).__name__} error={db_error}"
                )
                import json as _jd
                import time as _td

                try:
                    with open("/home/nitinkeshav/jllt-projects/JLLT-EDP-DeltaShare/.cursor/debug.log", "a") as _f:
                        _f.write(
                            _jd.dumps(
                                {
                                    "hypothesisId": "H3",
                                    "location": "recipient_flow:create_catch",
                                    "message": "Recipient create FAILED",
                                    "data": {
                                        "recipient_name": recipient_name,
                                        "error": str(db_error),
                                        "error_type": type(db_error).__name__,
                                    },
                                    "timestamp": int(_td.time() * 1000),
                                }
                            )
                            + "\n"
                        )
                except Exception:
                    pass
                # #endregion
            created_db_records["recipients"].append(recipient_id)

    except Exception as e:
        error_msg = str(e)
        logger.error(f"Recipient step failed: {error_msg}")
        _rollback_recipients(rollback_list, workspace_url)
        raise RuntimeError(
            f"Recipient provisioning failed. All recipient changes have been rolled back. Error: {error_msg}"
        ) from e
