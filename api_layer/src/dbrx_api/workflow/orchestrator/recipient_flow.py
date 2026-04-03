"""
Unified recipient provisioning for workflow (strategy-agnostic).

- If recipient exists: compare params; if matching log "already matching", else update (D2D: description; D2O: IPs, revoke, token expiry, rotate, description).
- If recipient does not exist: create (with validations).
- On any failure: fail workflow with exact error and roll back all recipient changes to previous state.
"""

from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple
from uuid import uuid4

from dbrx_api.dltshr.recipient import add_recipient_ip
from dbrx_api.dltshr.recipient import create_recipient_d2d
from dbrx_api.dltshr.recipient import create_recipient_d2o
from dbrx_api.dltshr.recipient import delete_recipient
from dbrx_api.dltshr.recipient import get_recipients
from dbrx_api.dltshr.recipient import list_recipients
from dbrx_api.dltshr.recipient import revoke_recipient_ip
from dbrx_api.dltshr.recipient import rotate_recipient_token
from dbrx_api.dltshr.recipient import update_recipient_description
from dbrx_api.dltshr.recipient import update_recipient_expiration_time
from dbrx_api.dltshr.recipient import update_recipient_expiration_time_seconds
from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)

# Databricks tokens created without an explicit expiry never expire.
# Use a far-future sentinel so the DB reflects this accurately.
TOKEN_NEVER_EXPIRES = datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone.utc)


def _extract_token_info(
    recipient_info: Any,
    recipient_name: str,
    token_expiry_in_days: int,
    request_source: str = "share_pack",
    change_reason: str = "Token generated",
    old_token_expire_in_seconds: int = 0,
) -> Optional[Dict[str, Any]]:
    """Extract activation token details from a Databricks RecipientInfo response.

    Parses the RecipientTokenInfo list from the SDK response and builds a dict
    suitable for persisting to the recipient_activation_tokens table.

    Args:
        recipient_info: RecipientInfo object from Databricks SDK
        recipient_name: Recipient name
        token_expiry_in_days: Token expiry from YAML config
        request_source: share_pack, api, or sync
        change_reason: Why this token was created/rotated
        old_token_expire_in_seconds: Seconds the old token stays active (for ROTATED record)

    Returns:
        Dict with token fields, or None if no token info available
    """
    if isinstance(recipient_info, str):
        return None

    tokens = getattr(recipient_info, "tokens", None)
    if not tokens:
        activation_url = getattr(recipient_info, "activation_url", None)
        if not activation_url:
            return None
        return {
            "recipient_name": recipient_name,
            "activation_url": activation_url,
            "token_generated_at": datetime.now(timezone.utc),
            "token_expiry_in_days": token_expiry_in_days,
            "token_expiry_in_databricks": None,
            "token_status": "ACTIVE",
            "databricks_token_id": None,
            "activated": bool(getattr(recipient_info, "activated", False)),
            "request_source": request_source,
            "change_reason": change_reason,
            "old_token_expire_in_seconds": old_token_expire_in_seconds,
        }

    # Use the most recent token (last in the list is the newest after rotation)
    token = tokens[-1]
    expiry_epoch_ms = getattr(token, "expiration_time", None)
    expiry_dt = datetime.fromtimestamp(expiry_epoch_ms / 1000, tz=timezone.utc) if expiry_epoch_ms else None
    created_epoch_ms = getattr(token, "created_at", None)
    generated_dt = (
        datetime.fromtimestamp(created_epoch_ms / 1000, tz=timezone.utc)
        if created_epoch_ms
        else datetime.now(timezone.utc)
    )

    return {
        "recipient_name": recipient_name,
        "activation_url": getattr(token, "activation_url", None) or getattr(recipient_info, "activation_url", None),
        "token_generated_at": generated_dt,
        "token_expiry_in_days": token_expiry_in_days,
        "token_expiry_in_databricks": expiry_dt,
        "token_status": "ACTIVE",
        "databricks_token_id": getattr(token, "id", None),
        "activated": bool(getattr(recipient_info, "activated", False)),
        "request_source": request_source,
        "change_reason": change_reason,
        "old_token_expire_in_seconds": old_token_expire_in_seconds,
    }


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


def _find_conflicting_recipient_name(
    recip_config: Dict[str, Any],
    recipient_type: str,
    workspace_url: str,
) -> Optional[str]:
    """Find the existing recipient that owns the same sharing identifier.

    For D2D recipients, searches by data_recipient_global_metastore_id.
    Returns the conflicting recipient's name, or None if it cannot be found.
    """
    try:
        if recipient_type == "D2D":
            target_org = (
                (
                    recip_config.get("recipient_databricks_org")
                    or recip_config.get("data_recipient_global_metastore_id")
                    or ""
                )
                .strip()
                .lower()
            )
            if not target_org:
                return None
            all_recipients = list_recipients(dltshr_workspace_url=workspace_url)
            for r in all_recipients:
                r_org = getattr(r, "data_recipient_global_metastore_id", None) or ""
                if r_org.strip().lower() == target_org:
                    return r.name
        # D2O: sharing identifier conflicts are by name, already handled upstream
    except Exception as exc:
        logger.debug(f"Could not resolve conflicting recipient: {exc}")
    return None


def _set_recipient_ip_list_atomic(
    recipient_name: str,
    desired_ips: List[str],
    workspace_url: str,
) -> None:
    """Atomically set a recipient's IP list to exactly ``desired_ips``.

    Uses a single ``recipients.update`` call so the operation is all-or-nothing.
    This is safer than computing add/revoke diffs which can silently fail.
    """
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sharing import IpAccessList
    from dbrx_api.dbrx_auth.token_gen import get_auth_token

    session_token = get_auth_token(datetime.now(timezone.utc))[0]
    w_client = WorkspaceClient(host=workspace_url, token=session_token)

    ip_access = (
        IpAccessList(allowed_ip_addresses=desired_ips) if desired_ips else IpAccessList(allowed_ip_addresses=[])
    )
    w_client.recipients.update(name=recipient_name, ip_access_list=ip_access)
    logger.info(f"Rollback: atomically set IP list for '{recipient_name}' to {len(desired_ips)} IP(s)")


def _restore_recipient_state(
    recipient_name: str,
    recipient_type: str,
    previous_state: Dict[str, Any],
    workspace_url: str,
) -> None:
    """Restore recipient to previous state (for rollback).

    Uses a direct ``w_client.recipients.update(ip_access_list=...)`` call to
    set the IP list atomically instead of computing add/revoke diffs.  This
    avoids silent failures from ``revoke_recipient_ip`` returning ``None``
    when individual edge-cases are hit.
    """
    try:
        if previous_state.get("comment") is not None:
            update_recipient_description(
                recipient_name=recipient_name,
                description=previous_state["comment"],
                dltshr_workspace_url=workspace_url,
            )
        if recipient_type == "D2O" and "ip_list" in previous_state:
            previous_ips = previous_state["ip_list"]
            _set_recipient_ip_list_atomic(recipient_name, previous_ips, workspace_url)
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


def _apply_recipient_updates_non_token(
    recipient_name: str,
    recipient_type: str,
    recip_config: Dict[str, Any],
    existing: Any,
    workspace_url: str,
) -> None:
    """Apply non-token updates to an existing recipient.

    D2D: description only. D2O: description + IPs.
    Token operations (rotation, expiry extension) are deferred to a second pass.
    """
    new_description = (recip_config.get("description") or "").strip()
    if new_description:
        current_comment = (existing.comment or "").strip() if hasattr(existing, "comment") and existing.comment else ""
        if new_description != current_comment:
            result = update_recipient_description(recipient_name, new_description, workspace_url)
            if isinstance(result, str) and "error" in result.lower():
                raise RuntimeError(f"Failed to update description for {recipient_name}: {result}")

    if recipient_type != "D2O":
        return

    # D2O: IPs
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
        if result is None or isinstance(result, str):
            raise RuntimeError(f"Failed to revoke IPs from {recipient_name}: {result}")


_UNIT_MULTIPLIERS = {"seconds": 1, "minutes": 60, "hours": 3600, "days": 86400}


def _resolve_token_expiry_seconds(recip_config: Dict[str, Any]) -> int:
    """Convert token_expiry + token_expiry_unit to total seconds.

    Defaults to days when token_expiry_unit is not specified.
    Returns 0 when token_expiry is None or 0.
    """
    value = recip_config.get("token_expiry")
    if value is None or value <= 0:
        return 0
    unit = (recip_config.get("token_expiry_unit") or "days").lower()
    return value * _UNIT_MULTIPLIERS.get(unit, 86400)


def _token_expiry_label(recip_config: Dict[str, Any]) -> str:
    """Human-readable label for the token_expiry + unit, e.g. '90 days' or '30 minutes'."""
    value = recip_config.get("token_expiry") or 0
    unit = (recip_config.get("token_expiry_unit") or "days").lower()
    return f"{value} {unit}"


def _set_token_expiry(
    recipient_name: str,
    recip_config: Dict[str, Any],
    workspace_url: str,
) -> None:
    """Call the appropriate SDK to set token expiry based on unit.

    Uses the days-based SDK when unit is 'days' (or unspecified) for
    Databricks-native precision; otherwise uses seconds-based SDK.
    """
    expiry_seconds = _resolve_token_expiry_seconds(recip_config)
    if expiry_seconds <= 0:
        return

    unit = (recip_config.get("token_expiry_unit") or "days").lower()
    label = _token_expiry_label(recip_config)

    if unit == "days":
        result = update_recipient_expiration_time(
            recipient_name=recipient_name,
            expiration_time=recip_config.get("token_expiry") or 0,
            dltshr_workspace_url=workspace_url,
        )
    else:
        result = update_recipient_expiration_time_seconds(
            recipient_name=recipient_name,
            expire_in_seconds=expiry_seconds,
            dltshr_workspace_url=workspace_url,
        )

    if isinstance(result, str) and "error" in result.lower():
        raise RuntimeError(f"Failed to set token expiry ({label}) for '{recipient_name}': {result}")
    logger.info(f"Set token expiry to {label} for '{recipient_name}'")


def _apply_d2o_token_operations(
    recipient_name: str,
    recip_config: Dict[str, Any],
    workspace_url: str,
    is_new_create: bool = False,
) -> Tuple[Optional[Any], bool]:
    """Apply D2O token operations (rotation, expiry) as a deferred step.

    Two Databricks APIs are used:

    **rotate_recipient_token(expire_in_seconds)**
      - Sets ``expire_in_seconds`` on the *current* active token (grace
        period for the customer to switch).
      - Always generates a **new** token that **never expires**.
      - ``expire_in_seconds=0`` → current token expires immediately.
      - Max 2 active tokens at any time.

    **update_recipient_expiration_time(expiration_time_in_days)**
      - Extends or shortens the life of the *current* active token.
      - Does NOT generate a new token.
      - ``expiration_time_in_days`` must be >= 1.
      - Once expired, a token cannot be reactivated.

    NEW creation cases (is_new_create=True):

    N1. ``token_rotation=true`` + ``token_expiry > 0``
        → update_expiration_time(days=token_expiry) on the freshly created
          token.  No rotation needed — there is no old token to replace.
          ``token_rotation=true`` is stored in DB as a schedule indicator.

    N2. ``token_rotation=true`` + ``token_expiry=0`` or omitted
        → No action needed.  The just-created token already never-expires.
          ``token_rotation=true`` is stored in DB for future rotation.

    N3. ``token_rotation=false`` + ``token_expiry > 0``
        → update_expiration_time(days=token_expiry) — set life of
          the freshly created token.

    N4. ``token_rotation=false`` + ``token_expiry=0``
        → No action needed.  The just-created token already never-expires.

    UPDATE cases (is_new_create=False):

    U1. ``token_rotation=true`` + ``token_expiry > 0``
        → rotate_token(expire_in_seconds=token_expiry) — old token stays
          active for token_expiry (grace period), new token never expires.

    U2. ``token_rotation=true`` + ``token_expiry=0`` or omitted
        → rotate_token(expire_in_seconds=0) — old token expires
          immediately, new token never expires.

    U3. ``token_rotation=false`` + ``token_expiry > 0``
        → update_expiration_time(days=token_expiry) — extend/set life
          of current token. No new token generated.

    U4. ``token_rotation=false`` + ``token_expiry=0``
        → rotate_token(expire_in_seconds=0) — old token expires
          immediately, new never-expiring token generated.

    Returns:
        (rotate_result, expiry_extended)
        rotate_result: RecipientInfo from rotation SDK call, or None.
        expiry_extended: True if only expiry was changed (no rotation).
    """
    token_expiry_value = recip_config.get("token_expiry")
    token_rotation = recip_config.get("token_rotation") or False
    expiry_seconds = _resolve_token_expiry_seconds(recip_config)
    label = _token_expiry_label(recip_config)
    rotate_result = None
    expiry_extended = False

    if is_new_create:
        # ── NEW creation: token was just generated by create_recipient.
        # There is no old token to rotate from, so only set expiry on the
        # freshly created token when token_expiry > 0.
        if expiry_seconds > 0:
            _set_token_expiry(recipient_name, recip_config, workspace_url)
            expiry_extended = True
            logger.info(
                f"Set initial token expiry to {label} for new recipient "
                f"'{recipient_name}' (token_rotation={'true' if token_rotation else 'false'} "
                f"stored for future scheduling)"
            )
        else:
            logger.info(
                f"New recipient '{recipient_name}' token stays never-expire "
                f"(token_rotation={'true' if token_rotation else 'false'} "
                f"stored for future scheduling)"
            )
        return rotate_result, expiry_extended

    # ── UPDATE path: existing recipient with an active token in use ──

    if token_rotation:
        result = rotate_recipient_token(
            recipient_name=recipient_name,
            dltshr_workspace_url=workspace_url,
            expire_in_seconds=expiry_seconds,
        )
        if isinstance(result, str):
            raise RuntimeError(f"Failed to rotate token for '{recipient_name}': {result}")
        rotate_result = result

        if expiry_seconds > 0:
            logger.info(
                f"Rotated token for '{recipient_name}' — old token "
                f"stays active for {label} (grace period), "
                f"new activation URL generated (never expires)"
            )
        else:
            logger.info(
                f"Rotated token for '{recipient_name}' — old token "
                f"expired immediately, new activation URL generated "
                f"(never expires)"
            )

    elif token_expiry_value is not None and token_expiry_value == 0:
        result = rotate_recipient_token(
            recipient_name=recipient_name,
            dltshr_workspace_url=workspace_url,
            expire_in_seconds=0,
        )
        if isinstance(result, str):
            raise RuntimeError(f"Failed to rotate token for '{recipient_name}': {result}")
        rotate_result = result
        logger.info(
            f"Token expiry=0 for '{recipient_name}' — old token "
            f"expired immediately, new activation URL generated "
            f"(never expires)"
        )

    elif expiry_seconds > 0:
        _set_token_expiry(recipient_name, recip_config, workspace_url)
        expiry_extended = True

    return rotate_result, expiry_extended


async def ensure_recipients(
    workspace_url: str,
    recipients_config: List[Dict[str, Any]],
    rollback_list: List[tuple],
    db_entries: List[Dict[str, Any]],
    created_resources: Optional[Dict[str, List]] = None,
    activation_token_entries: Optional[List[Dict[str, Any]]] = None,
) -> List[str]:
    """Ensure all recipients exist with desired state (strategy-agnostic).

    Databricks operations only — no DB writes. Populates mutable rollback_list and db_entries.
    Also populates activation_token_entries for D2O recipients when tokens are created (initial token
    captured here; rotation/expiry ops are deferred).

    D2O token operations (rotation, expiry extension, new-recipient expiry) are NOT executed here.
    Instead they are collected into ``deferred_token_ops`` and returned to the caller. The
    orchestrator should call ``apply_deferred_token_operations()`` as the very last Databricks
    step — after shares, pipelines, and schedules are done — so that rollback of all preceding
    ops stays clean if anything breaks before tokens are touched.

    Returns:
        Tuple of (warnings, deferred_token_ops):
            - warnings: List of warning messages (e.g. immutable field change attempts).
            - deferred_token_ops: List of (recipient_name, recip_config, is_new, create_result)
              to pass to ``apply_deferred_token_operations()``.

    Raises:
        Exception: On first recipient create/update failure (orchestrator handles rollback).
    """
    if created_resources is None:
        created_resources = {"recipients": []}
    if activation_token_entries is None:
        activation_token_entries = []

    warnings: List[str] = []

    # Deferred D2O token operations: list of (recipient_name, recip_config, is_new, create_result)
    # is_new=True  → newly created D2O, needs token expiry + activation token capture
    # is_new=False → existing D2O updated, needs rotation / expiry extension
    _DeferredTokenOp = Tuple[str, Dict[str, Any], bool, Optional[Any]]
    deferred_token_ops: List[_DeferredTokenOp] = []

    # ── Pass 1: Creates + non-token updates ─────────────────────────────────
    for recip_config in recipients_config:
        recipient_name = recip_config["name"]
        recipient_type = recip_config["type"]
        logger.info(f"Ensuring recipient: {recipient_name} ({recipient_type})")

        existing = get_recipients(recipient_name, workspace_url)

        if existing:
            # Recipient exists: validate immutable fields first
            if recipient_type == "D2D":
                current_org = getattr(existing, "data_recipient_global_metastore_id", None)
                new_org = recip_config.get("recipient_databricks_org") or recip_config.get(
                    "data_recipient_global_metastore_id"
                )
                if new_org and current_org:
                    current_normalized = current_org.strip().lower()
                    new_normalized = new_org.strip().lower()
                    if current_normalized != new_normalized:
                        warning_msg = (
                            f"Skipping 'recipient_databricks_org' change for D2D recipient '{recipient_name}': "
                            f"this field is immutable and cannot be updated after creation "
                            f"(current={current_org}, requested={new_org}). "
                            f"Proceeding with other updates (e.g. description) only."
                        )
                        logger.warning(warning_msg)
                        warnings.append(warning_msg)
                    else:
                        logger.debug(
                            f"Ignoring recipient_databricks_org for '{recipient_name}': "
                            f"value matches existing ({current_org})"
                        )

            # Compare current state to desired state
            current_comment = (
                (existing.comment or "").strip() if hasattr(existing, "comment") and existing.comment else ""
            )
            new_description = (recip_config.get("description") or "").strip()
            description_matches = not new_description or (new_description == current_comment)

            if recipient_type == "D2O":
                current_ips = set()
                if existing.ip_access_list and getattr(existing.ip_access_list, "allowed_ip_addresses", None):
                    current_ips = set(existing.ip_access_list.allowed_ip_addresses)
                ips_to_add, ips_to_remove = _ips_add_and_remove_from_config(recip_config, current_ips)
                ips_match = len(ips_to_add) == 0 and len(ips_to_remove) == 0
                token_expiry = recip_config.get("token_expiry")
                token_rotation = recip_config.get("token_rotation")
                token_unchanged = token_expiry is None and token_rotation is None
                all_match = description_matches and ips_match and token_unchanged
            else:
                all_match = description_matches

            if all_match:
                logger.info(f"Recipient parameters for '{recipient_name}' are already matching; no update needed")
                current_ips_list = (
                    list(existing.ip_access_list.allowed_ip_addresses)
                    if existing.ip_access_list and getattr(existing.ip_access_list, "allowed_ip_addresses", None)
                    else []
                )
                current_desc = (
                    (existing.comment or "").strip() if hasattr(existing, "comment") and existing.comment else ""
                )
                current_org = (
                    getattr(existing, "data_recipient_global_metastore_id", None) if recipient_type == "D2D" else None
                )
                db_entries.append(
                    {
                        "action": "matching",
                        "recipient_name": recipient_name,
                        "databricks_recipient_id": recipient_name,
                        "recipient_type": recipient_type,
                        "recipient_databricks_org": current_org,
                        "ip_access_list": current_ips_list if recipient_type == "D2O" else [],
                        "token_expiry_days": recip_config.get("token_expiry"),
                        "token_rotation_enabled": recip_config.get("token_rotation"),
                        "description": current_desc,
                    }
                )
                created_resources["recipients"].append(f"{recipient_name} (already matching)")
                continue

            # Capture previous state for rollback, then apply NON-TOKEN updates
            if recipient_type == "D2D":
                previous_state = _previous_state_d2d(existing)
            else:
                previous_state = _previous_state_d2o(existing)

            _apply_recipient_updates_non_token(
                recipient_name=recipient_name,
                recipient_type=recipient_type,
                recip_config=recip_config,
                existing=existing,
                workspace_url=workspace_url,
            )
            rollback_list.append(("updated", recipient_name, recipient_type, previous_state))
            created_resources["recipients"].append(f"{recipient_name} (updated)")
            logger.success(f"Updated recipient: {recipient_name}")

            # Re-read actual state from Databricks after updates so the DB
            # entry reflects ground truth, not computed/intended state.
            _refreshed = get_recipients(recipient_name, workspace_url)
            _actual_ips: list = []
            if recipient_type == "D2O" and _refreshed:
                if _refreshed.ip_access_list and getattr(_refreshed.ip_access_list, "allowed_ip_addresses", None):
                    _actual_ips = list(_refreshed.ip_access_list.allowed_ip_addresses)
            effective_ips = _actual_ips
            current_org = (
                getattr(existing, "data_recipient_global_metastore_id", None) if recipient_type == "D2D" else None
            )
            _token_expiry = recip_config.get("token_expiry")  # None when not in YAML
            _token_rotation = recip_config.get("token_rotation")  # None when not in YAML
            _token_explicitly_set = _token_expiry is not None or _token_rotation is not None

            # Preliminary token_expires_on; deferred ops override after SDK call.
            # Rotation → new token is always never-expire.
            # token_expiry=0 (no rotation flag) → rotation forced, never-expire.
            # Expiry only (>0) → current token set to now + token_expiry.
            _token_expires_on = None
            if recipient_type == "D2O" and _token_explicitly_set:
                if _token_rotation:
                    _token_expires_on = TOKEN_NEVER_EXPIRES
                elif _token_expiry is not None and _token_expiry == 0:
                    _token_expires_on = TOKEN_NEVER_EXPIRES
                else:
                    _expiry_secs = _resolve_token_expiry_seconds(recip_config)
                    if _expiry_secs > 0:
                        _token_expires_on = datetime.now(timezone.utc) + timedelta(seconds=_expiry_secs)

            db_entries.append(
                {
                    "action": "updated",
                    "recipient_name": recipient_name,
                    "databricks_recipient_id": recipient_name,
                    "recipient_type": recipient_type,
                    "recipient_databricks_org": current_org,
                    "ip_access_list": list(effective_ips) if recipient_type == "D2O" else [],
                    "token_expiry_days": _token_expiry,
                    "token_rotation_enabled": _token_rotation,
                    "token_expires_on": _token_expires_on,
                    "description": new_description if new_description else current_comment,
                }
            )

            # Defer D2O token ops to Pass 2 — when token fields are explicitly set
            if recipient_type == "D2O" and _token_explicitly_set and (_token_expiry is not None or _token_rotation):
                deferred_token_ops.append((recipient_name, recip_config, False, None))
            continue

        # Recipient does not exist: create
        description_value = (recip_config.get("description") or "").strip()
        token_expiry_days = recip_config.get("token_expiry") or 0
        ip_list: List[str] = []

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

        # Handle "already exists" gracefully: re-fetch and treat as update
        if isinstance(result, str):
            already_exists = "already exists" in result.lower()
            if already_exists:
                logger.warning(
                    f"Recipient '{recipient_name}' already exists in Databricks — "
                    f"treating as update instead of failing: {result}"
                )
                existing = get_recipients(recipient_name, workspace_url)
                if existing:
                    if recipient_type == "D2D":
                        previous_state = _previous_state_d2d(existing)
                    else:
                        previous_state = _previous_state_d2o(existing)

                    _apply_recipient_updates_non_token(
                        recipient_name=recipient_name,
                        recipient_type=recipient_type,
                        recip_config=recip_config,
                        existing=existing,
                        workspace_url=workspace_url,
                    )
                    rollback_list.append(("updated", recipient_name, recipient_type, previous_state))
                    created_resources["recipients"].append(f"{recipient_name} (already existed — updated)")
                    logger.success(f"Updated existing recipient: {recipient_name}")

                    current_ips = set()
                    if existing.ip_access_list and getattr(existing.ip_access_list, "allowed_ip_addresses", None):
                        current_ips = set(existing.ip_access_list.allowed_ip_addresses)
                    effective_ips = (
                        _effective_ips_after_changes(recip_config, current_ips) if recipient_type == "D2O" else []
                    )
                    current_org = (
                        getattr(existing, "data_recipient_global_metastore_id", None)
                        if recipient_type == "D2D"
                        else None
                    )
                    _token_expiry = recip_config.get("token_expiry")
                    _token_rotation = recip_config.get("token_rotation")
                    _token_explicitly_set = _token_expiry is not None or _token_rotation is not None
                    _token_expires_on = None
                    if recipient_type == "D2O" and _token_explicitly_set:
                        if _token_rotation:
                            _token_expires_on = TOKEN_NEVER_EXPIRES
                        elif _token_expiry is not None and _token_expiry == 0:
                            _token_expires_on = TOKEN_NEVER_EXPIRES
                        else:
                            _expiry_secs = _resolve_token_expiry_seconds(recip_config)
                            if _expiry_secs > 0:
                                _token_expires_on = datetime.now(timezone.utc) + timedelta(seconds=_expiry_secs)

                    current_comment = (
                        (existing.comment or "").strip() if hasattr(existing, "comment") and existing.comment else ""
                    )
                    db_entries.append(
                        {
                            "action": "updated",
                            "recipient_name": recipient_name,
                            "databricks_recipient_id": recipient_name,
                            "recipient_type": recipient_type,
                            "recipient_databricks_org": current_org,
                            "ip_access_list": list(effective_ips) if recipient_type == "D2O" else [],
                            "token_expiry_days": _token_expiry,
                            "token_rotation_enabled": _token_rotation,
                            "token_expires_on": _token_expires_on,
                            "description": description_value if description_value else current_comment,
                        }
                    )

                    if (
                        recipient_type == "D2O"
                        and _token_explicitly_set
                        and (_token_expiry is not None or _token_rotation)
                    ):
                        deferred_token_ops.append((recipient_name, recip_config, False, None))
                    continue
                else:
                    # The requested name doesn't exist, but another recipient
                    # owns the same sharing identifier (org ID).  Find the
                    # conflicting recipient name so we can give a clear warning.
                    _conflicting_name = _find_conflicting_recipient_name(recip_config, recipient_type, workspace_url)
                    if _conflicting_name:
                        _warn = (
                            f"Recipient with Databricks org ID "
                            f"'{recip_config.get('recipient_databricks_org', 'N/A')}' already exists "
                            f"under name '{_conflicting_name}'. Skipping creation of "
                            f"'{recipient_name}' for this org ID."
                        )
                    else:
                        _warn = (
                            f"Recipient '{recipient_name}' could not be created — a recipient with "
                            f"the same sharing identifier already exists under a different name. "
                            f"Skipping. Original error: {result}"
                        )
                    logger.warning(_warn)
                    warnings.append(_warn)

                    db_entries.append(
                        {
                            "action": "skipped",
                            "recipient_name": recipient_name,
                            "databricks_recipient_id": _conflicting_name or recipient_name,
                            "recipient_type": recipient_type,
                            "recipient_databricks_org": recip_config.get("recipient_databricks_org")
                            if recipient_type == "D2D"
                            else None,
                            "ip_access_list": [],
                            "token_expiry_days": None,
                            "token_rotation_enabled": None,
                            "description": description_value,
                        }
                    )
                    created_resources["recipients"].append(
                        f"{recipient_name} (skipped — org ID owned by '{_conflicting_name or 'unknown'}')"
                    )
                    continue
            else:
                raise RuntimeError(f"Failed to create recipient '{recipient_name}': {result}")

        rollback_list.append(("created", recipient_name, recipient_type, {}))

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

        recipient_id = uuid4()
        created_ips = ip_list if (recipient_type == "D2O" and ip_list) else []

        # Determine whether token ops will be deferred (rotation or explicit expiry).
        _create_token_expiry = recip_config.get("token_expiry")
        _create_token_rotation = recip_config.get("token_rotation")
        _has_token_config = _create_token_expiry is not None or _create_token_rotation
        _will_defer_token_ops = recipient_type == "D2O" and _has_token_config

        # D2O: capture activation token info from the create response
        # ONLY when no token ops will be deferred.  If deferred ops are
        # scheduled they will produce the definitive token entry.
        if recipient_type == "D2O" and not _will_defer_token_ops:
            token_info = _extract_token_info(
                result,
                recipient_name,
                token_expiry_in_days=token_expiry_days,
                request_source="share_pack",
                change_reason="Token generated on recipient creation",
            )
            if token_info:
                activation_token_entries.append(token_info)

        created_token_expires_on = None
        if recipient_type == "D2O":
            if _will_defer_token_ops:
                if _create_token_rotation and _create_token_expiry and _create_token_expiry > 0:
                    _create_expiry_secs = _resolve_token_expiry_seconds(recip_config)
                    created_token_expires_on = datetime.now(timezone.utc) + timedelta(seconds=_create_expiry_secs)
                elif _create_token_rotation:
                    created_token_expires_on = TOKEN_NEVER_EXPIRES
                else:
                    _create_expiry_secs = _resolve_token_expiry_seconds(recip_config)
                    if _create_expiry_secs > 0:
                        created_token_expires_on = datetime.now(timezone.utc) + timedelta(seconds=_create_expiry_secs)
                    else:
                        created_token_expires_on = TOKEN_NEVER_EXPIRES
            else:
                # No token ops → Databricks default = never expires
                created_token_expires_on = TOKEN_NEVER_EXPIRES

        db_entries.append(
            {
                "action": "created",
                "recipient_id": recipient_id,
                "recipient_name": recipient_name,
                "databricks_recipient_id": result.name,
                "recipient_type": recipient_type,
                "recipient_databricks_org": recip_config.get("recipient_databricks_org")
                if recipient_type == "D2D"
                else None,
                "ip_access_list": created_ips,
                "token_expiry_days": _create_token_expiry if _create_token_expiry is not None else 0,
                "token_rotation_enabled": _create_token_rotation if _create_token_rotation is not None else False,
                "token_expires_on": created_token_expires_on,
                "description": description_value,
            }
        )

        # Defer D2O token ops for newly created recipients when token fields are set.
        if _will_defer_token_ops:
            deferred_token_ops.append((recipient_name, recip_config, True, result))

    return warnings, deferred_token_ops


def apply_deferred_token_operations(
    deferred_token_ops: List[Tuple[str, Dict[str, Any], bool, Optional[Any]]],
    workspace_url: str,
    activation_token_entries: List[Dict[str, Any]],
    recipient_db_entries: Optional[List[Dict[str, Any]]] = None,
) -> List[str]:
    """Apply deferred D2O token operations (rotation, expiry extension).

    Called by the orchestrator AFTER all other Databricks operations (shares,
    pipelines, schedules) have succeeded. Token operations are effectively
    irreversible, so running them as the very last Databricks step ensures
    that rollback of all preceding ops stays clean.

    Individual token failures are caught and returned as warnings so that
    the rest of the provisioning can continue.

    Args:
        deferred_token_ops: List of (recipient_name, recip_config, is_new_create, create_result)
            collected during ensure_recipients.
        workspace_url: Databricks workspace URL.
        activation_token_entries: Mutable list to append token info dicts for DB persistence.
        recipient_db_entries: Optional list of db entries — token_expires_on is updated in-place.

    Returns:
        List of warning messages for any token operations that failed.
    """
    if not deferred_token_ops:
        return []

    logger.info(
        f"Applying {len(deferred_token_ops)} deferred D2O token operation(s) "
        f"(final step — all other Databricks ops succeeded)..."
    )

    # Index recipient_db_entries by name so we can update token_expires_on
    # after the actual Databricks token operation completes.
    _db_entry_by_name: Dict[str, Dict[str, Any]] = {}
    if recipient_db_entries:
        for entry in recipient_db_entries:
            _db_entry_by_name[entry["recipient_name"]] = entry

    _token_warnings: List[str] = []

    for recipient_name, recip_config, is_new_create, create_result in deferred_token_ops:
        expiry_seconds = _resolve_token_expiry_seconds(recip_config)
        _now = datetime.now(timezone.utc)
        token_rotation = recip_config.get("token_rotation") or False
        recip_config.get("token_expiry")
        label = _token_expiry_label(recip_config)

        # ── Upfront validation for UPDATE + rotation + token_expiry > 0 ──
        # Databricks does not allow extending the old token's grace period
        # beyond its current remaining life.  Pre-check by reading the
        # current token and comparing the requested value.
        if not is_new_create and token_rotation and expiry_seconds > 0:
            try:
                _current = get_recipients(recipient_name, workspace_url)
                if _current:
                    _tokens = getattr(_current, "tokens", None)
                    if _tokens:
                        _active = _tokens[-1]
                        _exp_ms = getattr(_active, "expiration_time", None)
                        if _exp_ms:
                            _current_exp = datetime.fromtimestamp(_exp_ms / 1000, tz=timezone.utc)
                            _remaining = (_current_exp - _now).total_seconds()
                            if _remaining > 0 and expiry_seconds > _remaining:
                                _remaining_days = int(_remaining / 86400)
                                _msg = (
                                    f"Token rotation skipped for '{recipient_name}': "
                                    f"requested grace period ({label}) exceeds the "
                                    f"current token's remaining life "
                                    f"(~{_remaining_days} days). "
                                    f"Databricks does not allow extending a token "
                                    f"beyond its policy. To extend the current "
                                    f"token's expiry without rotation, use "
                                    f"token_rotation: false with the desired "
                                    f"token_expiry value."
                                )
                                logger.warning(_msg)
                                _token_warnings.append(_msg)
                                if recipient_name in _db_entry_by_name:
                                    _db_entry_by_name[recipient_name]["token_expiry_days"] = None
                                    _db_entry_by_name[recipient_name]["token_rotation_enabled"] = None
                                    _db_entry_by_name[recipient_name]["token_expires_on"] = None
                                continue
            except Exception as pre_err:
                logger.debug(f"Pre-check for '{recipient_name}' skipped: {pre_err}")

        try:
            rotate_result, expiry_extended = _apply_d2o_token_operations(
                recipient_name=recipient_name,
                recip_config=recip_config,
                workspace_url=workspace_url,
                is_new_create=is_new_create,
            )
        except RuntimeError as tok_err:
            _err_str = str(tok_err)
            if "Cannot extend the token expiration time" in _err_str:
                _msg = (
                    f"Token rotation failed for '{recipient_name}': "
                    f"Databricks rejected the requested grace period "
                    f"({label}) — it exceeds the current token's "
                    f"remaining life per token policy. "
                    f"To extend the current token's expiry without "
                    f"rotation, use token_rotation: false."
                )
            else:
                _msg = f"Token operation failed for recipient '{recipient_name}': {tok_err}"
            logger.warning(_msg)
            _token_warnings.append(_msg)

            # Revert token fields in the db_entry so the DB doesn't record
            # values from a failed Databricks operation.  Setting to None
            # tells db_persist to carry forward previous values.
            if recipient_name in _db_entry_by_name:
                _db_entry_by_name[recipient_name]["token_expiry_days"] = None
                _db_entry_by_name[recipient_name]["token_rotation_enabled"] = None
                _db_entry_by_name[recipient_name]["token_expires_on"] = None
            continue

        if rotate_result is not None:
            # Rotation: the NEW (active) token always never-expires.
            # The OLD token expires in expiry_seconds (grace period).
            if recipient_name in _db_entry_by_name:
                _db_entry_by_name[recipient_name]["token_expires_on"] = TOKEN_NEVER_EXPIRES

            _change_reason = (
                "Token rotated via share pack"
                if not is_new_create
                else "Initial token rotated on creation via share pack"
            )
            token_info = _extract_token_info(
                rotate_result,
                recipient_name,
                token_expiry_in_days=recip_config.get("token_expiry") or 0,
                request_source="share_pack",
                change_reason=_change_reason,
                old_token_expire_in_seconds=expiry_seconds,
            )
            if token_info:
                activation_token_entries.append(token_info)

        elif expiry_extended:
            # No rotation — current token's life extended/set.
            _actual_expires = _now + timedelta(seconds=expiry_seconds)
            if recipient_name in _db_entry_by_name:
                _db_entry_by_name[recipient_name]["token_expires_on"] = _actual_expires

            if is_new_create and create_result is not None:
                _change_reason = "Token generated on creation with expiry set via share pack"
                token_info = _extract_token_info(
                    create_result,
                    recipient_name,
                    token_expiry_in_days=recip_config.get("token_expiry") or 0,
                    request_source="share_pack",
                    change_reason=_change_reason,
                )
                if token_info:
                    token_info["token_expiry_in_databricks"] = _actual_expires
                    activation_token_entries.append(token_info)
            else:
                activation_token_entries.append(
                    {
                        "recipient_name": recipient_name,
                        "activation_url": None,
                        "token_generated_at": None,
                        "token_expiry_in_days": recip_config.get("token_expiry") or 0,
                        "token_expiry_in_databricks": _actual_expires,
                        "token_status": "ACTIVE",
                        "databricks_token_id": None,
                        "activated": None,
                        "request_source": "share_pack",
                        "change_reason": "Token expiry set via share pack",
                    }
                )

        else:
            # No rotation AND no expiry change — happens on new creation
            # with token_rotation=true and token_expiry=0/omitted.
            # Capture the activation token from the create response.
            if is_new_create and create_result is not None:
                token_info = _extract_token_info(
                    create_result,
                    recipient_name,
                    token_expiry_in_days=recip_config.get("token_expiry") or 0,
                    request_source="share_pack",
                    change_reason="Token generated on recipient creation (never expires)",
                )
                if token_info:
                    activation_token_entries.append(token_info)

    if _token_warnings:
        logger.warning(f"{len(_token_warnings)} token operation(s) failed: " + "; ".join(_token_warnings))
    else:
        logger.success(f"All {len(deferred_token_ops)} deferred D2O token operation(s) completed")

    return _token_warnings
