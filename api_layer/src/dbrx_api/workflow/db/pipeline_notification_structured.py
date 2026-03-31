"""Structured pipeline notification helpers.

Converts between the Databricks DLT pipeline spec notification format and
the structured ``{on_success, on_failure, on_start}`` dict used in the
workflow DB ``notification_list`` JSONB column.

Consumed by:
- ``routes_pipelines.py`` (API sync and mutation endpoints)
- Orchestrator flows (if needed) via import

DLT alert mapping:
    on-update-success                          -> on_success
    on-update-failure, on-update-fatal-failure,
    on-flow-failure                            -> on_failure
    (no DLT alert for start)                   -> on_start (DB-only)
"""

from __future__ import annotations

from typing import (
    Any,
    Dict,
    List,
    Optional,
)

_FAILURE_ALERTS = frozenset({"on-update-failure", "on-update-fatal-failure", "on-flow-failure"})
_SUCCESS_ALERTS = frozenset({"on-update-success"})

_FAILURE_ALERT_LIST = ["on-update-failure", "on-update-fatal-failure", "on-flow-failure"]
_SUCCESS_ALERT_LIST = ["on-update-success"]


def pipeline_notifications_from_get_spec(
    spec_notifications: Optional[Any],
) -> Dict[str, List[str]]:
    """Parse Databricks GET ``spec.notifications`` into a structured dict.

    Args:
        spec_notifications: ``full.spec.notifications`` from
            ``w_client.pipelines.get()``.  Can be ``None`` or a list of
            notification objects with ``email_recipients`` and ``alerts``.

    Returns:
        ``{"on_success": [...], "on_failure": [...], "on_start": []}``
        ``on_start`` is always empty (DLT has no start alert); callers
        should carry-forward from DB when needed.
    """
    result: Dict[str, List[str]] = {"on_success": [], "on_failure": [], "on_start": []}
    if not spec_notifications:
        return result

    for notif in spec_notifications:
        emails = list(notif.email_recipients) if getattr(notif, "email_recipients", None) else []
        if not emails:
            continue
        alerts = {str(a) for a in (getattr(notif, "alerts", None) or [])}
        if alerts & _SUCCESS_ALERTS:
            for e in emails:
                if e not in result["on_success"]:
                    result["on_success"].append(e)
        if alerts & _FAILURE_ALERTS:
            for e in emails:
                if e not in result["on_failure"]:
                    result["on_failure"].append(e)

    return result


def structured_dict_to_pipeline_notifications(
    notif_dict: Dict[str, List[str]],
) -> list:
    """Convert a structured dict to a list of DLT ``Notifications`` SDK objects.

    Emits one ``Notifications`` object per distinct (recipients-set, alerts)
    combination.  ``on_start`` is DB-only and is **not** emitted to Databricks.

    Returns a plain list so the caller can pass it directly to
    ``update_pipeline_target_configuration(notifications=...)``.
    The Databricks SDK ``Notifications`` class is imported lazily to avoid
    hard-coupling this module to the SDK.
    """
    from databricks.sdk.service.pipelines import Notifications

    on_success = sorted(set(notif_dict.get("on_success") or []))
    on_failure = sorted(set(notif_dict.get("on_failure") or []))

    if not on_success and not on_failure:
        return []

    # When recipients are identical for success and failure, emit one object
    if set(on_success) == set(on_failure) and on_success:
        return [
            Notifications(
                email_recipients=sorted(set(on_success)),
                alerts=_SUCCESS_ALERT_LIST + _FAILURE_ALERT_LIST,
            )
        ]

    result: list = []
    if on_success:
        result.append(
            Notifications(
                email_recipients=on_success,
                alerts=list(_SUCCESS_ALERT_LIST),
            )
        )
    if on_failure:
        result.append(
            Notifications(
                email_recipients=on_failure,
                alerts=list(_FAILURE_ALERT_LIST),
            )
        )
    return result


def merge_notification_add(
    existing: Dict[str, List[str]],
    new_emails: List[str],
    types: List[str],
) -> Dict[str, List[str]]:
    """Union *new_emails* into the specified type keys of *existing*.

    Args:
        existing: Current structured dict (mutated in place and returned).
        new_emails: Emails / AD groups to add.
        types: Keys to modify, e.g. ``["on_success", "on_failure"]``.

    Returns:
        The merged dict (same reference as *existing*).
    """
    merged = {
        "on_success": list(existing.get("on_success") or []),
        "on_failure": list(existing.get("on_failure") or []),
        "on_start": list(existing.get("on_start") or []),
    }
    for t in types:
        if t not in merged:
            continue
        current_lower = {e.lower() for e in merged[t]}
        for email in new_emails:
            if email.lower() not in current_lower:
                merged[t].append(email)
                current_lower.add(email.lower())
    return merged


def merge_notification_remove(
    existing: Dict[str, List[str]],
    remove_emails: List[str],
    types: List[str],
) -> Dict[str, List[str]]:
    """Subtract *remove_emails* from the specified type keys of *existing*.

    Matching is case-insensitive.

    Args:
        existing: Current structured dict.
        remove_emails: Emails / AD groups to remove.
        types: Keys to modify, e.g. ``["on_success", "on_failure"]``.

    Returns:
        A new dict with the removals applied.
    """
    merged = {
        "on_success": list(existing.get("on_success") or []),
        "on_failure": list(existing.get("on_failure") or []),
        "on_start": list(existing.get("on_start") or []),
    }
    remove_lower = {e.lower() for e in remove_emails}
    for t in types:
        if t not in merged:
            continue
        merged[t] = [e for e in merged[t] if e.lower() not in remove_lower]
    return merged
