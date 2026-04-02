"""Structured pipeline notification helpers.

Converts between the Databricks DLT pipeline spec notification format and
structured ``on_*`` dicts. The workflow DB ``pipelines.notification_list`` may
include ``on_start``, ``on_success``, and ``on_failure`` so rows match schedule
job notification config (``on_start`` is schedule-level; see
``notification_list_for_pipeline_db``).

Consumed by:
- ``routes_pipelines.py`` (API sync and mutation endpoints)
- ``routes_schedule.py`` (first schedule create: merge DLT + request notifications)
- Orchestrator flows (if needed) via import

DLT alert mapping (for ``structured_dict_to_pipeline_notifications`` only):
    on-update-success                          -> on_success
    on-update-failure, on-update-fatal-failure,
    on-flow-failure                            -> on_failure
    (no DLT alert for pipeline start)         -> ``on_start`` not sent to DLT API
"""

from __future__ import annotations

from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Union

NOTIFICATION_STRUCTURED_KEYS: tuple[str, ...] = ("on_success", "on_failure", "on_start")

NotificationListForDbInput = Union[List[str], Dict[str, List[str]], None]


def notification_list_for_pipeline_db(data: NotificationListForDbInput) -> NotificationListForDbInput:
    """Normalize structured dicts for ``pipelines.notification_list`` (keeps ``on_start``).

    Dict inputs are rewritten to canonical ``on_success`` / ``on_failure`` /
    ``on_start`` list keys (empty lists for missing keys). Legacy flat lists are
    unchanged. ``None`` is returned as ``None`` so callers can distinguish absent
    payloads; use ``{}`` when committing an empty column.

    Args:
        data: Structured dict, legacy email list, or ``None``.

    Returns:
        Canonical dict, legacy list, or ``None`` if input was ``None``.
    """
    if data is None:
        return None
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        return {k: list(data.get(k) or []) for k in NOTIFICATION_STRUCTURED_KEYS}
    return data


_FAILURE_ALERTS = frozenset({"on-update-failure", "on-update-fatal-failure", "on-flow-failure"})
_SUCCESS_ALERTS = frozenset({"on-update-success"})

_FAILURE_ALERT_LIST = ["on-update-failure", "on-update-fatal-failure", "on-flow-failure"]
_SUCCESS_ALERT_LIST = ["on-update-success"]


def collect_schedule_notification_structured(
    schedules: Optional[List[Dict[str, Any]]],
) -> Dict[str, List[str]]:
    """Build structured ``on_*`` lists from ``list_schedules`` job dicts.

    Each schedule entry is expected to have ``notifications.email_notifications``
    with optional ``on_start`` / ``on_success`` / ``on_failure`` list keys.

    Args:
        schedules: Output of ``dbrx_schedule.list_schedules`` for a pipeline.

    Returns:
        ``{"on_success": [...], "on_failure": [...], "on_start": [...]}`` with
        per-key deduplication preserving order.
    """
    if not schedules:
        return {"on_success": [], "on_failure": [], "on_start": []}
    on_start: list[str] = []
    on_success: list[str] = []
    on_failure: list[str] = []
    for sched in schedules:
        notif = sched.get("notifications") or {}
        email_notif = notif.get("email_notifications") or {}
        on_start.extend(email_notif.get("on_start") or [])
        on_success.extend(email_notif.get("on_success") or [])
        on_failure.extend(email_notif.get("on_failure") or [])
    return {
        "on_start": list(dict.fromkeys(on_start)),
        "on_success": list(dict.fromkeys(on_success)),
        "on_failure": list(dict.fromkeys(on_failure)),
    }


def schedule_request_notifications_structured(
    email_notifications: Optional[List[str]],
    notification_type: Optional[List[str]],
) -> Dict[str, List[str]]:
    """Map Schedule API flat fields to per-channel recipient lists.

    Matches ``CreateScheduleRequest`` semantics: when ``email_notifications``
    is set and ``notification_type`` is omitted, all three channels receive
    the same list. Unknown ``notification_type`` values are ignored (same as
    only enabling channels whose names match ``on_*`` keys).

    Args:
        email_notifications: Addresses / Azure AD group names, or empty/None.
        notification_type: Subset of ``on_start``, ``on_failure``, ``on_success``.

    Returns:
        Dict with ``on_start``, ``on_success``, ``on_failure`` list values.
    """
    out: Dict[str, List[str]] = {k: [] for k in NOTIFICATION_STRUCTURED_KEYS}
    if not email_notifications:
        return out
    raw_types = notification_type if notification_type else list(NOTIFICATION_STRUCTURED_KEYS)
    normalized: set[str] = set()
    for t in raw_types:
        if t is None:
            continue
        tl = str(t).strip().lower().replace("-", "_")
        if tl in NOTIFICATION_STRUCTURED_KEYS:
            normalized.add(tl)
    emails = list(email_notifications)
    for key in NOTIFICATION_STRUCTURED_KEYS:
        if key in normalized:
            out[key] = emails
    return out


def union_notification_structured(
    *parts: Optional[Dict[str, Any]],
) -> Dict[str, List[str]]:
    """Merge structured notification dicts per key with case-insensitive dedupe.

    Order: first occurrence wins; later parts append only new recipients.

    Args:
        *parts: Dicts containing any of ``on_success``, ``on_failure``, ``on_start``.
            Extra keys (e.g. ``job_id``) are ignored.

    Returns:
        New dict with all three keys lists.
    """
    out: Dict[str, List[str]] = {k: [] for k in NOTIFICATION_STRUCTURED_KEYS}
    seen: Dict[str, set[str]] = {k: set() for k in NOTIFICATION_STRUCTURED_KEYS}
    for part in parts:
        if not part:
            continue
        for key in NOTIFICATION_STRUCTURED_KEYS:
            for email in part.get(key) or []:
                if not isinstance(email, str):
                    continue
                low = email.lower()
                if low not in seen[key]:
                    seen[key].add(low)
                    out[key].append(email)
    return out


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
    combination.  ``on_start`` in the dict is ignored (jobs use schedule-level
    start notifications); it is not emitted to Databricks.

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
