"""Map share-pack notification event names to Databricks Jobs ``on_*`` strings."""

from __future__ import annotations

from typing import Iterable

# Canonical event-type strings for Jobs API / structured notifications.
ORDERED_ON_EVENTS: tuple[str, str, str] = ("on_start", "on_failure", "on_success")

# Map any accepted alias (lowercased) to canonical ``on_*`` value.
_ALIAS_TO_ON: dict[str, str] = {
    "start": "on_start",
    "on_start": "on_start",
    "failure": "on_failure",
    "on_failure": "on_failure",
    "success": "on_success",
    "on_success": "on_success",
}

ALLOWED_ALIASES_DOC = sorted(_ALIAS_TO_ON.keys())


def normalize_email_notification_types(types: Iterable[str] | None) -> list[str]:
    """Deduplicate and return ``on_start`` / ``on_failure`` / ``on_success`` in stable order."""
    if types is None:
        return []
    order_index = {name: i for i, name in enumerate(ORDERED_ON_EVENTS)}
    seen: set[str] = set()
    out: list[str] = []
    for raw in types:
        key = str(raw).strip().lower()
        if not key:
            continue
        canon = _ALIAS_TO_ON.get(key)
        if canon is None:
            raise ValueError(f"Invalid notification event type {raw!r}. Allowed: {', '.join(ALLOWED_ALIASES_DOC)}.")
        if canon not in seen:
            seen.add(canon)
            out.append(canon)
    out.sort(key=lambda x: order_index[x])
    return out


def pipeline_notification_emails_by_channel(
    recipients: list[str],
    types: Iterable[str] | None,
) -> dict[str, list[str]]:
    """Map recipients onto each requested channel for pipeline ``notification_list`` in the DB.

    When ``types`` is omitted, defaults to ``on_failure`` and ``on_success`` only
    (DLT-native alerts). When ``types`` is provided, ``on_start`` is included if
    listed — matching schedule job notification configuration.
    """
    if not recipients:
        return {}
    if types is None:
        normalized = ["on_failure", "on_success"]
    else:
        normalized = normalize_email_notification_types(types)
        if not normalized:
            normalized = ["on_failure", "on_success"]
    deduped = list(dict.fromkeys(recipients))
    wanted = set(normalized)
    return {channel: list(deduped) for channel in ORDERED_ON_EVENTS if channel in wanted}


def normalize_notification_dict_keys(data: dict[str, list[str]] | None) -> dict[str, list[str]] | None:
    """Rewrite dict keys to ``on_*``; merge duplicate aliases. Unknown keys raise ``ValueError``."""
    if data is None:
        return None
    out: dict[str, list[str]] = {}
    for k, v in data.items():
        canon_key = _ALIAS_TO_ON.get(str(k).strip().lower())
        if canon_key is None:
            raise ValueError(f"Invalid notification dict key {k!r}. Allowed: {', '.join(ALLOWED_ALIASES_DOC)}.")
        if canon_key in out:
            existing = out[canon_key]
            out[canon_key] = list(dict.fromkeys([*existing, *v]))
        else:
            out[canon_key] = list(v)
    return out
