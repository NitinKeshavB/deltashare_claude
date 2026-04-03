"""Tests for dbrx_api.jobs.email_notification_types."""

import pytest
from dbrx_api.jobs.email_notification_types import normalize_email_notification_types
from dbrx_api.jobs.email_notification_types import normalize_notification_dict_keys
from dbrx_api.jobs.email_notification_types import pipeline_notification_emails_by_channel


def test_normalize_mixed_short_and_on_form() -> None:
    """Short and ``on_*`` tokens normalize and sort."""
    assert normalize_email_notification_types(["success", "on_failure", "START"]) == [
        "on_start",
        "on_failure",
        "on_success",
    ]


def test_normalize_dedupes() -> None:
    """Duplicate aliases collapse to one canonical value."""
    assert normalize_email_notification_types(["failure", "on_failure", "FAILURE"]) == ["on_failure"]


def test_normalize_none_and_empty() -> None:
    """None, empty list, and blank strings yield empty output."""
    assert normalize_email_notification_types(None) == []
    assert normalize_email_notification_types([]) == []
    assert normalize_email_notification_types(["  ", ""]) == []


def test_normalize_invalid_raises() -> None:
    """Unknown tokens raise ``ValueError``."""
    with pytest.raises(ValueError, match="Invalid notification event type"):
        normalize_email_notification_types(["on_success", "bogus"])


def test_normalize_dict_keys_short_to_on() -> None:
    """Dict keys may use short event names."""
    assert normalize_notification_dict_keys({"failure": ["a@x.com"], "success": ["b@x.com"]}) == {
        "on_failure": ["a@x.com"],
        "on_success": ["b@x.com"],
    }


def test_normalize_dict_keys_merges_duplicate_canonical_keys() -> None:
    """Duplicate keys after canonicalization merge email lists."""
    assert normalize_notification_dict_keys({"on_failure": ["a@x.com"], "failure": ["b@x.com"]}) == {
        "on_failure": ["a@x.com", "b@x.com"],
    }


def test_normalize_dict_invalid_key() -> None:
    """Unknown dict keys raise ``ValueError``."""
    with pytest.raises(ValueError, match="Invalid notification dict key"):
        normalize_notification_dict_keys({"on_unknown": []})


def test_pipeline_notification_emails_by_channel_on_success_only() -> None:
    """API/DB structured storage respects selected channels only."""
    out = pipeline_notification_emails_by_channel(
        ["a@x.com", "b@x.com"],
        ["on_success"],
    )
    assert out == {"on_success": ["a@x.com", "b@x.com"]}
    assert "on_failure" not in out


def test_pipeline_notification_emails_by_channel_empty_recipients() -> None:
    """No recipients yields empty dict."""
    assert pipeline_notification_emails_by_channel([], ["on_success"]) == {}


def test_pipeline_notification_emails_by_channel_includes_on_start_when_requested() -> None:
    """Explicit ``on_start`` in types maps recipients to that channel."""
    out = pipeline_notification_emails_by_channel(
        ["a@x.com"],
        ["on_start", "on_success"],
    )
    assert out["on_success"] == ["a@x.com"]
    assert out["on_start"] == ["a@x.com"]
    assert "on_failure" not in out


def test_pipeline_notification_emails_by_channel_only_on_start() -> None:
    """When only ``on_start`` is requested, only that channel is emitted."""
    assert pipeline_notification_emails_by_channel(["a@x.com"], ["on_start"]) == {"on_start": ["a@x.com"]}


def test_pipeline_notification_emails_by_channel_default_skips_on_start() -> None:
    """Implicit default types still omit ``on_start`` for pipeline DB mapping."""
    out = pipeline_notification_emails_by_channel(["z@x.com"], None)
    assert set(out.keys()) == {"on_failure", "on_success"}
    assert out["on_success"] == ["z@x.com"]


def test_build_pipeline_alerts_explicit_on_success_only() -> None:
    """DLT alerts for explicit on_success must not add failure alerts."""
    from dbrx_api.jobs.dbrx_pipelines import _build_pipeline_alerts

    assert _build_pipeline_alerts(["on_success"]) == ["on-update-success"]


def test_build_pipeline_alerts_none_still_has_failure_fallback() -> None:
    """Legacy None uses full default including failure fallback when empty."""
    from dbrx_api.jobs.dbrx_pipelines import _build_pipeline_alerts

    out = _build_pipeline_alerts(None)
    assert "on-update-failure" in out
    assert "on-update-success" in out
