"""Unit tests for job route notification_list struct used on create."""

from dbrx_api.routes.routes_jobs import _notification_list_struct_for_job_create
from dbrx_api.schemas.schemas import MergeJobEmailNotificationModel


def test_notification_list_struct_uses_on_prefixed_types() -> None:
    """DB sync must match MergeJobEmailNotificationModel / SDK tokens (on_*)."""
    model = MergeJobEmailNotificationModel(
        email_notifications=["ops@example.com", "data-team"],
        email_notification_type=["on_failure", "on_start"],
    )
    out = _notification_list_struct_for_job_create(model)
    assert out["on_failure"] == ["ops@example.com", "data-team"]
    assert out["on_start"] == ["ops@example.com", "data-team"]
    assert out["on_success"] == []


def test_notification_list_struct_on_success_only() -> None:
    """Single channel maps emails only to that channel."""
    model = MergeJobEmailNotificationModel(
        email_notifications=["r@example.com"],
        email_notification_type=["on_success"],
    )
    out = _notification_list_struct_for_job_create(model)
    assert out["on_success"] == ["r@example.com"]
    assert out["on_failure"] == []
    assert out["on_start"] == []


def test_notification_list_struct_none_or_empty() -> None:
    """Omit notifications → empty dict."""
    assert _notification_list_struct_for_job_create(None) == {}
