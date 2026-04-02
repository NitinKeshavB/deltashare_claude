"""Tests for structured pipeline notification helpers."""

from __future__ import annotations

from dbrx_api.workflow.db.pipeline_notification_structured import collect_schedule_notification_structured
from dbrx_api.workflow.db.pipeline_notification_structured import notification_list_for_pipeline_db
from dbrx_api.workflow.db.pipeline_notification_structured import schedule_request_notifications_structured
from dbrx_api.workflow.db.pipeline_notification_structured import union_notification_structured


class TestCollectScheduleNotificationStructured:
    """Tests for collect_schedule_notification_structured."""

    def test_empty_schedules(self) -> None:
        assert collect_schedule_notification_structured(None) == {
            "on_success": [],
            "on_failure": [],
            "on_start": [],
        }
        assert collect_schedule_notification_structured([]) == {
            "on_success": [],
            "on_failure": [],
            "on_start": [],
        }

    def test_extracts_per_type_deduped(self) -> None:
        result = collect_schedule_notification_structured(
            [
                {
                    "notifications": {
                        "email_notifications": {
                            "on_success": ["a@x.com", "a@x.com", "b@x.com"],
                            "on_failure": ["f@x.com"],
                            "on_start": ["s@x.com"],
                        }
                    }
                }
            ]
        )
        assert result["on_success"] == ["a@x.com", "b@x.com"]
        assert result["on_failure"] == ["f@x.com"]
        assert result["on_start"] == ["s@x.com"]


class TestScheduleNotificationDbNormalization:
    """Schedule snapshot normalization keeps on_start (repository helper)."""

    def test_preserves_on_start_sorted_lists(self) -> None:
        from dbrx_api.workflow.db.repository_pipeline import _normalize_schedule_notification_list_for_db

        out = _normalize_schedule_notification_list_for_db(
            {"on_start": ["z@x.com", "a@x.com"], "on_success": ["b@x.com"], "on_failure": []},
        )
        assert isinstance(out, dict)
        assert out["on_start"] == ["a@x.com", "z@x.com"]
        assert out["on_success"] == ["b@x.com"]
        assert out["on_failure"] == []


class TestNotificationListForPipelineDb:
    """Tests for notification_list_for_pipeline_db."""

    def test_dict_preserves_on_start_canonical_keys(self) -> None:
        out = notification_list_for_pipeline_db(
            {"on_start": ["a@x.com"], "on_success": ["b@x.com"], "on_failure": ["c@x.com"]},
        )
        assert out == {
            "on_success": ["b@x.com"],
            "on_failure": ["c@x.com"],
            "on_start": ["a@x.com"],
        }

    def test_list_unchanged(self) -> None:
        assert notification_list_for_pipeline_db(["x@y.com"]) == ["x@y.com"]

    def test_none_returns_none(self) -> None:
        assert notification_list_for_pipeline_db(None) is None


class TestScheduleRequestNotificationsStructured:
    """Tests for schedule_request_notifications_structured."""

    def test_no_emails_empty_channels(self) -> None:
        assert schedule_request_notifications_structured(None, None) == {
            "on_success": [],
            "on_failure": [],
            "on_start": [],
        }
        assert schedule_request_notifications_structured([], ["on_failure"]) == {
            "on_success": [],
            "on_failure": [],
            "on_start": [],
        }

    def test_emails_default_all_channels(self) -> None:
        out = schedule_request_notifications_structured(["a@x.com"], None)
        assert out["on_success"] == ["a@x.com"]
        assert out["on_failure"] == ["a@x.com"]
        assert out["on_start"] == ["a@x.com"]

    def test_emails_subset_channels(self) -> None:
        out = schedule_request_notifications_structured(
            ["a@x.com"],
            ["on_failure", "on_start"],
        )
        assert out["on_success"] == []
        assert out["on_failure"] == ["a@x.com"]
        assert out["on_start"] == ["a@x.com"]

    def test_merge_request_with_pipeline_spec(self) -> None:
        p = {"on_success": ["p@x.com"], "on_failure": ["f@x.com"], "on_start": []}
        r = schedule_request_notifications_structured(["a@x.com"], ["on_start"])
        merged = union_notification_structured(p, r)
        assert merged["on_success"] == ["p@x.com"]
        assert merged["on_failure"] == ["f@x.com"]
        assert merged["on_start"] == ["a@x.com"]


class TestUnionNotificationStructured:
    """Tests for union_notification_structured."""

    def test_empty(self) -> None:
        assert union_notification_structured() == {
            "on_success": [],
            "on_failure": [],
            "on_start": [],
        }

    def test_order_and_case_insensitive_dedupe(self) -> None:
        a = {"on_success": ["A@x.com"], "on_failure": [], "on_start": []}
        b = {"on_success": ["a@x.com", "b@x.com"], "on_failure": ["f@x.com"], "on_start": []}
        out = union_notification_structured(a, b)
        assert out["on_success"] == ["A@x.com", "b@x.com"]
        assert out["on_failure"] == ["f@x.com"]

    def test_ignores_extra_keys(self) -> None:
        out = union_notification_structured({"job_id": 99, "on_success": ["x@y.com"]})
        assert out["on_success"] == ["x@y.com"]
