"""Tests for structured notification migration on schedule removal / continuous switch."""

from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from dbrx_api.jobs.email_notification_types import normalize_email_notification_types
from dbrx_api.workflow.orchestrator.pipeline_flow import _apply_yaml_notification_deltas_to_structured
from dbrx_api.workflow.orchestrator.pipeline_flow import _flatten_structured_notification_emails
from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule


class TestApplyYamlNotificationDeltasToStructured:
    """notification_to_remove must apply per channel (not flatten to empty pipeline update)."""

    def test_remove_on_success_only_keeps_failure_and_start(self):
        merged = {
            "on_success": ["a@jll.com", "b@jll.com"],
            "on_failure": ["a@jll.com", "b@jll.com"],
            "on_start": ["a@jll.com"],
        }
        types = normalize_email_notification_types(["on_start", "on_success", "on_failure"])
        out = _apply_yaml_notification_deltas_to_structured(
            merged,
            notifications_list=[],
            notification_to_add=None,
            notification_to_remove={"on_success": ["a@jll.com", "b@jll.com"]},
            notification_types=types,
        )
        assert out["on_success"] == []
        assert set(out["on_failure"]) == {"a@jll.com", "b@jll.com"}
        assert out["on_start"] == ["a@jll.com"]

    def test_flat_notification_adds_to_configured_types(self):
        base = {"on_success": [], "on_failure": [], "on_start": []}
        types = normalize_email_notification_types(["on_success", "on_failure"])
        out = _apply_yaml_notification_deltas_to_structured(
            base,
            notifications_list=["x@jll.com"],
            notification_to_add=None,
            notification_to_remove=None,
            notification_types=types,
        )
        assert out["on_success"] == ["x@jll.com"]
        assert out["on_failure"] == ["x@jll.com"]
        assert out["on_start"] == []


class TestFlattenStructuredNotificationEmails:
    def test_dedupes_across_channels(self):
        s = {
            "on_success": ["a@x.com"],
            "on_failure": ["a@x.com", "b@x.com"],
            "on_start": [],
        }
        assert _flatten_structured_notification_emails(s) == ["a@x.com", "b@x.com"]


class TestUpdatePipelineScheduleRemovalStructured:
    """Regression: schedule emails migrate to pipeline; per-key remove does not blank SDK payload."""

    @staticmethod
    def _make_spec_with_notifs():
        spec = MagicMock()
        spec.configuration = {
            "pipelines.source_table": "c.s.t",
            "pipelines.keys": "id",
            "pipelines.target_table": "tbl",
        }
        spec.catalog = "ext_cat"
        spec.target = "ext_sch"
        spec.libraries = []
        spec.continuous = False
        spec.serverless = True
        spec.notifications = None
        spec.clusters = []
        spec.tags = {}
        pipeline = MagicMock()
        pipeline.spec = spec
        return pipeline

    @pytest.mark.asyncio
    async def test_continuous_switch_structured_sdk_and_db_payload(self):
        existing = self._make_spec_with_notifs()
        schedule_row = {
            "job_id": 999,
            "notifications": {
                "email_notifications": {
                    "on_start": ["a@jll.com"],
                    "on_success": ["a@jll.com", "b@jll.com"],
                    "on_failure": ["a@jll.com", "b@jll.com"],
                }
            },
            "cron_schedule": {"cron_expression": "0 0 * * * ?", "timezone": "UTC"},
            "tags": {},
        }

        call_update: dict = {}

        def _capture_update(**kwargs):
            call_update.update(kwargs)
            return None

        with (
            patch(
                "dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name",
                return_value=existing,
            ),
            patch(
                "dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules",
                return_value=[schedule_row],
            ),
            patch(
                "dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline",
                return_value=None,
            ),
            patch(
                "dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous",
                return_value=None,
            ),
            patch(
                "dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration",
                side_effect=_capture_update,
            ),
        ):
            db_entry = await _update_pipeline_and_schedule(
                workspace_url="https://ws.test",
                pipeline_name="p1_tbl",
                pipeline_id="pl-databricks-id",
                pipeline_config={
                    "source_asset": "c.s.t",
                    "target_asset": "tbl",
                    "serverless": True,
                    "continuous": True,
                    "scd_type": "2",
                    "key_columns": "id",
                    "notification_to_remove": {"on_success": ["a@jll.com", "b@jll.com"]},
                },
                share_config={"delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"}},
                share_name="s1",
                created_resources={"pipelines": [], "schedules": []},
            )

        sdk_notifs = call_update.get("notifications")
        assert sdk_notifs is not None
        assert len(sdk_notifs) >= 1

        ne = db_entry.get("notification_emails")
        assert isinstance(ne, dict)
        assert ne.get("on_success") in (None, [], ())
        assert ne.get("on_failure"), "failure channel should retain migrated schedule emails"
        assert ne.get("on_start"), "on_start should be kept in DB only (not sent to DLT SDK)"
