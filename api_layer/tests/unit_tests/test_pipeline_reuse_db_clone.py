"""Tests for reuse:true DB row clone from sibling + hybrid schedule overlay."""

import json
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid4

import pytest

from dbrx_api.workflow.db.repository_pipeline import PipelineRepository
from dbrx_api.workflow.orchestrator.pipeline_flow import _parse_notification_list_from_db_row
from dbrx_api.workflow.orchestrator.pipeline_flow import _reuse_db_entry_from_sibling_row
from dbrx_api.workflow.orchestrator.pipeline_flow import _reuse_tags_hybrid_merge


class TestParseNotificationListFromDbRow:
    """notification_list JSON shapes from deltashare.pipelines."""

    def test_legacy_list_becomes_structured_channels(self):
        """Flat email list expands to on_success/on_failure/on_start."""
        raw = json.dumps(["a@x.com", "b@x.com"])
        out = _parse_notification_list_from_db_row(raw)
        assert out["on_success"] == ["a@x.com", "b@x.com"]
        assert out["on_failure"] == ["a@x.com", "b@x.com"]
        assert out["on_start"] == ["a@x.com", "b@x.com"]

    def test_structured_dict_round_trip(self):
        """Structured dict passes through with same keys."""
        raw = {"on_success": ["s@x.com"], "on_failure": ["f@x.com"], "on_start": []}
        out = _parse_notification_list_from_db_row(raw)
        assert out["on_success"] == ["s@x.com"]
        assert out["on_failure"] == ["f@x.com"]
        assert out["on_start"] == []


class TestReuseTagsHybridMerge:
    """Order: GET merge, sibling template, schedule job tags (last wins)."""

    def test_schedule_tag_overrides_sibling_and_get(self):
        """Job schedule tag key beats sibling and pipeline GET."""
        existing = MagicMock()
        existing.spec = MagicMock()
        existing.spec.tags = {"k1": "spec"}
        existing.spec.clusters = []
        schedules = [{"tags": {"k1": "job"}}]
        out = _reuse_tags_hybrid_merge(existing, schedules, {"k1": "sibling", "k2": "only_sib"})
        assert out["k1"] == "job"
        assert out["k2"] == "only_sib"


class TestReuseDbEntryFromSiblingRow:
    """Sibling row fields + live job id / cron / timezone overlay."""

    @staticmethod
    def _make_existing(continuous: bool = False, serverless: bool = True):
        """Minimal Databricks GET-like object for reuse helper tests."""
        spec = MagicMock()
        spec.catalog = "ext_c"
        spec.target = "ext_s"
        spec.serverless = serverless
        spec.continuous = continuous
        spec.notifications = None
        existing = MagicMock()
        existing.spec = spec
        return existing

    def test_live_schedule_overwrites_job_id_and_cron(self):
        """Live list_schedules wins for job id, cron, timezone; sibling keeps notifications."""
        tid = uuid4()
        template = {
            "source_table": "c.s.src",
            "target_table": "ext_c.ext_s.tgt",
            "scd_type": "2",
            "key_columns": "id",
            "schedule_type": "CRON",
            "cron_expression": "OLD",
            "cron_timezone": "OldTZ",
            "databricks_job_id": "job-old",
            "notification_list": json.dumps({"on_failure": ["old@x.com"], "on_success": [], "on_start": []}),
            "tags": json.dumps({"env": "dev"}),
            "cluster_config": json.dumps({"node_type_id": "Standard_DS3_v2"}),
            "serverless": False,
            "pre_continuous_serverless": True,
            "pre_continuous_cluster_config": json.dumps({"node_type_id": "backup"}),
        }
        schedules = [
            {
                "job_id": "job-live",
                "cron_schedule": {"cron_expression": "0 0 * * *", "timezone": "America/Chicago"},
                "tags": {"env": "prod"},
            }
        ]
        entry = _reuse_db_entry_from_sibling_row(
            template_row=template,
            reuse_pipeline_id=tid,
            share_name="share_b",
            pipeline_name="pipe_one",
            databricks_pipeline_id="dlt-999",
            existing=self._make_existing(continuous=False, serverless=True),
            schedules=schedules,
            ext_catalog="ext_c",
            ext_schema="ext_s",
            fallback_source_table="",
            fallback_target_table="",
        )
        assert entry["databricks_job_id"] == "job-live"
        assert entry["cron_expression"] == "0 0 * * *"
        assert entry["timezone"] == "America/Chicago"
        assert entry["notification_emails"]["on_failure"] == ["old@x.com"]
        assert entry["tags"]["env"] == "prod"
        assert entry["cluster_config"]["node_type_id"] == "Standard_DS3_v2"
        assert entry["pre_continuous_serverless"] is True
        assert entry["pre_continuous_cluster_config"]["node_type_id"] == "backup"

    def test_continuous_sets_schedule_type(self):
        """When spec.continuous, schedule_type is CONTINUOUS."""
        tid = uuid4()
        template = {
            "source_table": "c.s.a",
            "target_table": "c.s.b",
            "scd_type": "1",
            "key_columns": "k",
            "schedule_type": "CRON",
            "notification_list": "{}",
            "tags": "{}",
            "serverless": True,
        }
        entry = _reuse_db_entry_from_sibling_row(
            template_row=template,
            reuse_pipeline_id=tid,
            share_name="s",
            pipeline_name="p",
            databricks_pipeline_id="x",
            existing=self._make_existing(continuous=True),
            schedules=[],
            ext_catalog="ec",
            ext_schema="es",
            fallback_source_table="c.s.a",
            fallback_target_table="c.s.b",
        )
        assert entry["schedule_type"] == "CONTINUOUS"
        assert entry["continuous"] is True

    def test_paused_preserved_when_no_cron_from_live(self):
        """Sibling PAUSED kept when live has no cron and pipeline is not continuous."""
        tid = uuid4()
        template = {
            "source_table": "c.s.a",
            "target_table": "c.s.b",
            "scd_type": "2",
            "key_columns": "",
            "schedule_type": "PAUSED",
            "notification_list": "{}",
            "tags": "{}",
            "serverless": True,
        }
        entry = _reuse_db_entry_from_sibling_row(
            template_row=template,
            reuse_pipeline_id=tid,
            share_name="s",
            pipeline_name="p",
            databricks_pipeline_id="x",
            existing=self._make_existing(continuous=False),
            schedules=[],
            ext_catalog="ec",
            ext_schema="es",
            fallback_source_table="c.s.a",
            fallback_target_table="c.s.b",
        )
        assert entry["schedule_type"] == "PAUSED"


@pytest.mark.asyncio
async def test_create_from_config_passes_pre_continuous_when_no_current_row() -> None:
    """Cross-share reuse: new pipeline_id + kwargs populates pre_continuous columns."""
    repo = PipelineRepository(MagicMock())
    pid = uuid4()
    share_id = uuid4()
    pack_id = uuid4()
    mock_cu = AsyncMock(return_value=uuid4())
    with patch.object(repo, "list_by_pipeline_name", new_callable=AsyncMock, return_value=[]):
        with patch.object(repo, "get_current", new_callable=AsyncMock, return_value=None):
            with patch.object(repo, "create_or_update", mock_cu):
                await repo.create_from_config(
                    pipeline_id=pid,
                    share_id=share_id,
                    share_pack_id=pack_id,
                    pipeline_name="pipe_z",
                    databricks_pipeline_id="dbrx-z",
                    source_table="c.s.s",
                    target_table="c.s.t",
                    pre_continuous_serverless=False,
                    pre_continuous_cluster_config={"node_type_id": "i2.xlarge"},
                )

    passed_fields = mock_cu.call_args[0][1]
    assert passed_fields["pre_continuous_serverless"] is False
    assert passed_fields["pre_continuous_cluster_config"] == {"node_type_id": "i2.xlarge"}
