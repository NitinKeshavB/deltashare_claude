"""Tests for job load-strategy upgrade: merged notifications and schedule for versioned jobs."""

from unittest.mock import patch

import pytest
from dbrx_api.workflow.orchestrator.job_flow import JOB_SCHEDULE_PAUSE_YAML_NOTICE
from dbrx_api.workflow.orchestrator.job_flow import _merge_notifications_for_versioned_job
from dbrx_api.workflow.orchestrator.job_flow import ensure_jobs


def test_merge_notifications_appends_and_preserves_channels() -> None:
    """DB recipients stay; flat list appends per notification_type; three keys exist."""
    db = {"on_success": ["a@x.com"], "on_failure": ["b@x.com"]}
    out = _merge_notifications_for_versioned_job(
        db,
        ["c@x.com"],
        ["failure", "success"],
        None,
        None,
    )
    assert "on_start" in out and out["on_start"] == []
    assert "c@x.com" in out["on_success"]
    assert "a@x.com" in out["on_success"]
    assert "b@x.com" in out["on_failure"]
    assert "c@x.com" in out["on_failure"]


def test_merge_notifications_notification_to_add_and_remove() -> None:
    """notification_to_add and notification_to_remove combine with DB lists."""
    db = {"on_success": ["keep@x.com", "drop@x.com"], "on_failure": []}
    out = _merge_notifications_for_versioned_job(
        db,
        [],
        ["success"],
        {"on_success": ["new@x.com"]},
        {"on_success": ["drop@x.com"]},
    )
    assert "drop@x.com" not in out["on_success"]
    assert "keep@x.com" in out["on_success"]
    assert "new@x.com" in out["on_success"]


def test_merge_notifications_remove_cleaves_empty_list() -> None:
    """After remove, channel is an explicit empty list."""
    out = _merge_notifications_for_versioned_job(
        {"on_success": ["only@x.com"]},
        [],
        ["success"],
        None,
        {"on_success": ["only@x.com"]},
    )
    assert out["on_success"] == []


@pytest.mark.asyncio
async def test_ensure_jobs_upgrade_calls_pause_after_create_when_yaml_action() -> None:
    """With schedule.action pause, create uses DB cron then pause_schedule; DB PAUSED."""
    rollback: list = []
    db_entries: list = []

    class _FakeJobRepo:
        async def list_by_share_name(self, _share_name: str, include_deleted: bool = False):
            return []

        async def list_by_source_asset(self, source_asset: str):
            return [
                {
                    "job_id": "00000000-0000-0000-0000-000000000001",
                    "job_name": "sync",
                    "databricks_job_id": "111",
                    "source_asset": "c.s.orders",
                    "target_asset": "ext.ext.p_orders",
                    "load_strategy": "full_refresh",
                    "key_columns": "",
                    "watermark_column": "",
                    "cron_expression": "0 0 7 * * ?",
                    "cron_timezone": "America/New_York",
                    "serverless": True,
                    "cluster_config": None,
                    "tags": {},
                    "notification_list": {},
                    "share_id": None,
                }
            ]

        async def list_by_databricks_job_id(self, _dbrx_id: str, include_deleted: bool = False):
            return []

        async def list_by_job_name_pattern(self, _pattern: str, include_deleted: bool = True):
            return [{"job_name": "sync"}]

    share_cfg = {
        "name": "S1",
        "delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext", "prefix_assetname": "p"},
        "jobs": [
            {
                "job_name_prefix": "sync",
                "source_asset": "c.s.orders",
                "scd_type": "1",
                "key_columns": "id",
                "watermark_column": "ts",
                "schedule": {"action": "pause"},
            }
        ],
    }

    with (
        patch(
            "dbrx_api.workflow.orchestrator.job_flow._create_databricks_job",
            return_value={"job_id": 999},
        ) as mock_create,
        patch(
            "dbrx_api.jobs.dbrx_schedule.pause_schedule",
            return_value={"ok": True},
        ) as mock_pause,
    ):
        warnings, errors = await ensure_jobs(
            workspace_url="https://adb-1.azuredatabricks.net",
            shares_config=[share_cfg],
            rollback_list=rollback,
            db_entries=db_entries,
            job_repo=_FakeJobRepo(),
        )

    assert not errors
    assert db_entries
    entry = db_entries[0]
    assert entry["action"] == "upgrade_new"
    assert entry["schedule_type"] == "PAUSED"
    assert entry["cron_expression"] == "0 0 7 * * ?"
    assert entry["cron_timezone"] == "America/New_York"
    mock_create.assert_called_once()
    sched = mock_create.call_args[0][7]
    assert sched is not None
    assert sched["cron_expression"] == "0 0 7 * * ?"
    mock_pause.assert_called_once()
    assert any(JOB_SCHEDULE_PAUSE_YAML_NOTICE in w for w in warnings)


@pytest.mark.asyncio
async def test_ensure_jobs_upgrade_uses_yaml_cron_when_provided() -> None:
    """YAML cron/timezone override DB values on the versioned job create + entry."""
    rollback: list = []
    db_entries: list = []

    class _FakeJobRepo:
        async def list_by_share_name(self, _share_name: str, include_deleted: bool = False):
            return []

        async def list_by_source_asset(self, source_asset: str):
            return [
                {
                    "job_id": "00000000-0000-0000-0000-000000000001",
                    "job_name": "sync",
                    "databricks_job_id": "111",
                    "source_asset": "c.s.orders",
                    "target_asset": "ext.ext.p_orders",
                    "load_strategy": "full_refresh",
                    "key_columns": "",
                    "watermark_column": "",
                    "cron_expression": "0 0 7 * * ?",
                    "cron_timezone": "UTC",
                    "serverless": True,
                    "cluster_config": None,
                    "tags": {},
                    "notification_list": {},
                    "share_id": None,
                }
            ]

        async def list_by_databricks_job_id(self, _dbrx_id: str, include_deleted: bool = False):
            return []

        async def list_by_job_name_pattern(self, _pattern: str, include_deleted: bool = True):
            return [{"job_name": "sync"}]

    share_cfg = {
        "name": "S1",
        "delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext", "prefix_assetname": "p"},
        "jobs": [
            {
                "job_name_prefix": "sync",
                "source_asset": "c.s.orders",
                "scd_type": "1",
                "key_columns": "id",
                "watermark_column": "ts",
                "schedule": {"cron": "0 30 12 * * ?", "timezone": "Europe/London"},
            }
        ],
    }

    with patch(
        "dbrx_api.workflow.orchestrator.job_flow._create_databricks_job",
        return_value={"job_id": 888},
    ) as mock_create:
        warnings, errors = await ensure_jobs(
            workspace_url="https://adb-1.azuredatabricks.net",
            shares_config=[share_cfg],
            rollback_list=rollback,
            db_entries=db_entries,
            job_repo=_FakeJobRepo(),
        )

    assert not errors
    sched = mock_create.call_args[0][7]
    assert sched["cron_expression"] == "0 30 12 * * ?"
    assert sched["time_zone"] == "Europe/London"
    assert db_entries[0]["cron_expression"] == "0 30 12 * * ?"
    assert db_entries[0]["cron_timezone"] == "Europe/London"
    assert db_entries[0]["schedule_type"] == "CRON"


@pytest.mark.asyncio
async def test_ensure_jobs_new_job_without_schedule_sets_no_schedule() -> None:
    """Brand-new job with no cron/timezone in YAML persists schedule_type NO_SCHEDULE."""
    rollback: list = []
    db_entries: list = []

    class _EmptyJobRepo:
        async def list_by_share_name(self, _share_name: str, include_deleted: bool = False):
            return []

        async def list_by_source_asset(self, _source_asset: str):
            return []

        async def list_by_databricks_job_id(self, _dbrx_id: str, include_deleted: bool = False):
            return []

        async def list_by_job_name_pattern(self, _pattern: str, include_deleted: bool = True):
            return []

    share_cfg = {
        "name": "S1",
        "delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext", "prefix_assetname": "p"},
        "jobs": [
            {
                "job_name_prefix": "sync_new",
                "source_asset": "c.s.orders",
                "scd_type": "1",
                "key_columns": "id",
                "watermark_column": "ts",
            }
        ],
    }

    with patch(
        "dbrx_api.workflow.orchestrator.job_flow._create_databricks_job",
        return_value={"job_id": 777},
    ) as mock_create:
        warnings, errors = await ensure_jobs(
            workspace_url="https://adb-1.azuredatabricks.net",
            shares_config=[share_cfg],
            rollback_list=rollback,
            db_entries=db_entries,
            job_repo=_EmptyJobRepo(),
        )

    assert not errors
    assert db_entries
    assert db_entries[0]["action"] == "created"
    assert db_entries[0]["schedule_type"] == "NO_SCHEDULE"
    assert db_entries[0]["cron_expression"] == ""
    mock_create.assert_called_once()
    assert mock_create.call_args[0][7] is None
