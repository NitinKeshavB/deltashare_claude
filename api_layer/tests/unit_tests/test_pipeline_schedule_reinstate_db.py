"""Schedule reinstate: DB seeds tags/notifications when YAML omits keys (pipeline_flow)."""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest


def _existing_pipeline(serverless: bool = True):
    spec = MagicMock()
    spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
    spec.catalog = "cat"
    spec.target = "sch"
    spec.libraries = []
    spec.continuous = False
    spec.serverless = serverless
    spec.notifications = None
    spec.clusters = []
    spec.tags = {}
    pl = MagicMock()
    pl.spec = spec
    return pl


@pytest.mark.asyncio
async def test_create_schedule_merges_db_emails_when_notification_omitted():
    """Omitting 'notification' merges workflow DB emails into schedule create list."""
    mock_repo = MagicMock()

    with (
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name",
            return_value=_existing_pipeline(),
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules",
            return_value=[],
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_tags",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications",
            return_value={},
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow._recover_notifications_from_db",
            new_callable=AsyncMock,
            return_value=["fromdb@jll.com"],
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline",
            return_value=MagicMock(),
        ) as mock_create,
    ):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-seed",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
            pipeline_repo=mock_repo,
        )

    mock_create.assert_called_once()
    kwargs = mock_create.call_args[1]
    assert "fromdb@jll.com" in kwargs.get("email_notifications", [])


@pytest.mark.asyncio
async def test_create_schedule_skips_db_merge_when_notification_explicit_empty():
    """Explicit notification: [] must not merge DB emails (intentional clear)."""
    mock_repo = MagicMock()

    with (
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name",
            return_value=_existing_pipeline(),
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules",
            return_value=[],
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_tags",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications",
            return_value={},
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow._recover_notifications_from_db",
            new_callable=AsyncMock,
            return_value=["fromdb@jll.com"],
        ) as mock_recover,
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline",
            return_value=MagicMock(),
        ) as mock_create,
    ):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-empty-notif",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
                "notification": [],
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
            pipeline_repo=mock_repo,
        )

    mock_recover.assert_not_called()
    kwargs = mock_create.call_args[1]
    assert kwargs.get("email_notifications") == []


@pytest.mark.asyncio
async def test_explicit_tags_merge_onto_pipeline_tags_for_schedule_create():
    """tags in YAML merge onto live/DB pipeline tags for new schedule job."""
    existing = _existing_pipeline()
    existing.spec.tags = {"env": "dev", "keep": "yes"}

    with (
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name",
            return_value=existing,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules",
            return_value=[],
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_tags",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications",
            return_value={},
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow._recover_notifications_from_db",
            new_callable=AsyncMock,
            return_value=[],
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline",
            return_value=MagicMock(),
        ) as mock_create,
    ):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-tags",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
                "tags": {"env": "prd"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
            pipeline_repo=MagicMock(),
        )

    tags_arg = mock_create.call_args[1].get("tags") or {}
    assert tags_arg.get("env") == "prd"
    assert tags_arg.get("keep") == "yes"


@pytest.mark.asyncio
async def test_activation_unpauses_when_cron_in_yaml_and_schedule_was_paused():
    """Paused pipeline schedule + YAML with cron/timezone (no action: pause) calls unpause then CRON DB row."""
    mock_repo = MagicMock()
    _sched_row = {
        "job_id": "job-act",
        "job_name": "p1_schedule",
        "pause_status": "PAUSED",
        "cron_schedule": {"cron_expression": "0 0 2 * * ?", "timezone": "UTC"},
        "tags": {},
        "notifications": {"email_notifications": {}},
    }
    _shared = {"paused": True}

    def _list_sched(*_a, **_kw):
        row = dict(_sched_row)
        row["pause_status"] = "PAUSED" if _shared["paused"] else "UNPAUSED"
        return [row]

    def _pause_side(_url=None, job_id=None, paused=None, **_kw):
        if paused is False:
            _shared["paused"] = False
        return {}

    with (
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name",
            return_value=_existing_pipeline(),
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules",
            side_effect=_list_sched,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.pause_schedule",
            side_effect=_pause_side,
        ) as mock_pause,
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_tags",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications",
            return_value={},
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule",
            return_value=None,
        ),
        patch(
            "dbrx_api.workflow.orchestrator.pipeline_flow._recover_notifications_from_db",
            new_callable=AsyncMock,
            return_value=[],
        ),
    ):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-act",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
            pipeline_repo=mock_repo,
        )

    assert any(getattr(c, "kwargs", {}).get("paused") is False for c in mock_pause.call_args_list)
    assert db_entry["schedule_type"] == "CRON"
    assert db_entry["cron_expression"] == "0 0 2 * * ?"
