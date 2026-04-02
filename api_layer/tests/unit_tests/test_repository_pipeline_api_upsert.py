"""Unit tests for PipelineRepository.create_or_upsert_from_api carry-forward."""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid4

import pytest
from dbrx_api.workflow.db.repository_pipeline import PipelineRepository


@pytest.mark.asyncio
async def test_create_or_upsert_from_api_carries_forward_list_notifications() -> None:
    """When notification_emails is None, list-shaped DB values must not become {}."""
    pool = MagicMock()
    repo = PipelineRepository(pool)
    pid = uuid4()
    prev = {
        "pipeline_id": pid,
        "pipeline_name": "pipe_a",
        "source_table": "cat.sch.src",
        "target_table": "cat.sch.tgt",
        "scd_type": "2",
        "key_columns": "id",
        "schedule_type": "CRON",
        "cron_expression": "0 0 * * *",
        "cron_timezone": "UTC",
        "serverless": False,
        "cluster_config": None,
        "share_pack_id": None,
        "share_id": None,
        "databricks_job_id": None,
        "tags": {"env": "dev"},
        "notification_list": ["zebra@jll.com", "alpha@jll.com"],
    }
    with patch.object(repo, "list_by_pipeline_name", new_callable=AsyncMock, return_value=[prev]):
        mock_cu = AsyncMock(return_value=pid)
        with patch.object(repo, "create_or_update", mock_cu):
            await repo.create_or_upsert_from_api(
                pipeline_name="pipe_a",
                databricks_pipeline_id="dbrx-123",
                notification_emails=None,
                tags=None,
            )
    fields = mock_cu.call_args[0][1]
    assert fields["notification_list"] == ["alpha@jll.com", "zebra@jll.com"]


@pytest.mark.asyncio
async def test_create_or_upsert_from_api_preserves_on_start_in_dict() -> None:
    """Structured payloads persist ``on_start`` alongside success/failure channels."""
    pool = MagicMock()
    repo = PipelineRepository(pool)
    pid = uuid4()
    prev = {
        "pipeline_id": pid,
        "pipeline_name": "pipe_b",
        "source_table": "c.s.src",
        "target_table": "c.s.tgt",
        "scd_type": "2",
        "key_columns": "id",
        "schedule_type": "CRON",
        "cron_expression": "",
        "cron_timezone": "UTC",
        "serverless": True,
        "cluster_config": None,
        "share_pack_id": None,
        "share_id": None,
        "databricks_job_id": "",
        "tags": {},
        "notification_list": {},
    }
    with patch.object(repo, "list_by_pipeline_name", new_callable=AsyncMock, return_value=[prev]):
        mock_cu = AsyncMock(return_value=pid)
        with patch.object(repo, "create_or_update", mock_cu):
            await repo.create_or_upsert_from_api(
                pipeline_name="pipe_b",
                databricks_pipeline_id="dbrx-9",
                notification_emails={
                    "on_start": ["only-start@x.com"],
                    "on_success": ["ok@x.com"],
                    "on_failure": ["bad@x.com"],
                },
            )
    fields = mock_cu.call_args[0][1]
    stored = fields["notification_list"]
    assert isinstance(stored, dict)
    assert stored["on_start"] == ["only-start@x.com"]
    assert stored["on_success"] == ["ok@x.com"]
    assert stored["on_failure"] == ["bad@x.com"]


@pytest.mark.asyncio
async def test_create_from_config_preserves_on_start() -> None:
    """Share-pack create path persists ``on_start`` on ``notification_list`` when provided."""
    pool = MagicMock()
    repo = PipelineRepository(pool)
    pid = uuid4()
    share_id = uuid4()
    share_pack_id = uuid4()
    with patch.object(repo, "list_by_pipeline_name", new_callable=AsyncMock, return_value=[]):
        mock_cu = AsyncMock(return_value=pid)
        with patch.object(repo, "get_current", new_callable=AsyncMock, return_value=None):
            with patch.object(repo, "create_or_update", mock_cu):
                await repo.create_from_config(
                    pipeline_id=pid,
                    share_id=share_id,
                    share_pack_id=share_pack_id,
                    pipeline_name="p_cfg",
                    databricks_pipeline_id="d-cfg",
                    source_table="c.s.src",
                    target_table="c.s.tgt",
                    notification_emails={
                        "on_start": ["st@x.com"],
                        "on_success": ["ok@x.com"],
                        "on_failure": ["bad@x.com"],
                    },
                )
    fields = mock_cu.call_args[0][1]
    _nl = fields["notification_list"]
    assert isinstance(_nl, dict)
    assert _nl.get("on_start") == ["st@x.com"]


@pytest.mark.asyncio
async def test_is_share_pack_managed_false_when_no_rows() -> None:
    pool = MagicMock()
    repo = PipelineRepository(pool)
    with patch.object(repo, "list_by_pipeline_name", new_callable=AsyncMock, return_value=[]):
        assert await repo.is_share_pack_managed("any", "id-1") is False


@pytest.mark.asyncio
async def test_is_share_pack_managed_matches_databricks_pipeline_id() -> None:
    pool = MagicMock()
    repo = PipelineRepository(pool)
    rows = [
        {"databricks_pipeline_id": "other", "share_pack_id": uuid4()},
        {"databricks_pipeline_id": "ws-1", "share_pack_id": None},
    ]
    with patch.object(repo, "list_by_pipeline_name", new_callable=AsyncMock, return_value=rows):
        assert await repo.is_share_pack_managed("p", "ws-1") is False
        assert await repo.is_share_pack_managed("p", "other") is True


@pytest.mark.asyncio
async def test_is_share_pack_managed_falls_back_to_first_row() -> None:
    pool = MagicMock()
    repo = PipelineRepository(pool)
    rows = [
        {"databricks_pipeline_id": "a", "share_pack_id": uuid4()},
    ]
    with patch.object(repo, "list_by_pipeline_name", new_callable=AsyncMock, return_value=rows):
        assert await repo.is_share_pack_managed("p", "no-such-id") is True
