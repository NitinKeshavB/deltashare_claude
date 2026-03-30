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
