"""Share-pack pipeline persistence preserves pre_continuous snapshot (SCD2 insert columns)."""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid4

import pytest

from dbrx_api.workflow.db.repository_pipeline import PipelineRepository


@pytest.mark.asyncio
async def test_upsert_from_config_preserves_pre_continuous_snapshot() -> None:
    repo = PipelineRepository(MagicMock())
    pid = uuid4()
    share_id = uuid4()
    pack_id = uuid4()
    match_row = {
        "pipeline_id": pid,
        "pipeline_name": "pipe_x",
        "share_id": share_id,
        "share_pack_id": pack_id,
    }
    current = {
        "pipeline_id": pid,
        "pre_continuous_serverless": False,
        "pre_continuous_cluster_config": {"node_type_id": "Standard_D4s_v3"},
    }

    mock_cu = AsyncMock(return_value=uuid4())
    with patch.object(repo, "list_by_share_pack", new_callable=AsyncMock, return_value=[match_row]):
        with patch.object(repo, "get_current", new_callable=AsyncMock, return_value=current):
            with patch.object(repo, "create_or_update", mock_cu):
                await repo.upsert_from_config(
                    share_id=share_id,
                    share_pack_id=pack_id,
                    pipeline_name="pipe_x",
                    databricks_pipeline_id="dbrx-1",
                    source_table="c.s.src",
                    target_table="c.s.tgt",
                )

    passed_fields = mock_cu.call_args[0][1]
    assert passed_fields["pre_continuous_serverless"] is False
    assert passed_fields["pre_continuous_cluster_config"] == {"node_type_id": "Standard_D4s_v3"}


@pytest.mark.asyncio
async def test_create_from_config_preserves_pre_continuous_when_row_exists() -> None:
    repo = PipelineRepository(MagicMock())
    pid = uuid4()
    share_id = uuid4()
    pack_id = uuid4()
    existing = [
        {
            "pipeline_id": pid,
            "pipeline_name": "pipe_y",
            "share_id": share_id,
        }
    ]
    current = {
        "pipeline_id": pid,
        "pre_continuous_serverless": True,
        "pre_continuous_cluster_config": None,
    }

    mock_cu = AsyncMock(return_value=uuid4())
    with patch.object(repo, "list_by_pipeline_name", new_callable=AsyncMock, return_value=existing):
        with patch.object(repo, "get_current", new_callable=AsyncMock, return_value=current):
            with patch.object(repo, "create_or_update", mock_cu):
                await repo.create_from_config(
                    pipeline_id=pid,
                    share_id=share_id,
                    share_pack_id=pack_id,
                    pipeline_name="pipe_y",
                    databricks_pipeline_id="dbrx-2",
                    source_table="c.s.a",
                    target_table="c.s.b",
                )

    passed_fields = mock_cu.call_args[0][1]
    assert passed_fields["pre_continuous_serverless"] is True
    assert passed_fields["pre_continuous_cluster_config"] is None


@pytest.mark.asyncio
async def test_upsert_from_config_new_row_omits_snapshot_keys_when_no_current() -> None:
    repo = PipelineRepository(MagicMock())
    share_id = uuid4()
    pack_id = uuid4()
    new_pid = uuid4()

    mock_cu = AsyncMock(return_value=uuid4())
    with patch.object(repo, "list_by_share_pack", new_callable=AsyncMock, return_value=[]):
        with patch.object(repo, "list_by_pipeline_name", new_callable=AsyncMock, return_value=[]):
            with patch("dbrx_api.workflow.db.repository_pipeline.uuid4", return_value=new_pid):
                with patch.object(repo, "get_current", new_callable=AsyncMock, return_value=None):
                    with patch.object(repo, "create_or_update", mock_cu):
                        await repo.upsert_from_config(
                            share_id=share_id,
                            share_pack_id=pack_id,
                            pipeline_name="pipe_new",
                            databricks_pipeline_id="dbrx-3",
                            source_table="c.s.s",
                            target_table="c.s.t",
                        )

    passed_fields = mock_cu.call_args[0][1]
    assert "pre_continuous_serverless" not in passed_fields
    assert "pre_continuous_cluster_config" not in passed_fields
