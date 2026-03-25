"""Pipeline deletion when multiple DB rows share the same source_table (UPDATE removals)."""

from unittest.mock import AsyncMock
from unittest.mock import patch

import pytest

from dbrx_api.workflow.orchestrator.pipeline_flow import delete_pipelines_for_removed_assets


@pytest.mark.asyncio
async def test_phase1_skips_after_phase0_when_target_assets_narrow() -> None:
    """Phase 0 deletes by target_table; Phase 1 must not delete sibling same-source pipeline."""
    rows = [
        {
            "pipeline_id": "pid-a",
            "pipeline_name": "pipe_a",
            "databricks_pipeline_id": "dbrx-a",
            "source_table": "catalog.schema.table1",
            "target_table": "extcat.extsch.tgt_a",
        },
        {
            "pipeline_id": "pid-b",
            "pipeline_name": "pipe_b",
            "databricks_pipeline_id": "dbrx-b",
            "source_table": "catalog.schema.table1",
            "target_table": "extcat.extsch.tgt_b",
        },
    ]
    pipeline_repo = AsyncMock()
    pipeline_repo.list_by_share_name = AsyncMock(return_value=rows)

    with patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow._delete_single_pipeline",
        new_callable=AsyncMock,
    ) as mock_del:
        await delete_pipelines_for_removed_assets(
            workspace_url="https://adb.example.net",
            share_name="S",
            removed_assets=["catalog.schema.table1"],
            pipeline_repo=pipeline_repo,
            target_assets=["extcat.extsch.tgt_a"],
        )

    assert mock_del.await_count == 1


@pytest.mark.asyncio
async def test_yaml_narrows_when_multiple_pipelines_same_source() -> None:
    """Without target_assets, YAML pipelines narrow to one row."""
    rows = [
        {
            "pipeline_id": "pid-a",
            "pipeline_name": "pipe_a",
            "databricks_pipeline_id": "dbrx-a",
            "source_table": "c.s.t",
            "target_table": "ec.es.tbl_a",
        },
        {
            "pipeline_id": "pid-b",
            "pipeline_name": "pipe_b",
            "databricks_pipeline_id": "dbrx-b",
            "source_table": "c.s.t",
            "target_table": "ec.es.tbl_b",
        },
    ]
    pipeline_repo = AsyncMock()
    pipeline_repo.list_by_share_name = AsyncMock(return_value=rows)
    yaml_pl = [{"name_prefix": "pfx", "source_asset": "c.s.t", "target_asset": "tbl_a", "scd_type": "2"}]

    with patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow._delete_single_pipeline",
        new_callable=AsyncMock,
    ) as mock_del:
        await delete_pipelines_for_removed_assets(
            workspace_url="https://adb.example.net",
            share_name="S",
            removed_assets=["c.s.t"],
            pipeline_repo=pipeline_repo,
            target_assets=None,
            yaml_pipelines=yaml_pl,
            ext_catalog_name="ec",
            ext_schema_name="es",
        )

    assert mock_del.await_count == 1
    assert mock_del.await_args[0][2] == "pipe_a"


@pytest.mark.asyncio
async def test_ambiguous_two_yaml_pipelines_same_source_raises() -> None:
    """Two YAML pipelines for the same source and different targets stay ambiguous without explicit targets."""
    rows = [
        {
            "pipeline_id": "pid-a",
            "pipeline_name": "pipe_a",
            "databricks_pipeline_id": "dbrx-a",
            "source_table": "c.s.t",
            "target_table": "ec.es.a",
        },
        {
            "pipeline_id": "pid-b",
            "pipeline_name": "pipe_b",
            "databricks_pipeline_id": "dbrx-b",
            "source_table": "c.s.t",
            "target_table": "ec.es.b",
        },
    ]
    pipeline_repo = AsyncMock()
    pipeline_repo.list_by_share_name = AsyncMock(return_value=rows)
    yaml_pl = [
        {"name_prefix": "p1", "source_asset": "c.s.t", "target_asset": "a", "scd_type": "2"},
        {"name_prefix": "p2", "source_asset": "c.s.t", "target_asset": "b", "scd_type": "2"},
    ]

    with patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow._delete_single_pipeline",
        new_callable=AsyncMock,
    ):
        with pytest.raises(ValueError, match="Cannot remove source asset"):
            await delete_pipelines_for_removed_assets(
                workspace_url="https://adb.example.net",
                share_name="S",
                removed_assets=["c.s.t"],
                pipeline_repo=pipeline_repo,
                target_assets=None,
                yaml_pipelines=yaml_pl,
                ext_catalog_name="ec",
                ext_schema_name="es",
            )
