"""Tests for job deletion when multiple DB rows share the same source_asset (UPDATE removals)."""

from unittest.mock import AsyncMock
from unittest.mock import patch
from uuid import uuid4

import pytest
from dbrx_api.workflow.orchestrator.job_flow import delete_jobs_for_removed_assets


@pytest.mark.asyncio
async def test_phase1_skips_after_phase0_when_target_assets_narrow() -> None:
    """Resolved targets delete one job in Phase 0; Phase 1 must not delete sibling same-source job."""
    sid = uuid4()
    job5_id = uuid4()
    job7_id = uuid4()
    rows = [
        {
            "job_id": job5_id,
            "job_name": "j5",
            "source_asset": "catalog.schema.category_data_3",
            "target_asset": "extcat.extsch.job5_category_data_3",
            "databricks_job_id": "501",
        },
        {
            "job_id": job7_id,
            "job_name": "j7",
            "source_asset": "catalog.schema.category_data_3",
            "target_asset": "extcat.extsch.job7_category_data_3",
            "databricks_job_id": "502",
        },
    ]
    job_repo = AsyncMock()
    job_repo.list_by_share_id = AsyncMock(return_value=rows)

    async def _track_processed(
        workspace_url: str,
        row: dict,
        share_name: str,
        deleted: list,
        job_repo_arg,
        share_ids_being_deleted=None,
        processed_job_ids=None,
        **kwargs,
    ) -> None:
        """Mirror _delete_single_job duplicate tracking so Phase 1 respects processed_job_ids."""
        jid = row.get("job_id")
        if processed_job_ids is not None and jid is not None:
            if jid in processed_job_ids:
                return
            processed_job_ids.add(jid)
        deleted.append(row.get("job_name") or "")

    with patch(
        "dbrx_api.workflow.orchestrator.job_flow._delete_single_job",
        side_effect=_track_processed,
    ) as mock_del:
        await delete_jobs_for_removed_assets(
            workspace_url="https://adb.example.net",
            share_name="MyShare",
            removed_assets=["catalog.schema.category_data_3"],
            target_assets=["extcat.extsch.job5_category_data_3"],
            job_repo=job_repo,
            share_id=sid,
            ext_catalog_name="extcat",
            ext_schema_name="extsch",
        )

    assert mock_del.await_count == 1


@pytest.mark.asyncio
async def test_yaml_narrows_when_multiple_jobs_same_source() -> None:
    """Without target_assets, YAML-derived targets pick a single row among several with same source."""
    sid = uuid4()
    ja = uuid4()
    jb = uuid4()
    rows = [
        {
            "job_id": ja,
            "job_name": "job_a",
            "source_asset": "c.s.table1",
            "target_asset": "ec.es.pref_table1",
            "databricks_job_id": "1",
        },
        {
            "job_id": jb,
            "job_name": "job_b",
            "source_asset": "c.s.table1",
            "target_asset": "ec.es.other_table1",
            "databricks_job_id": "2",
        },
    ]
    job_repo = AsyncMock()
    job_repo.list_by_share_id = AsyncMock(return_value=rows)
    yaml_jobs = [
        {
            "job_name_prefix": "job_a",
            "source_asset": "c.s.table1",
            "scd_type": "full_refresh",
        },
    ]

    async def _track_processed(
        workspace_url: str,
        row: dict,
        share_name: str,
        deleted: list,
        job_repo_arg,
        share_ids_being_deleted=None,
        processed_job_ids=None,
        **kwargs,
    ) -> None:
        jid = row.get("job_id")
        if processed_job_ids is not None and jid is not None:
            if jid in processed_job_ids:
                return
            processed_job_ids.add(jid)
        deleted.append(row.get("job_name") or "")

    with patch(
        "dbrx_api.workflow.orchestrator.job_flow._delete_single_job",
        side_effect=_track_processed,
    ) as mock_del:
        await delete_jobs_for_removed_assets(
            workspace_url="https://adb.example.net",
            share_name="S",
            removed_assets=["c.s.table1"],
            target_assets=None,
            job_repo=job_repo,
            share_id=sid,
            yaml_jobs=yaml_jobs,
            ext_catalog_name="ec",
            ext_schema_name="es",
            prefix_assetname="pref_",
        )

    assert mock_del.await_count == 1
    _call_row = mock_del.await_args_list[0].args[1]
    assert _call_row.get("job_name") == "job_a"


@pytest.mark.asyncio
async def test_ambiguous_same_source_two_yaml_jobs_raises() -> None:
    """Two YAML jobs for same source => different targets; no explicit target_assets => error."""
    sid = uuid4()
    rows = [
        {
            "job_id": uuid4(),
            "job_name": "j1",
            "source_asset": "c.s.t",
            "target_asset": "ec.es.a_t",
            "databricks_job_id": "1",
        },
        {
            "job_id": uuid4(),
            "job_name": "j2",
            "source_asset": "c.s.t",
            "target_asset": "ec.es.b_t",
            "databricks_job_id": "2",
        },
    ]
    job_repo = AsyncMock()
    job_repo.list_by_share_id = AsyncMock(return_value=rows)
    yaml_jobs = [
        {"job_name_prefix": "j1", "source_asset": "c.s.t", "target_asset": "a_t", "scd_type": "full_refresh"},
        {"job_name_prefix": "j2", "source_asset": "c.s.t", "target_asset": "b_t", "scd_type": "full_refresh"},
    ]

    with pytest.raises(ValueError, match="Cannot remove source asset"):
        await delete_jobs_for_removed_assets(
            workspace_url="https://adb.example.net",
            share_name="S",
            removed_assets=["c.s.t"],
            target_assets=None,
            job_repo=job_repo,
            share_id=sid,
            yaml_jobs=yaml_jobs,
            ext_catalog_name="ec",
            ext_schema_name="es",
        )
