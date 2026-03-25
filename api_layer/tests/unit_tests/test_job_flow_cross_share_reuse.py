"""Tests for cross-share job reuse lookup in _prepare_job_specs."""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from dbrx_api.workflow.orchestrator.job_flow import _prepare_job_specs


@pytest.mark.asyncio
async def test_prepare_job_specs_reuse_finds_row_on_other_share() -> None:
    """reuse=true should match a jobs row from another share when share_id is scoped to current share."""
    share_a = uuid4()
    share_b = uuid4()
    other_row = {
        "job_id": uuid4(),
        "share_id": share_a,
        "job_name": "job2",
        "databricks_job_id": "12345",
        "source_asset": "dltshr_dev.01_bronze.jc_citibike_03",
        "target_asset": "dltshr_prod.03_gold.job2full_refresh_jc_citibike_03",
        "job_type": "FULL_REFRESH",
        "load_strategy": "full_refresh",
        "key_columns": "",
        "watermark_column": "",
        "schedule_type": "CRON",
        "cron_expression": "0 0 3 * * ?",
        "cron_timezone": "UTC",
        "serverless": True,
        "cluster_config": None,
        "tags": {},
        "notification_list": {},
        "source_schema": None,
        "initial_run_status": "COMPLETED",
    }
    job_repo = MagicMock()
    job_repo.list_by_source_asset = AsyncMock(return_value=[other_row])

    job_config = {
        "job_name_prefix": "job2",
        "source_asset": "dltshr_dev.01_bronze.jc_citibike_03",
        "target_asset": "job2full_refresh_jc_citibike_03",
        "reuse": True,
    }
    specs, warnings, errors = await _prepare_job_specs(
        workspace_url="https://adb-1.azuredatabricks.net",
        share_name="CMG_share_API",
        job_config=job_config,
        ext_catalog_global="dltshr_prod",
        ext_schema_global="03_gold",
        prefix_assetname="",
        job_repo=job_repo,
        share_id=share_b,
        pipeline_source_assets=set(),
    )
    assert not errors
    assert not warnings
    assert len(specs) == 1
    assert specs[0].get("_skip") is True
    assert specs[0]["_db_entry"]["action"] == "reuse"
    assert specs[0]["_db_entry"]["databricks_job_id"] == "12345"
    job_repo.list_by_source_asset.assert_awaited_once_with("dltshr_dev.01_bronze.jc_citibike_03")


@pytest.mark.asyncio
async def test_prepare_job_specs_non_reuse_still_filters_by_share() -> None:
    """Without reuse, existing job on another share must not be used for upgrade/create resolution."""
    share_a = uuid4()
    share_b = uuid4()
    other_row = {
        "share_id": share_a,
        "job_name": "job2",
        "target_asset": "dltshr_prod.03_gold.job2full_refresh_jc_citibike_03",
        "load_strategy": "full_refresh",
        "key_columns": "",
        "watermark_column": "",
    }
    job_repo = MagicMock()
    job_repo.list_by_source_asset = AsyncMock(return_value=[other_row])

    job_config = {
        "job_name_prefix": "job2",
        "source_asset": "dltshr_dev.01_bronze.jc_citibike_03",
        "target_asset": "job2full_refresh_jc_citibike_03",
        "reuse": False,
        "scd_type": "1",
        "key_columns": "id",
        "watermark_column": "ts",
    }
    specs, warnings, errors = await _prepare_job_specs(
        workspace_url="https://adb-1.azuredatabricks.net",
        share_name="CMG_share_API",
        job_config=job_config,
        ext_catalog_global="dltshr_prod",
        ext_schema_global="03_gold",
        prefix_assetname="",
        job_repo=job_repo,
        share_id=share_b,
        pipeline_source_assets=set(),
    )
    assert not errors
    # No reuse spec — should prepare a new create spec (not _skip reuse)
    assert len(specs) == 1
    assert specs[0].get("_skip") is not True
    assert specs[0].get("job_name") == "job2"


@pytest.mark.asyncio
async def test_prepare_job_specs_reuse_ambiguous_multiple_exact() -> None:
    """Two rows same source + job_name + different targets → explicit ambiguity error."""
    share_a = uuid4()
    share_b = uuid4()
    # Neither target matches YAML-derived FQN for this source/prefix → no disambiguation
    row1 = {
        "share_id": share_a,
        "job_name": "job2",
        "target_asset": "other_cat.other_sch.job2_one",
        "databricks_job_id": "1",
    }
    row2 = {
        "share_id": share_b,
        "job_name": "job2",
        "target_asset": "other_cat.other_sch.job2_two",
        "databricks_job_id": "2",
    }
    job_repo = MagicMock()
    job_repo.list_by_source_asset = AsyncMock(return_value=[row1, row2])

    job_config = {
        "job_name_prefix": "job2",
        "source_asset": "dltshr_dev.01_bronze.jc_citibike_03",
        "target_asset": "job2full_refresh_jc_citibike_03",
        "reuse": True,
    }
    specs, warnings, errors = await _prepare_job_specs(
        workspace_url="https://adb-1.azuredatabricks.net",
        share_name="CMG_share_API",
        job_config=job_config,
        ext_catalog_global="dltshr_prod",
        ext_schema_global="03_gold",
        prefix_assetname="",
        job_repo=job_repo,
        share_id=uuid4(),
        pipeline_source_assets=set(),
    )
    assert not specs
    assert len(errors) == 1
    assert "ambiguous" in errors[0].lower()


@pytest.mark.asyncio
async def test_prepare_job_specs_reuse_disambiguate_by_target() -> None:
    """When two shares have same job_name, YAML-derived target picks the right row."""
    share_a = uuid4()
    share_b = uuid4()
    tgt = "dltshr_prod.03_gold.job2full_refresh_jc_citibike_03"
    row_wrong = {
        "share_id": share_a,
        "job_name": "job2",
        "target_asset": "other_cat.other_sch.other",
        "databricks_job_id": "99",
    }
    row_right = {
        "share_id": share_b,
        "job_name": "job2",
        "target_asset": tgt,
        "databricks_job_id": "100",
    }
    job_repo = MagicMock()
    job_repo.list_by_source_asset = AsyncMock(return_value=[row_wrong, row_right])

    job_config = {
        "job_name_prefix": "job2",
        "source_asset": "dltshr_dev.01_bronze.jc_citibike_03",
        "target_asset": "job2full_refresh_jc_citibike_03",
        "reuse": True,
    }
    specs, _, errors = await _prepare_job_specs(
        workspace_url="https://adb-1.azuredatabricks.net",
        share_name="CMG_share_API",
        job_config=job_config,
        ext_catalog_global="dltshr_prod",
        ext_schema_global="03_gold",
        prefix_assetname="",
        job_repo=job_repo,
        share_id=uuid4(),
        pipeline_source_assets=set(),
    )
    assert not errors
    assert specs[0]["_db_entry"]["databricks_job_id"] == "100"
