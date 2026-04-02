"""Tests for share removal preflight (pipeline/job orphan prevention)."""

from __future__ import annotations

from uuid import uuid4

import pytest

from dbrx_api.workflow.orchestrator.removal_verify import verify_share_removal_compute_cleanup


class _FakePipelineRepo:
    """Test double for PipelineRepository.list_by_share_name."""

    def __init__(self, rows: list) -> None:
        self._rows = rows

    async def list_by_share_name(self, share_name: str) -> list:
        return list(self._rows)


class _FakeJobRepo:
    """Test double for JobRepository.list_by_share_name."""

    def __init__(self, rows: list) -> None:
        self._rows = rows

    async def list_by_share_name(self, share_name: str) -> list:
        return list(self._rows)


@pytest.mark.asyncio
async def test_preflight_passes_when_no_backing_rows() -> None:
    """No domain rows: preflight is a no-op."""
    await verify_share_removal_compute_cleanup(
        share_name="s1",
        resolved_target_fqns=["cat.schema.tbl"],
        removed_sources_for_delete=["src.cat.schema.tbl"],
        share_config={"delta_share": {"ext_catalog_name": "c", "ext_schema_name": "s", "prefix_assetname": ""}},
        pipeline_repo=_FakePipelineRepo([]),
        job_repo=_FakeJobRepo([]),
    )


@pytest.mark.asyncio
async def test_preflight_passes_job_matched_by_target() -> None:
    """Phase 0 target match selects the job row."""
    jid = uuid4()
    rows = [
        {
            "job_id": jid,
            "job_name": "j1",
            "source_asset": "bronze.a.b",
            "target_asset": "dltshr_qa.silver.ds2_out",
            "databricks_job_id": "123",
        }
    ]
    await verify_share_removal_compute_cleanup(
        share_name="s1",
        resolved_target_fqns=["dltshr_qa.silver.ds2_out"],
        removed_sources_for_delete=["bronze.a.b"],
        share_config={
            "delta_share": {"ext_catalog_name": "dltshr_qa", "ext_schema_name": "silver", "prefix_assetname": "ds2_"}
        },
        pipeline_repo=None,
        job_repo=_FakeJobRepo(rows),
    )


@pytest.mark.asyncio
async def test_preflight_raises_orphan_pipeline_row_not_selected_by_simulate() -> None:
    """At-risk detects target on share; simulate misses if Phase 0 list lacks that FQN (drift)."""
    from dbrx_api.workflow.orchestrator.removal_verify import _at_risk_pipeline_ids
    from dbrx_api.workflow.orchestrator.removal_verify import _simulate_pipeline_matches

    pid = uuid4()
    db_pipelines = [
        {
            "pipeline_id": pid,
            "pipeline_name": "p1",
            "source_table": "src.a.b",
            "target_table": "cat.schema.real_table",
            "databricks_pipeline_id": "pl-1",
        }
    ]
    r_set = {"cat.schema.real_table"}
    s_set: set[str] = set()
    at_risk = _at_risk_pipeline_ids(db_pipelines, r_set, s_set)
    assert pid in at_risk
    matched = _simulate_pipeline_matches(
        db_pipelines,
        target_list=[],
        removed_sources=[],
        target_norm_set=set(),
        share_name="s1",
        yaml_pipelines=None,
        ext_cat_g="cat",
        ext_sch_g="schema",
    )
    assert pid not in matched


@pytest.mark.asyncio
async def test_preflight_raises_when_schema_job_bulk_without_delete_all() -> None:
    """2-tier schema removal without delete_all must match job_flow bulk guard."""
    jid = uuid4()
    rows = [
        {
            "job_id": jid,
            "job_name": "j1",
            "source_asset": "bronze.raw.tbl",
            "source_schema": "bronze.raw",
            "target_asset": "out.a.b",
            "databricks_job_id": "123",
        }
    ]
    with pytest.raises(ValueError, match="delete_all"):
        await verify_share_removal_compute_cleanup(
            share_name="s1",
            resolved_target_fqns=[],
            removed_sources_for_delete=["bronze.raw"],
            share_config={
                "delete_all": False,
                "delta_share": {"ext_catalog_name": "out", "ext_schema_name": "a", "prefix_assetname": ""},
            },
            pipeline_repo=None,
            job_repo=_FakeJobRepo(rows),
        )


@pytest.mark.asyncio
async def test_preflight_passes_pipeline_matched_by_source() -> None:
    """Pipeline row aligned with resolved target and removed source passes."""
    pid = uuid4()
    rows = [
        {
            "pipeline_id": pid,
            "pipeline_name": "p1",
            "source_table": "dltshr_dev.01_bronze.x",
            "target_table": "dltshr_qa.silver.t1",
            "databricks_pipeline_id": "pl-1",
        }
    ]
    await verify_share_removal_compute_cleanup(
        share_name="s1",
        resolved_target_fqns=["dltshr_qa.silver.t1"],
        removed_sources_for_delete=["dltshr_dev.01_bronze.x"],
        share_config={
            "delta_share": {"ext_catalog_name": "dltshr_qa", "ext_schema_name": "silver", "prefix_assetname": ""},
            "pipelines": [],
        },
        pipeline_repo=_FakePipelineRepo(rows),
        job_repo=_FakeJobRepo([]),
    )


@pytest.mark.asyncio
async def test_preflight_raises_job_orphan_when_target_norm_excludes_db_target() -> None:
    """Source matches removal but job target_asset not in resolved norm set: Step 5.5b would skip row."""
    jid = uuid4()
    rows = [
        {
            "job_id": jid,
            "job_name": "j1",
            "source_asset": "bronze.raw.mytable",
            "target_asset": "dltshr_qa.silver.wrong_target",
            "databricks_job_id": "123",
        }
    ]
    with pytest.raises(ValueError, match="metadata orphan|Step 5.5"):
        await verify_share_removal_compute_cleanup(
            share_name="s1",
            resolved_target_fqns=["dltshr_qa.silver.share_revoked_only"],
            removed_sources_for_delete=["bronze.raw.mytable"],
            share_config={
                "delta_share": {"ext_catalog_name": "dltshr_qa", "ext_schema_name": "silver", "prefix_assetname": ""},
                "jobs": [],
            },
            pipeline_repo=None,
            job_repo=_FakeJobRepo(rows),
        )


@pytest.mark.asyncio
async def test_preflight_raises_two_jobs_same_source_ambiguity() -> None:
    """Mirror delete_jobs narrow: multiple targets for same source without disambiguation fails preflight."""
    jid1, jid2 = uuid4(), uuid4()
    rows = [
        {
            "job_id": jid1,
            "job_name": "j1",
            "source_asset": "src.cat.schema.obj",
            "target_asset": "out.a.t1",
            "databricks_job_id": "1",
        },
        {
            "job_id": jid2,
            "job_name": "j2",
            "source_asset": "src.cat.schema.obj",
            "target_asset": "out.a.t2",
            "databricks_job_id": "2",
        },
    ]
    with pytest.raises(ValueError, match="target_assets_to_remove|disambiguate"):
        await verify_share_removal_compute_cleanup(
            share_name="s1",
            resolved_target_fqns=[],
            removed_sources_for_delete=["src.cat.schema.obj"],
            share_config={"delta_share": {"ext_catalog_name": "out", "ext_schema_name": "a", "prefix_assetname": ""}},
            pipeline_repo=None,
            job_repo=_FakeJobRepo(rows),
        )


@pytest.mark.asyncio
async def test_preflight_raises_when_pipeline_ok_but_job_orphan() -> None:
    """Combined pass: pipeline would delete but job would not (target_norm) — block revoke."""
    pid, jid = uuid4(), uuid4()
    p_rows = [
        {
            "pipeline_id": pid,
            "pipeline_name": "p1",
            "source_table": "src.p.pipe",
            "target_table": "cat.s.shared_tgt",
            "databricks_pipeline_id": "pl-1",
        }
    ]
    j_rows = [
        {
            "job_id": jid,
            "job_name": "j1",
            "source_asset": "src.j.job",
            "target_asset": "cat.s.job_only_tgt",
            "databricks_job_id": "123",
        }
    ]
    with pytest.raises(ValueError, match="Unmatched job|job DB row"):
        await verify_share_removal_compute_cleanup(
            share_name="s1",
            resolved_target_fqns=["cat.s.shared_tgt"],
            removed_sources_for_delete=["src.p.pipe", "src.j.job"],
            share_config={
                "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "s", "prefix_assetname": ""},
                "pipelines": [],
                "jobs": [],
            },
            pipeline_repo=_FakePipelineRepo(p_rows),
            job_repo=_FakeJobRepo(j_rows),
        )
