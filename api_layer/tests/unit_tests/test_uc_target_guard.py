"""Tests for uc_target_guard — UC target drop gating across pipelines and jobs."""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from dbrx_api.workflow.orchestrator.uc_target_guard import UcTargetDeleteRunContext
from dbrx_api.workflow.orchestrator.uc_target_guard import normalize_uc_target_fqn
from dbrx_api.workflow.orchestrator.uc_target_guard import should_delete_uc_target_in_databricks


def test_normalize_uc_target_fqn_strips() -> None:
    assert normalize_uc_target_fqn("  a.b.c  ") == "a.b.c"


@pytest.mark.asyncio
async def test_should_delete_true_when_only_excluded_pipeline() -> None:
    pid = uuid4()
    pipe_repo = MagicMock()
    pipe_repo.list_by_target_table = AsyncMock(
        return_value=[
            {
                "pipeline_id": pid,
                "databricks_pipeline_id": "dbrx-p1",
            }
        ]
    )
    job_repo = MagicMock()
    job_repo.list_by_target_asset = AsyncMock(return_value=[])

    ok = await should_delete_uc_target_in_databricks(
        pipe_repo,
        job_repo,
        "cat.sch.tbl",
        exclude_pipeline_id=pid,
        exclude_job_id=None,
        deleted_databricks_pipeline_ids=set(),
        deleted_databricks_job_ids=set(),
    )
    assert ok is True


@pytest.mark.asyncio
async def test_should_delete_false_when_other_pipeline_row() -> None:
    pid_a = uuid4()
    pid_b = uuid4()
    pipe_repo = MagicMock()
    pipe_repo.list_by_target_table = AsyncMock(
        return_value=[
            {"pipeline_id": pid_a, "databricks_pipeline_id": "p1"},
            {"pipeline_id": pid_b, "databricks_pipeline_id": "p2"},
        ]
    )
    job_repo = MagicMock()
    job_repo.list_by_target_asset = AsyncMock(return_value=[])

    ok = await should_delete_uc_target_in_databricks(
        pipe_repo,
        job_repo,
        "cat.sch.tbl",
        exclude_pipeline_id=pid_a,
        exclude_job_id=None,
        deleted_databricks_pipeline_ids=set(),
        deleted_databricks_job_ids=set(),
    )
    assert ok is False


@pytest.mark.asyncio
async def test_should_delete_true_when_other_pipeline_already_removed_this_run() -> None:
    pid_a = uuid4()
    pid_b = uuid4()
    pipe_repo = MagicMock()
    pipe_repo.list_by_target_table = AsyncMock(
        return_value=[
            {"pipeline_id": pid_a, "databricks_pipeline_id": "p1"},
            {"pipeline_id": pid_b, "databricks_pipeline_id": "p2"},
        ]
    )
    job_repo = MagicMock()
    job_repo.list_by_target_asset = AsyncMock(return_value=[])

    ok = await should_delete_uc_target_in_databricks(
        pipe_repo,
        job_repo,
        "cat.sch.tbl",
        exclude_pipeline_id=pid_a,
        exclude_job_id=None,
        deleted_databricks_pipeline_ids={"p2"},
        deleted_databricks_job_ids=set(),
    )
    assert ok is True


@pytest.mark.asyncio
async def test_should_delete_false_when_job_targets_same_fqn() -> None:
    pid = uuid4()
    jid = uuid4()
    pipe_repo = MagicMock()
    pipe_repo.list_by_target_table = AsyncMock(return_value=[{"pipeline_id": pid, "databricks_pipeline_id": "p1"}])
    job_repo = MagicMock()
    job_repo.list_by_target_asset = AsyncMock(return_value=[{"job_id": jid, "databricks_job_id": "999"}])

    ok = await should_delete_uc_target_in_databricks(
        pipe_repo,
        job_repo,
        "cat.sch.tbl",
        exclude_pipeline_id=pid,
        exclude_job_id=None,
        deleted_databricks_pipeline_ids=set(),
        deleted_databricks_job_ids=set(),
    )
    assert ok is False


def test_uc_target_delete_run_context_dataclass() -> None:
    pr = MagicMock()
    jr = MagicMock()
    ctx = UcTargetDeleteRunContext(
        pipeline_repo=pr,
        job_repo=jr,
        deleted_databricks_pipeline_ids=set(),
        deleted_databricks_job_ids=set(),
    )
    ctx.deleted_databricks_job_ids.add("1")
    assert "1" in ctx.deleted_databricks_job_ids
