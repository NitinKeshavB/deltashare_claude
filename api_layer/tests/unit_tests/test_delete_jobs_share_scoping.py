"""Tests for share_id-scoped job removal and share_id resolution (UPDATE strategy)."""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from dbrx_api.workflow.orchestrator.job_flow import delete_jobs_for_removed_assets
from dbrx_api.workflow.orchestrator.provisioning_update import _resolve_share_id_for_job_removal


@pytest.mark.asyncio
async def test_delete_jobs_for_removed_assets_uses_list_by_share_id_when_set() -> None:
    """When share_id is passed, job_repo.list_by_share_id is used (not list_by_share_name)."""
    sid = uuid4()
    job_repo = MagicMock()
    job_repo.list_by_share_id = AsyncMock(return_value=[])
    job_repo.list_by_share_name = AsyncMock(return_value=[])

    await delete_jobs_for_removed_assets(
        workspace_url="https://adb.example.net",
        share_name="MyShare",
        removed_assets=["cat.sch.tbl"],
        target_assets=None,
        job_repo=job_repo,
        share_id=sid,
    )

    job_repo.list_by_share_id.assert_awaited_once_with(sid)
    job_repo.list_by_share_name.assert_not_called()


@pytest.mark.asyncio
async def test_delete_jobs_for_removed_assets_uses_share_name_when_no_share_id() -> None:
    """Without share_id, list_by_share_name is used."""
    job_repo = MagicMock()
    job_repo.list_by_share_id = AsyncMock()
    job_repo.list_by_share_name = AsyncMock(return_value=[])

    await delete_jobs_for_removed_assets(
        workspace_url="https://adb.example.net",
        share_name="MyShare",
        removed_assets=["cat.sch.tbl"],
        target_assets=None,
        job_repo=job_repo,
    )

    job_repo.list_by_share_name.assert_awaited_once_with("MyShare")
    job_repo.list_by_share_id.assert_not_called()


@pytest.mark.asyncio
async def test_resolve_share_id_prefers_share_pack_match() -> None:
    """Pack-scoped share row wins over name-only fallback."""
    pack_id = uuid4()
    share_a = uuid4()
    share_repo = MagicMock()
    share_repo.list_by_share_pack = AsyncMock(
        return_value=[
            {
                "share_id": share_a,
                "share_name": "Alpha",
                "share_pack_id": pack_id,
            },
        ]
    )
    share_repo.list_by_share_name = AsyncMock()

    out = await _resolve_share_id_for_job_removal(
        share_repo,
        pack_id,
        "Alpha",
        [],
    )
    assert out == share_a
    share_repo.list_by_share_name.assert_not_called()


@pytest.mark.asyncio
async def test_resolve_share_id_falls_back_to_share_db_entries() -> None:
    """New share in the same run may only have share_id on db_entries."""
    pack_id = uuid4()
    sid = uuid4()
    share_repo = MagicMock()
    share_repo.list_by_share_pack = AsyncMock(return_value=[])
    share_repo.list_by_share_name = AsyncMock(return_value=[])

    out = await _resolve_share_id_for_job_removal(
        share_repo,
        pack_id,
        "Beta",
        [{"share_name": "Beta", "share_id": sid, "action": "created"}],
    )
    assert out == sid


@pytest.mark.asyncio
async def test_resolve_share_id_name_fallback_prefers_matching_pack() -> None:
    """Multiple rows by name: prefer share_pack_id == current pack."""
    pack_id = uuid4()
    sid_match = uuid4()
    sid_other = uuid4()
    share_repo = MagicMock()
    share_repo.list_by_share_pack = AsyncMock(return_value=[])
    share_repo.list_by_share_name = AsyncMock(
        return_value=[
            {"share_id": sid_other, "share_name": "Gamma", "share_pack_id": None},
            {"share_id": sid_match, "share_name": "Gamma", "share_pack_id": pack_id},
        ]
    )

    out = await _resolve_share_id_for_job_removal(share_repo, pack_id, "Gamma", [])
    assert out == sid_match
