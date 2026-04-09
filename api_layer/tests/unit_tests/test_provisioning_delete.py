"""Tests for provisioning_delete.py — DELETE strategy pipeline/share/recipient teardown.

Covers:
    - Pipeline discovery via DB records (share_name subquery, direct share_id, share_pack fallback)
    - Pipeline discovery via Databricks search fallback
    - Cross-share protection (keep Databricks pipeline when another share references it)
    - Batch cross-share protection (all shares being deleted → Databricks deletion proceeds)
    - DB soft-delete queueing and execution
    - known_databricks_pipeline_id shortcut (skip Databricks name search when DB has the ID)
    - Recipient deletion with activation token revocation
    - Full provision_sharepack_delete orchestration
"""

from types import SimpleNamespace
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import UUID
from uuid import uuid4

import pytest
from dbrx_api.workflow.orchestrator.provisioning_delete import _candidates_from_db
from dbrx_api.workflow.orchestrator.provisioning_delete import _delete_explicit_pipeline
from dbrx_api.workflow.orchestrator.provisioning_delete import _delete_implicit_pipelines
from dbrx_api.workflow.orchestrator.provisioning_delete import _load_db_records
from dbrx_api.workflow.orchestrator.provisioning_delete import _persist_soft_deletes
from dbrx_api.workflow.orchestrator.provisioning_delete import _process_share
from dbrx_api.workflow.orchestrator.provisioning_delete import _share_specs_from_config
from dbrx_api.workflow.orchestrator.provisioning_delete import provision_sharepack_delete
from dbrx_api.workflow.orchestrator.uc_target_guard import UcTargetDeleteRunContext

WORKSPACE_URL = "https://adb-test.azuredatabricks.net"
SHARE_PACK_ID = str(uuid4())
SHARE_ID_A = uuid4()
SHARE_ID_B = uuid4()
PIPELINE_ID_1 = uuid4()
PIPELINE_ID_2 = uuid4()
DBRX_PID_1 = "dbrx-pid-001"
DBRX_PID_2 = "dbrx-pid-002"


# ============================================================================
# Helpers
# ============================================================================


def _make_pipeline_repo(
    pipelines_by_name: Optional[Dict[str, List[Dict[str, Any]]]] = None,
    pipelines_by_share_name: Optional[List[Dict[str, Any]]] = None,
    pipelines_by_share_id: Optional[List[Dict[str, Any]]] = None,
    pipelines_by_share_pack: Optional[List[Dict[str, Any]]] = None,
    pipelines_by_dbrx_id: Optional[Dict[str, List[Dict[str, Any]]]] = None,
) -> MagicMock:
    """Build a mock PipelineRepository."""
    repo = MagicMock()
    repo.soft_delete = AsyncMock(return_value=uuid4())

    async def _list_by_pipeline_name(name: str, include_deleted: bool = False) -> list:
        if pipelines_by_name:
            return pipelines_by_name.get(name, [])
        return []

    repo.list_by_pipeline_name = AsyncMock(side_effect=_list_by_pipeline_name)
    repo.list_by_share_name = AsyncMock(return_value=pipelines_by_share_name or [])
    repo.list_by_share_id = AsyncMock(return_value=pipelines_by_share_id or [])
    repo.list_by_share_pack = AsyncMock(return_value=pipelines_by_share_pack or [])

    async def _list_by_dbrx_id(dbrx_id: str, include_deleted: bool = False) -> list:
        if pipelines_by_dbrx_id:
            return pipelines_by_dbrx_id.get(dbrx_id, [])
        return []

    repo.list_by_databricks_pipeline_id = AsyncMock(side_effect=_list_by_dbrx_id)
    return repo


def _make_share_repo(
    shares: Optional[Dict[str, List[Dict[str, Any]]]] = None,
) -> MagicMock:
    """Build a mock ShareRepository."""
    repo = MagicMock()
    repo.soft_delete = AsyncMock(return_value=uuid4())

    async def _list_by_share_name(name: str, include_deleted: bool = False) -> list:
        if shares:
            return shares.get(name, [])
        return []

    repo.list_by_share_name = AsyncMock(side_effect=_list_by_share_name)
    repo.get_current = AsyncMock(return_value=None)
    return repo


def _make_recipient_repo() -> MagicMock:
    """Build a mock RecipientRepository."""
    repo = MagicMock()
    repo.soft_delete = AsyncMock(return_value=uuid4())
    repo.list_by_recipient_name = AsyncMock(return_value=[])
    return repo


def _make_activation_token_repo() -> MagicMock:
    repo = MagicMock()
    repo.mark_revoked = AsyncMock(return_value=uuid4())
    return repo


def _pipe_record(
    pipeline_name: str,
    pipeline_id: UUID,
    share_id: UUID,
    databricks_pipeline_id: str = "",
    share_pack_id: str = SHARE_PACK_ID,
    target_table: str = "",
) -> Dict[str, Any]:
    """Create a mock pipeline DB record."""
    return {
        "pipeline_id": pipeline_id,
        "pipeline_name": pipeline_name,
        "share_id": share_id,
        "databricks_pipeline_id": databricks_pipeline_id,
        "share_pack_id": share_pack_id,
        "source_table": "cat.sch.src_table",
        "target_table": target_table,
        "is_deleted": False,
        "is_current": True,
    }


def _share_record(share_name: str, share_id: UUID, share_pack_id: str = SHARE_PACK_ID) -> Dict[str, Any]:
    """Create a mock share DB record."""
    return {
        "share_id": share_id,
        "share_name": share_name,
        "share_pack_id": UUID(share_pack_id) if isinstance(share_pack_id, str) else share_pack_id,
        "is_deleted": False,
        "is_current": True,
    }


def _dbrx_pipeline(name: str, pipeline_id: str) -> SimpleNamespace:
    """Simulate a Databricks pipeline search result."""
    return SimpleNamespace(name=name, pipeline_id=pipeline_id)


# ============================================================================
# Test: _candidates_from_db
# ============================================================================


class TestCandidatesFromDb:
    """Verify candidates extraction includes databricks_pipeline_id."""

    def test_returns_3_tuple_with_dbrx_id(self) -> None:
        db_pips = [_pipe_record("pipe_a", PIPELINE_ID_1, SHARE_ID_A, DBRX_PID_1)]
        candidates = _candidates_from_db(db_pips)
        assert len(candidates) == 1
        name, src, dbrx_id = candidates[0]
        assert name == "pipe_a"
        assert dbrx_id == DBRX_PID_1

    def test_empty_dbrx_id_becomes_empty_string(self) -> None:
        db_pips = [_pipe_record("pipe_b", PIPELINE_ID_2, SHARE_ID_A)]
        candidates = _candidates_from_db(db_pips)
        _, _, dbrx_id = candidates[0]
        assert dbrx_id == ""

    def test_skips_records_without_pipeline_name(self) -> None:
        db_pips = [{"pipeline_name": "", "source_table": "x", "databricks_pipeline_id": "pid"}]
        assert _candidates_from_db(db_pips) == []


# ============================================================================
# Test: _share_specs_from_config
# ============================================================================


class TestShareSpecsFromConfig:
    """Verify parsing of DELETE YAML share section."""

    def test_flat_string_list(self) -> None:
        config = {"share": ["CMG_share_API", "WD_share_API"]}
        specs = _share_specs_from_config(config)
        assert specs == [("CMG_share_API", []), ("WD_share_API", [])]

    def test_dict_with_pipelines(self) -> None:
        config = {
            "share": [
                {"name": "share_x", "pipelines": ["pipe_1", "pipe_2"]},
            ]
        }
        specs = _share_specs_from_config(config)
        assert specs == [("share_x", ["pipe_1", "pipe_2"])]

    def test_empty_share_section(self) -> None:
        assert _share_specs_from_config({}) == []


# ============================================================================
# Test: _load_db_records (fallback chain)
# ============================================================================


class TestLoadDbRecords:
    """Verify the DB lookup fallback chain: share_name → share_id → share_pack_id."""

    @pytest.mark.asyncio
    async def test_finds_pipelines_via_share_name(self) -> None:
        pipe_rec = _pipe_record("pipe_a", PIPELINE_ID_1, SHARE_ID_A, DBRX_PID_1)
        pipeline_repo = _make_pipeline_repo(pipelines_by_share_name=[pipe_rec])
        share_rec = _share_record("share_a", SHARE_ID_A)
        share_repo = _make_share_repo(shares={"share_a": [share_rec]})

        name_to_share, pips_list, sid_to_pips = await _load_db_records([("share_a", [])], share_repo, pipeline_repo)

        assert "share_a" in name_to_share
        assert len(pips_list) == 1
        assert SHARE_ID_A in sid_to_pips
        assert sid_to_pips[SHARE_ID_A] == [pipe_rec]

    @pytest.mark.asyncio
    async def test_falls_back_to_share_id(self) -> None:
        """When list_by_share_name returns empty, list_by_share_id should be tried."""
        pipe_rec = _pipe_record("pipe_b", PIPELINE_ID_1, SHARE_ID_A, DBRX_PID_1)
        pipeline_repo = _make_pipeline_repo(
            pipelines_by_share_name=[],
            pipelines_by_share_id=[pipe_rec],
        )
        share_rec = _share_record("share_a", SHARE_ID_A)
        share_repo = _make_share_repo(shares={"share_a": [share_rec]})

        _, pips_list, sid_to_pips = await _load_db_records([("share_a", [])], share_repo, pipeline_repo)

        assert len(pips_list) == 1
        pipeline_repo.list_by_share_id.assert_awaited_once_with(SHARE_ID_A)

    @pytest.mark.asyncio
    async def test_falls_back_to_share_pack(self) -> None:
        """When both share_name and share_id return empty, share_pack_id is tried."""
        pipe_rec = _pipe_record("pipe_c", PIPELINE_ID_1, SHARE_ID_A, DBRX_PID_1)
        pipeline_repo = _make_pipeline_repo(
            pipelines_by_share_name=[],
            pipelines_by_share_id=[],
            pipelines_by_share_pack=[pipe_rec],
        )
        share_rec = _share_record("share_a", SHARE_ID_A)
        share_repo = _make_share_repo(shares={"share_a": [share_rec]})

        _, pips_list, _ = await _load_db_records([("share_a", [])], share_repo, pipeline_repo)

        assert len(pips_list) == 1
        pipeline_repo.list_by_share_pack.assert_awaited()

    @pytest.mark.asyncio
    async def test_share_not_in_db(self) -> None:
        """Share not found in DB → no pipelines loaded."""
        pipeline_repo = _make_pipeline_repo()
        share_repo = _make_share_repo(shares={})

        name_to_share, pips_list, _ = await _load_db_records([("unknown_share", [])], share_repo, pipeline_repo)

        assert "unknown_share" not in name_to_share
        assert pips_list == []


# ============================================================================
# Test: _delete_explicit_pipeline
# ============================================================================


class TestDeleteExplicitPipeline:
    """Verify pipeline deletion from Databricks and DB soft-delete queueing."""

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_pipeline", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_schedule_for_pipeline", return_value="deleted")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.list_pipelines_with_search_criteria")
    async def test_deletes_pipeline_from_databricks(
        self,
        mock_search: MagicMock,
        mock_del_sched: MagicMock,
        mock_del_pipe: MagicMock,
    ) -> None:
        """Pipeline found in Databricks and no cross-share reference → full deletion."""
        mock_search.return_value = [_dbrx_pipeline("pipe_a", DBRX_PID_1)]
        pipeline_repo = _make_pipeline_repo()
        pending: list = []

        await _delete_explicit_pipeline(
            name_prefix="pipe_a",
            workspace_url=WORKSPACE_URL,
            share_id=SHARE_ID_A,
            pipelines_list=[],
            pipeline_repo=pipeline_repo,
            share_pack_id=SHARE_PACK_ID,
            pending_soft_deletes=pending,
        )

        mock_del_sched.assert_called_once()
        mock_del_pipe.assert_called_once_with(dltshr_workspace_url=WORKSPACE_URL, pipeline_id=DBRX_PID_1)

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_pipeline")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.list_pipelines_with_search_criteria")
    async def test_skips_databricks_deletion_with_known_id(
        self,
        mock_search: MagicMock,
        mock_del_sched: MagicMock,
        mock_del_pipe: MagicMock,
    ) -> None:
        """When known_databricks_pipeline_id is provided, Databricks name search is skipped."""
        mock_del_pipe.return_value = None
        mock_del_sched.return_value = "deleted"
        pipeline_repo = _make_pipeline_repo()
        pending: list = []

        await _delete_explicit_pipeline(
            name_prefix="pipe_a",
            workspace_url=WORKSPACE_URL,
            share_id=SHARE_ID_A,
            pipelines_list=[],
            pipeline_repo=pipeline_repo,
            share_pack_id=SHARE_PACK_ID,
            pending_soft_deletes=pending,
            known_databricks_pipeline_id=DBRX_PID_1,
        )

        mock_search.assert_not_called()
        mock_del_pipe.assert_called_once_with(dltshr_workspace_url=WORKSPACE_URL, pipeline_id=DBRX_PID_1)

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_pipeline")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.list_pipelines_with_search_criteria")
    async def test_cross_share_protection_keeps_databricks_pipeline(
        self,
        mock_search: MagicMock,
        mock_del_sched: MagicMock,
        mock_del_pipe: MagicMock,
    ) -> None:
        """When another share references the same databricks_pipeline_id, Databricks is untouched."""
        mock_search.return_value = [_dbrx_pipeline("pipe_a", DBRX_PID_1)]
        other_share_record = _pipe_record("pipe_a", uuid4(), SHARE_ID_B, DBRX_PID_1)
        pipeline_repo = _make_pipeline_repo(pipelines_by_dbrx_id={DBRX_PID_1: [other_share_record]})
        pending: list = []

        await _delete_explicit_pipeline(
            name_prefix="pipe_a",
            workspace_url=WORKSPACE_URL,
            share_id=SHARE_ID_A,
            pipelines_list=[],
            pipeline_repo=pipeline_repo,
            share_pack_id=SHARE_PACK_ID,
            pending_soft_deletes=pending,
            share_ids_being_deleted={SHARE_ID_A},
        )

        mock_del_pipe.assert_not_called()
        mock_del_sched.assert_not_called()

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_pipeline", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_schedule_for_pipeline", return_value="deleted")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.list_pipelines_with_search_criteria")
    async def test_batch_cross_share_all_deleted_proceeds(
        self,
        mock_search: MagicMock,
        mock_del_sched: MagicMock,
        mock_del_pipe: MagicMock,
    ) -> None:
        """When all shares referencing a pipeline are being deleted, Databricks deletion proceeds."""
        mock_search.return_value = [_dbrx_pipeline("pipe_a", DBRX_PID_1)]
        rec_a = _pipe_record("pipe_a", PIPELINE_ID_1, SHARE_ID_A, DBRX_PID_1)
        rec_b = _pipe_record("pipe_a", PIPELINE_ID_2, SHARE_ID_B, DBRX_PID_1)
        pipeline_repo = _make_pipeline_repo(pipelines_by_dbrx_id={DBRX_PID_1: [rec_a, rec_b]})
        pending: list = []

        await _delete_explicit_pipeline(
            name_prefix="pipe_a",
            workspace_url=WORKSPACE_URL,
            share_id=SHARE_ID_A,
            pipelines_list=[],
            pipeline_repo=pipeline_repo,
            share_pack_id=SHARE_PACK_ID,
            pending_soft_deletes=pending,
            share_ids_being_deleted={SHARE_ID_A, SHARE_ID_B},
        )

        mock_del_pipe.assert_called_once()

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_pipeline")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.list_pipelines_with_search_criteria")
    async def test_pipeline_not_in_databricks_still_soft_deletes_db(
        self,
        mock_search: MagicMock,
        mock_del_sched: MagicMock,
        mock_del_pipe: MagicMock,
    ) -> None:
        """Pipeline not found in Databricks → DB record is still soft-deleted."""
        mock_search.return_value = []
        pipe_rec = _pipe_record("pipe_gone", PIPELINE_ID_1, SHARE_ID_A, DBRX_PID_1)
        pipeline_repo = _make_pipeline_repo(pipelines_by_name={"pipe_gone": [pipe_rec]})
        pending: list = []

        await _delete_explicit_pipeline(
            name_prefix="pipe_gone",
            workspace_url=WORKSPACE_URL,
            share_id=SHARE_ID_A,
            pipelines_list=[pipe_rec],
            pipeline_repo=pipeline_repo,
            share_pack_id=SHARE_PACK_ID,
            pending_soft_deletes=pending,
        )

        mock_del_pipe.assert_not_called()
        assert len(pending) >= 1

    @pytest.mark.asyncio
    @patch(
        "dbrx_api.workflow.orchestrator.provisioning_delete.delete_uc_target_table_if_allowed", new_callable=AsyncMock
    )
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.revoke_data_object_from_share", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_pipeline", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_schedule_for_pipeline", return_value="deleted")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.list_pipelines_with_search_criteria")
    async def test_full_delete_order_revoke_uc_then_pipeline(
        self,
        mock_search: MagicMock,
        mock_del_sched: MagicMock,
        mock_del_pipe: MagicMock,
        mock_revoke: MagicMock,
        mock_uc: AsyncMock,
    ) -> None:
        """Schedule → revoke → UC drop → delete_pipeline; databricks id recorded on ctx."""
        order: list = []

        def _sched(**_kw: Any) -> str:
            order.append("sched")
            return "deleted"

        def _revoke(**_kw: Any) -> None:
            order.append("revoke")
            return None

        async def _uc(*_args: Any, **_kw: Any) -> None:
            order.append("uc")

        def _pipe(**_kw: Any) -> None:
            order.append("pipe")
            return None

        mock_del_sched.side_effect = _sched
        mock_revoke.side_effect = _revoke
        mock_uc.side_effect = _uc
        mock_del_pipe.side_effect = _pipe

        mock_search.return_value = [_dbrx_pipeline("pipe_a", DBRX_PID_1)]
        tgt = "ext_cat.ext_schema.target_tbl"
        pipe_rec = _pipe_record("pipe_a", PIPELINE_ID_1, SHARE_ID_A, DBRX_PID_1, target_table=tgt)
        pipeline_repo = _make_pipeline_repo()
        job_repo = MagicMock()
        job_repo.list_by_target_asset = AsyncMock(return_value=[])
        uc_ctx = UcTargetDeleteRunContext(
            pipeline_repo=pipeline_repo,
            job_repo=job_repo,
            deleted_databricks_pipeline_ids=set(),
            deleted_databricks_job_ids=set(),
        )
        pending: list = []

        await _delete_explicit_pipeline(
            name_prefix="pipe_a",
            workspace_url=WORKSPACE_URL,
            share_id=SHARE_ID_A,
            pipelines_list=[pipe_rec],
            pipeline_repo=pipeline_repo,
            share_pack_id=SHARE_PACK_ID,
            pending_soft_deletes=pending,
            share_name="share_a",
            uc_ctx=uc_ctx,
        )

        assert order == ["sched", "revoke", "uc", "pipe"]
        mock_uc.assert_awaited_once()
        uc_args, uc_kw = mock_uc.await_args
        assert uc_args[1] == tgt
        assert uc_kw.get("exclude_pipeline_id") == PIPELINE_ID_1
        assert DBRX_PID_1 in uc_ctx.deleted_databricks_pipeline_ids

    @pytest.mark.asyncio
    @patch(
        "dbrx_api.workflow.orchestrator.provisioning_delete.delete_uc_target_table_if_allowed", new_callable=AsyncMock
    )
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_pipeline")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.list_pipelines_with_search_criteria")
    async def test_cross_share_skips_revoke_uc_and_pipeline(
        self,
        mock_search: MagicMock,
        mock_del_sched: MagicMock,
        mock_del_pipe: MagicMock,
        mock_revoke: MagicMock,
        mock_uc: AsyncMock,
    ) -> None:
        """Cross-share protection leaves Databricks pipeline, UC, and revoke untouched."""
        mock_search.return_value = [_dbrx_pipeline("pipe_a", DBRX_PID_1)]
        mock_del_sched.return_value = "deleted"
        other = _pipe_record("pipe_a", uuid4(), SHARE_ID_B, DBRX_PID_1)
        tgt = "ext.ext.t"
        pipe_rec = _pipe_record("pipe_a", PIPELINE_ID_1, SHARE_ID_A, DBRX_PID_1, target_table=tgt)
        pipeline_repo = _make_pipeline_repo(pipelines_by_dbrx_id={DBRX_PID_1: [pipe_rec, other]})
        job_repo = MagicMock()
        uc_ctx = UcTargetDeleteRunContext(
            pipeline_repo=pipeline_repo,
            job_repo=job_repo,
            deleted_databricks_pipeline_ids=set(),
            deleted_databricks_job_ids=set(),
        )
        pending: list = []

        await _delete_explicit_pipeline(
            name_prefix="pipe_a",
            workspace_url=WORKSPACE_URL,
            share_id=SHARE_ID_A,
            pipelines_list=[pipe_rec],
            pipeline_repo=pipeline_repo,
            share_pack_id=SHARE_PACK_ID,
            pending_soft_deletes=pending,
            share_ids_being_deleted={SHARE_ID_A},
            share_name="share_a",
            uc_ctx=uc_ctx,
        )

        mock_revoke.assert_not_called()
        mock_uc.assert_not_awaited()
        mock_del_sched.assert_not_called()
        mock_del_pipe.assert_not_called()
        assert uc_ctx.deleted_databricks_pipeline_ids == set()


# ============================================================================
# Test: _delete_implicit_pipelines
# ============================================================================


class TestDeleteImplicitPipelines:
    """Verify implicit pipeline discovery and delegation to _delete_explicit_pipeline."""

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete._delete_explicit_pipeline", new_callable=AsyncMock)
    async def test_uses_db_candidates(self, mock_del: AsyncMock) -> None:
        """Pipelines from share_id_to_pipelines are used as candidates."""
        pipe_rec = _pipe_record("pipe_x", PIPELINE_ID_1, SHARE_ID_A, DBRX_PID_1)
        sid_to_pips = {SHARE_ID_A: [pipe_rec]}
        pipeline_repo = _make_pipeline_repo()
        pending: list = []

        await _delete_implicit_pipelines(
            share_name="share_a",
            share_id=SHARE_ID_A,
            share_id_to_pipelines=sid_to_pips,
            workspace_url=WORKSPACE_URL,
            pipeline_repo=pipeline_repo,
            share_pack_id=SHARE_PACK_ID,
            pending_soft_deletes=pending,
        )

        mock_del.assert_awaited_once()
        call_kwargs = mock_del.call_args
        assert call_kwargs.kwargs.get("known_databricks_pipeline_id") == DBRX_PID_1
        assert call_kwargs.kwargs.get("share_name") == "share_a"

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete._delete_explicit_pipeline", new_callable=AsyncMock)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.list_pipelines_with_search_criteria")
    async def test_falls_back_to_databricks_search(
        self,
        mock_search: MagicMock,
        mock_del: AsyncMock,
    ) -> None:
        """When no DB records exist, Databricks is searched by share name."""
        mock_search.return_value = [_dbrx_pipeline("share_a_pipe_1", "dbrx-fallback")]
        pipeline_repo = _make_pipeline_repo()
        pending: list = []

        await _delete_implicit_pipelines(
            share_name="share_a",
            share_id=None,
            share_id_to_pipelines={},
            workspace_url=WORKSPACE_URL,
            pipeline_repo=pipeline_repo,
            share_pack_id=SHARE_PACK_ID,
            pending_soft_deletes=pending,
        )

        mock_search.assert_called_once()
        mock_del.assert_awaited_once()

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete._delete_explicit_pipeline", new_callable=AsyncMock)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.list_pipelines_with_search_criteria")
    async def test_no_candidates_found_logs_and_returns(
        self,
        mock_search: MagicMock,
        mock_del: AsyncMock,
    ) -> None:
        """No candidates from DB or Databricks → no deletions attempted."""
        mock_search.return_value = []
        pipeline_repo = _make_pipeline_repo()
        pending: list = []

        await _delete_implicit_pipelines(
            share_name="share_x",
            share_id=None,
            share_id_to_pipelines={},
            workspace_url=WORKSPACE_URL,
            pipeline_repo=pipeline_repo,
            share_pack_id=SHARE_PACK_ID,
            pending_soft_deletes=pending,
        )

        mock_del.assert_not_awaited()


# ============================================================================
# Test: _process_share (integration of implicit + explicit + share deletion)
# ============================================================================


class TestProcessShare:
    """Verify the full share-level deletion flow."""

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_share", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.get_shares")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete._delete_implicit_pipelines", new_callable=AsyncMock)
    async def test_implicit_pipelines_deleted_then_share_deleted(
        self,
        mock_implicit: AsyncMock,
        mock_get_shares: MagicMock,
        mock_del_share: MagicMock,
    ) -> None:
        """All pipelines deleted implicitly, then the share is deleted."""
        mock_get_shares.return_value = SimpleNamespace(name="share_a")
        share_rec = _share_record("share_a", SHARE_ID_A)
        share_repo = _make_share_repo(shares={"share_a": [share_rec]})
        pipeline_repo = _make_pipeline_repo()
        pending: list = []

        await _process_share(
            share_name="share_a",
            explicit_pipeline_names=[],
            workspace_url=WORKSPACE_URL,
            share_id=SHARE_ID_A,
            share_rec=share_rec,
            share_id_to_pipelines={},
            pipelines_list=[],
            pipeline_repo=pipeline_repo,
            share_repo=share_repo,
            share_pack_id=SHARE_PACK_ID,
            pending_soft_deletes=pending,
        )

        mock_implicit.assert_awaited_once()
        mock_del_share.assert_called_once()
        assert any(entry[1] == SHARE_ID_A for entry in pending)

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_share", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.get_shares")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete._delete_implicit_pipelines", new_callable=AsyncMock)
    @patch(
        "dbrx_api.workflow.orchestrator.provisioning_delete._delete_explicit_pipelines_for_share",
        new_callable=AsyncMock,
    )
    async def test_explicit_then_implicit_pipelines(
        self,
        mock_explicit: AsyncMock,
        mock_implicit: AsyncMock,
        mock_get_shares: MagicMock,
        mock_del_share: MagicMock,
    ) -> None:
        """When explicit pipeline names given, both explicit and implicit passes run."""
        mock_get_shares.return_value = SimpleNamespace(name="share_a")
        share_rec = _share_record("share_a", SHARE_ID_A)
        share_repo = _make_share_repo(shares={"share_a": [share_rec]})
        pipeline_repo = _make_pipeline_repo()
        pending: list = []

        await _process_share(
            share_name="share_a",
            explicit_pipeline_names=["pipe_1"],
            workspace_url=WORKSPACE_URL,
            share_id=SHARE_ID_A,
            share_rec=share_rec,
            share_id_to_pipelines={},
            pipelines_list=[],
            pipeline_repo=pipeline_repo,
            share_repo=share_repo,
            share_pack_id=SHARE_PACK_ID,
            pending_soft_deletes=pending,
        )

        mock_explicit.assert_awaited_once()
        mock_implicit.assert_awaited_once()


# ============================================================================
# Test: _persist_soft_deletes
# ============================================================================


class TestPersistSoftDeletes:
    """Verify soft-delete execution."""

    @pytest.mark.asyncio
    async def test_all_succeed(self) -> None:
        repo = MagicMock()
        repo.soft_delete = AsyncMock(return_value=uuid4())
        pending = [
            (repo, uuid4(), "reason_1"),
            (repo, uuid4(), "reason_2"),
        ]
        ok, fail = await _persist_soft_deletes(pending, SHARE_PACK_ID)
        assert ok == 2
        assert fail == 0

    @pytest.mark.asyncio
    async def test_partial_failure(self) -> None:
        repo = MagicMock()
        repo.soft_delete = AsyncMock(side_effect=[uuid4(), Exception("db error")])
        pending = [
            (repo, uuid4(), "reason_1"),
            (repo, uuid4(), "reason_2"),
        ]
        ok, fail = await _persist_soft_deletes(pending, SHARE_PACK_ID)
        assert ok == 1
        assert fail == 1


# ============================================================================
# Test: Full provision_sharepack_delete orchestration
# ============================================================================


class TestProvisionSharepackDelete:
    """End-to-end test of the DELETE strategy orchestrator."""

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.RecipientActivationTokenRepository")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.RecipientRepository")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.ShareRepository")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.PipelineRepository")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.StatusTracker")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_recipient")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.get_recipients")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_share", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.get_shares")
    @patch(
        "dbrx_api.workflow.orchestrator.provisioning_delete.delete_uc_target_table_if_allowed", new_callable=AsyncMock
    )
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.revoke_data_object_from_share", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_pipeline", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_schedule_for_pipeline", return_value="deleted")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.list_pipelines_with_search_criteria")
    async def test_full_delete_shares_and_pipelines(
        self,
        mock_list_pips: MagicMock,
        mock_del_sched: MagicMock,
        mock_del_pipe: MagicMock,
        _mock_revoke: MagicMock,
        mock_uc: AsyncMock,
        mock_get_shares: MagicMock,
        mock_del_share: MagicMock,
        mock_get_recip: MagicMock,
        mock_del_recip: MagicMock,
        MockTracker: MagicMock,
        MockPipeRepo: MagicMock,
        MockShareRepo: MagicMock,
        MockRecipRepo: MagicMock,
        MockTokenRepo: MagicMock,
    ) -> None:
        """Two shares with one pipeline each, one recipient — all deleted."""
        pipe_a = _pipe_record("pipe_share_a", PIPELINE_ID_1, SHARE_ID_A, DBRX_PID_1, target_table="c1.s1.t_a")
        pipe_b = _pipe_record("pipe_share_b", PIPELINE_ID_2, SHARE_ID_B, DBRX_PID_2, target_table="c1.s1.t_b")
        share_a = _share_record("CMG_share_API", SHARE_ID_A)
        share_b = _share_record("WD_share_API", SHARE_ID_B)

        # Share repo: return appropriate share records
        share_repo = MockShareRepo.return_value
        share_repo.list_by_share_name = AsyncMock(
            side_effect=lambda name, **kw: [share_a] if name == "CMG_share_API" else [share_b]
        )
        share_repo.soft_delete = AsyncMock(return_value=uuid4())

        # Pipeline repo: return pipelines for each share
        pipe_repo = MockPipeRepo.return_value
        pipe_repo.list_by_share_name = AsyncMock(
            side_effect=lambda name, **kw: [pipe_a] if name == "CMG_share_API" else [pipe_b]
        )
        pipe_repo.list_by_share_id = AsyncMock(return_value=[])
        pipe_repo.list_by_share_pack = AsyncMock(return_value=[])
        pipe_repo.list_by_pipeline_name = AsyncMock(return_value=[])
        pipe_repo.list_by_databricks_pipeline_id = AsyncMock(return_value=[])
        pipe_repo.soft_delete = AsyncMock(return_value=uuid4())

        # Databricks searches (used by _delete_explicit_pipeline when known_id is provided)
        mock_list_pips.return_value = []
        mock_get_shares.side_effect = [
            SimpleNamespace(name="CMG_share_API"),
            SimpleNamespace(name="WD_share_API"),
        ]
        mock_get_recip.return_value = SimpleNamespace(name="wd_recipient_d2o")
        mock_del_recip.return_value = None

        # Recipient repo
        recip_repo = MockRecipRepo.return_value
        recip_repo.list_by_recipient_name = AsyncMock(
            return_value=[{"recipient_id": uuid4(), "recipient_name": "wd_recipient_d2o"}]
        )
        recip_repo.soft_delete = AsyncMock(return_value=uuid4())

        # Token repo
        token_repo = MockTokenRepo.return_value
        token_repo.mark_revoked = AsyncMock(return_value=uuid4())

        # Tracker
        tracker = MockTracker.return_value
        tracker.update = AsyncMock()
        tracker.complete = AsyncMock()
        tracker.fail = AsyncMock()

        config = {
            "metadata": {
                "strategy": "DELETE",
                "workspace_url": WORKSPACE_URL,
            },
            "share": ["CMG_share_API", "WD_share_API"],
            "recipient": ["wd_recipient_d2o"],
        }

        pool = MagicMock()
        share_pack = {
            "share_pack_id": SHARE_PACK_ID,
            "config": config,
        }

        await provision_sharepack_delete(pool, share_pack)

        tracker.complete.assert_awaited_once()
        assert mock_del_pipe.call_count == 2
        assert mock_del_share.call_count == 2
        assert mock_uc.await_count == 2

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.RecipientActivationTokenRepository")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.RecipientRepository")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.ShareRepository")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.PipelineRepository")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.StatusTracker")
    @patch(
        "dbrx_api.workflow.orchestrator.provisioning_delete.delete_uc_target_table_if_allowed", new_callable=AsyncMock
    )
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.revoke_data_object_from_share", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_pipeline", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_schedule_for_pipeline", return_value="deleted")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.delete_share", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.get_shares")
    @patch("dbrx_api.workflow.orchestrator.provisioning_delete.list_pipelines_with_search_criteria")
    async def test_cross_share_protection_in_full_flow(
        self,
        mock_list_pips: MagicMock,
        mock_get_shares: MagicMock,
        mock_del_share: MagicMock,
        mock_del_sched: MagicMock,
        mock_del_pipe: MagicMock,
        _mock_revoke: MagicMock,
        mock_uc: AsyncMock,
        MockTracker: MagicMock,
        MockPipeRepo: MagicMock,
        MockShareRepo: MagicMock,
        MockRecipRepo: MagicMock,
        MockTokenRepo: MagicMock,
    ) -> None:
        """Shared pipeline between share_a (being deleted) and share_c (NOT deleted) → Databricks kept."""
        share_c_id = uuid4()
        pipe_rec_a = _pipe_record("shared_pipe", PIPELINE_ID_1, SHARE_ID_A, DBRX_PID_1, target_table="c.s.tshared")
        pipe_rec_c = _pipe_record("shared_pipe", uuid4(), share_c_id, DBRX_PID_1, target_table="c.s.tshared")
        share_a = _share_record("share_a", SHARE_ID_A)

        share_repo = MockShareRepo.return_value
        share_repo.list_by_share_name = AsyncMock(
            side_effect=lambda name, **kw: [share_a] if name == "share_a" else []
        )
        share_repo.soft_delete = AsyncMock(return_value=uuid4())

        pipe_repo = MockPipeRepo.return_value
        pipe_repo.list_by_share_name = AsyncMock(
            side_effect=lambda name, **kw: [pipe_rec_a] if name == "share_a" else []
        )
        pipe_repo.list_by_share_id = AsyncMock(return_value=[])
        pipe_repo.list_by_share_pack = AsyncMock(return_value=[])
        pipe_repo.list_by_pipeline_name = AsyncMock(return_value=[])
        # Cross-share: both share_a and share_c reference the same dbrx pipeline
        pipe_repo.list_by_databricks_pipeline_id = AsyncMock(return_value=[pipe_rec_a, pipe_rec_c])
        pipe_repo.soft_delete = AsyncMock(return_value=uuid4())

        mock_list_pips.return_value = []
        mock_get_shares.return_value = SimpleNamespace(name="share_a")

        recip_repo = MockRecipRepo.return_value
        recip_repo.list_by_recipient_name = AsyncMock(return_value=[])
        recip_repo.soft_delete = AsyncMock(return_value=uuid4())

        token_repo = MockTokenRepo.return_value
        token_repo.mark_revoked = AsyncMock(return_value=None)

        tracker = MockTracker.return_value
        tracker.update = AsyncMock()
        tracker.complete = AsyncMock()
        tracker.fail = AsyncMock()

        config = {
            "metadata": {"strategy": "DELETE", "workspace_url": WORKSPACE_URL},
            "share": ["share_a"],
            "recipient": [],
        }
        pool = MagicMock()
        share_pack = {"share_pack_id": SHARE_PACK_ID, "config": config}

        await provision_sharepack_delete(pool, share_pack)

        # Pipeline should NOT be deleted from Databricks (cross-share protection)
        mock_del_pipe.assert_not_called()
        mock_uc.assert_not_awaited()
        # Share should still be deleted
        mock_del_share.assert_called_once()
        tracker.complete.assert_awaited_once()
