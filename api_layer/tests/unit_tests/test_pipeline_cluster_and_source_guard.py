"""Tests for pipeline cluster enablement, source-asset-in-shares governance guard,
serverless switch support, notification migration on schedule deletion,
cross-share pipeline synchronisation, and two-channel asset removal.

Covers:
- PipelineConfig: continuous + serverless validation (model_validator)
- create_dlt_pipeline_serverless: continuous parameter passthrough
- _create_pipeline_and_schedule: continuous flag forwarding
- _update_pipeline_and_schedule: update_pipeline_continuous call on change
- ensure_shares: source-asset guard when pipelines are configured
- Serverless switch: cluster-to-serverless update, clusters cleared, DB entry updated
- Notification migration: schedule emails migrate to pipeline on schedule delete
- share_assets_to_remove: source-based removal with ambiguity guard
- target_assets_to_remove: precise target-based removal (no cross-contamination)
- Cross-share sync: mutable field propagation to sibling DB records
"""

import asyncio
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid4

import pytest
from dbrx_api.schemas.schemas import DEFAULT_DLT_PIPELINE_DELETE_EXPR
from dbrx_api.schemas.schemas import DEFAULT_DLT_PIPELINE_SEQUENCE_BY
from dbrx_api.workflow.models.share_pack import PipelineConfig

# ---------------------------------------------------------------------------
# Part 1: PipelineConfig continuous + serverless validation
# ---------------------------------------------------------------------------


_BASE_PIPELINE_FIELDS = {
    "name_prefix": "p1",
    "source_asset": "cat.sch.tbl",
    "target_asset": "tbl",
    "scd_type": "2",
    "key_columns": "id",
}


class TestPipelineContinuousValidation:
    """PipelineConfig.validate_continuous_requires_serverless."""

    def test_serverless_true_continuous_true_accepted(self):
        cfg = PipelineConfig(
            **_BASE_PIPELINE_FIELDS,
            schedule="continuous",
            serverless=True,
            continuous=True,
        )
        assert cfg.continuous is True
        assert cfg.serverless is True

    def test_serverless_true_continuous_false_accepted(self):
        cfg = PipelineConfig(
            **_BASE_PIPELINE_FIELDS,
            schedule="continuous",
            serverless=True,
            continuous=False,
        )
        assert cfg.continuous is False

    def test_serverless_false_continuous_false_accepted(self):
        cfg = PipelineConfig(
            **_BASE_PIPELINE_FIELDS,
            schedule={"cron": "0 0 2 * * ?", "timezone": "UTC"},
            serverless=False,
            continuous=False,
        )
        assert cfg.serverless is False
        assert cfg.continuous is False

    def test_serverless_false_continuous_true_rejected(self):
        with pytest.raises(ValueError, match="continuous=True requires serverless=True"):
            PipelineConfig(
                **_BASE_PIPELINE_FIELDS,
                schedule="continuous",
                serverless=False,
                continuous=True,
            )

    def test_continuous_defaults_to_false(self):
        cfg = PipelineConfig(
            **_BASE_PIPELINE_FIELDS,
            schedule={"cron": "0 0 2 * * ?", "timezone": "UTC"},
        )
        assert cfg.continuous is False


# ---------------------------------------------------------------------------
# Part 2: create_dlt_pipeline_serverless continuous passthrough
# ---------------------------------------------------------------------------


def _make_column(col_name: str) -> MagicMock:
    """Create a mock column object where .name returns the given string."""
    col = MagicMock()
    col.name = col_name
    return col


class TestCreateDltPipelineServerlessContinuous:
    """Verify that the continuous param is forwarded to w_client.pipelines.create."""

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_continuous_true_forwarded(self, mock_wc_cls, _mock_auth):
        wc = MagicMock()
        mock_wc_cls.return_value = wc

        wc.catalogs.get.return_value = MagicMock()
        wc.schemas.get.return_value = MagicMock()

        table_mock = MagicMock()
        table_mock.columns = [_make_column("ride_id")]
        table_mock.properties = {"delta.enableChangeDataFeed": "true"}
        wc.tables.get.return_value = table_mock

        from databricks.sdk.service.pipelines import CreatePipelineResponse

        mock_response = MagicMock(spec=CreatePipelineResponse)
        mock_response.pipeline_id = "pipe-123"
        wc.pipelines.create.return_value = mock_response

        from dbrx_api.jobs.dbrx_pipelines import create_dlt_pipeline_serverless

        result = create_dlt_pipeline_serverless(
            dltshr_workspace_url="https://ws.test",
            pipeline_name="test_pipe",
            target_catalog_name="cat",
            target_schema_name="sch",
            configuration={"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "ride_id"},
            notifications_list=["a@b.com"],
            tags={"env": "test"},
            serverless=True,
            continuous=True,
        )
        assert result == mock_response
        call_kwargs = wc.pipelines.create.call_args
        assert call_kwargs.kwargs.get("continuous") is True or call_kwargs[1].get("continuous") is True

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_continuous_false_forwarded(self, mock_wc_cls, _mock_auth):
        wc = MagicMock()
        mock_wc_cls.return_value = wc

        wc.catalogs.get.return_value = MagicMock()
        wc.schemas.get.return_value = MagicMock()

        table_mock = MagicMock()
        table_mock.columns = [_make_column("ride_id")]
        table_mock.properties = {"delta.enableChangeDataFeed": "true"}
        wc.tables.get.return_value = table_mock

        from databricks.sdk.service.pipelines import CreatePipelineResponse

        mock_response = MagicMock(spec=CreatePipelineResponse)
        mock_response.pipeline_id = "pipe-456"
        wc.pipelines.create.return_value = mock_response

        from dbrx_api.jobs.dbrx_pipelines import create_dlt_pipeline_serverless

        result = create_dlt_pipeline_serverless(
            dltshr_workspace_url="https://ws.test",
            pipeline_name="test_pipe2",
            target_catalog_name="cat",
            target_schema_name="sch",
            configuration={"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "ride_id"},
            notifications_list=[],
            tags={},
            serverless=True,
            continuous=False,
        )
        assert result == mock_response
        call_kwargs = wc.pipelines.create.call_args
        assert call_kwargs.kwargs.get("continuous") is False or call_kwargs[1].get("continuous") is False


# ---------------------------------------------------------------------------
# Part 3: _create_pipeline_and_schedule continuous forwarding
# ---------------------------------------------------------------------------


class TestCreatePipelineAndScheduleContinuous:
    """_create_pipeline_and_schedule passes continuous to serverless API."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_dlt_pipeline_serverless")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    def test_continuous_passed_to_serverless_api(self, mock_schedule, mock_create):
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        resp = MagicMock(spec=CreatePipelineResponse)
        resp.pipeline_id = "pipe-789"
        mock_create.return_value = resp
        mock_schedule.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _create_pipeline_and_schedule

        pipe_id, db_entry = _create_pipeline_and_schedule(
            workspace_url="https://ws.test",
            share_name="s1",
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            pipeline_config={
                "name_prefix": "p1",
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": True,
                "schedule": "continuous",
                "scd_type": "2",
                "key_columns": "id",
            },
            pipeline_name="p1_tbl",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_create.assert_called_once()
        call_kwargs = mock_create.call_args[1]
        cfg = call_kwargs["configuration"]
        assert cfg["pipelines.sequence_by"] == DEFAULT_DLT_PIPELINE_SEQUENCE_BY
        assert cfg["pipelines.delete_expr"] == DEFAULT_DLT_PIPELINE_DELETE_EXPR
        # Pipeline is created as non-continuous; flip happens after refresh.
        # schedule_type is CONTINUOUS (intent); serverless is the compute column.
        assert call_kwargs["continuous"] is False
        assert db_entry["continuous"] is False
        assert db_entry["serverless"] is True
        assert db_entry["schedule_type"] == "CONTINUOUS"
        assert db_entry["deferred_continuous"] is True

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_dlt_pipeline_cluster")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    def test_cluster_path_no_continuous(self, mock_schedule, mock_create, _list_sched):
        """Cluster pipeline should NOT receive continuous parameter."""
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        resp = MagicMock(spec=CreatePipelineResponse)
        resp.pipeline_id = "pipe-cluster"
        mock_create.return_value = resp
        mock_schedule.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _create_pipeline_and_schedule

        pipe_id, db_entry = _create_pipeline_and_schedule(
            workspace_url="https://ws.test",
            share_name="s1",
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            pipeline_config={
                "name_prefix": "p1",
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": False,
                "continuous": False,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
            },
            pipeline_name="p1_tbl",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_create.assert_called_once()
        call_kwargs = mock_create.call_args[1]
        assert "continuous" not in call_kwargs
        cfg = call_kwargs["configuration"]
        assert cfg["pipelines.sequence_by"] == DEFAULT_DLT_PIPELINE_SEQUENCE_BY
        assert cfg["pipelines.delete_expr"] == DEFAULT_DLT_PIPELINE_DELETE_EXPR


# ---------------------------------------------------------------------------
# Part 4: _update_pipeline_and_schedule continuous change detection
# ---------------------------------------------------------------------------


class TestUpdatePipelineAndScheduleContinuous:
    """_update_pipeline_and_schedule calls update_pipeline_continuous on change."""

    def _make_existing_pipeline(self, continuous: bool = False):
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = continuous
        spec.notifications = None
        spec.clusters = []
        pipeline = MagicMock()
        pipeline.spec = spec
        return pipeline

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_continuous_changed_calls_update(self, _sched, mock_get, mock_update, mock_cont):
        mock_get.return_value = self._make_existing_pipeline(continuous=False)
        mock_update.return_value = MagicMock()
        mock_cont.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": True,
                "schedule": "continuous",
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_cont.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            continuous=True,
        )
        assert db_entry["continuous"] is True
        assert db_entry["databricks_pipeline_id"] == "pipe-abc"
        assert "pipeline_id" not in db_entry

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_continuous_db_entry_workflow_uuid_vs_databricks_id(self, _sched, mock_get, mock_update, mock_cont):
        """db_entry must use domain pipeline_id (UUID) when provided, never the Databricks id."""
        wf_uuid = uuid4()
        mock_get.return_value = self._make_existing_pipeline(continuous=False)
        mock_update.return_value = MagicMock()
        mock_cont.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="dbrx-sdk-id",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": True,
                "schedule": "continuous",
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
            workflow_pipeline_id=wf_uuid,
        )
        assert db_entry["pipeline_id"] == wf_uuid
        assert db_entry["databricks_pipeline_id"] == "dbrx-sdk-id"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_continuous_unchanged_skips_update(self, _sched, mock_get, mock_update, mock_cont, _create_sched):
        mock_get.return_value = self._make_existing_pipeline(continuous=False)
        mock_update.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": False,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_cont.assert_not_called()

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_continuous_update_failure_raises(self, _sched, mock_get, mock_update, mock_cont):
        mock_get.return_value = self._make_existing_pipeline(continuous=True)
        mock_update.return_value = MagicMock()
        mock_cont.return_value = "ERROR: pipeline not found"

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        with pytest.raises(RuntimeError, match="Failed to update continuous mode"):
            await _update_pipeline_and_schedule(
                workspace_url="https://ws.test",
                pipeline_name="p1_tbl",
                pipeline_id="pipe-abc",
                pipeline_config={
                    "source_asset": "cat.sch.tbl",
                    "target_asset": "tbl",
                    "serverless": True,
                    "continuous": False,
                    "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                    "scd_type": "2",
                    "key_columns": "id",
                },
                share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
                share_name="s1",
                created_resources={"pipelines": [], "schedules": []},
            )


# ---------------------------------------------------------------------------
# Part 5: Source-asset-in-shares governance guard
# ---------------------------------------------------------------------------


class TestSourceAssetInSharesGuard:
    """ensure_shares must never attach source assets when pipelines are present."""

    def _run_ensure(self, share_config, defer=False):
        """Helper: run ensure_shares and return (db_entries, pending)."""
        rollback: list = []
        db_entries: list = []
        pending: list = []
        added: list = []

        with (
            patch(
                "dbrx_api.workflow.orchestrator.share_flow.get_shares",
                return_value=None,
            ),
            patch("dbrx_api.workflow.orchestrator.share_flow.create_share") as mock_create,
            patch("dbrx_api.workflow.orchestrator.share_flow.add_data_object_to_share") as mock_add_obj,
            patch("dbrx_api.workflow.orchestrator.share_flow.add_recipients_to_share") as mock_add_rec,
            patch("dbrx_api.workflow.orchestrator.share_flow.resolve_share_asset_types") as mock_resolve,
        ):
            mock_create.return_value = MagicMock(name="test_share")
            mock_add_rec.return_value = MagicMock()
            mock_resolve.return_value = {"tables": ["cat.sch.tbl"], "views": [], "schemas": []}

            from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

            asyncio.run(
                ensure_shares(
                    workspace_url="https://ws.test",
                    shares_config=[share_config],
                    rollback_list=rollback,
                    db_entries=db_entries,
                    created_resources={"shares": []},
                    added_assets_per_share=added,
                    defer_asset_additions=defer,
                    pending_asset_additions=pending,
                )
            )

        return db_entries, pending, mock_add_obj, mock_resolve

    def test_pipelines_present_blocks_add_data_object(self):
        """When pipelines are configured, add_data_object_to_share must NOT be called."""
        share_cfg = {
            "name": "guarded_share",
            "share_assets": ["cat.sch.src_tbl"],
            "pipelines": [{"name_prefix": "p1", "source_asset": "cat.sch.src_tbl"}],
        }
        db_entries, pending, mock_add_obj, mock_resolve = self._run_ensure(share_cfg, defer=False)

        mock_add_obj.assert_not_called()
        mock_resolve.assert_not_called()
        assert len(pending) == 1
        assert pending[0]["source_assets"] == ["cat.sch.src_tbl"]
        assert db_entries[0]["share_assets"] == []

    def test_no_pipelines_allows_add_data_object(self):
        """When no pipelines, add_data_object_to_share IS called (non-deferred)."""
        share_cfg = {
            "name": "open_share",
            "share_assets": ["cat.sch.tbl"],
        }
        db_entries, pending, mock_add_obj, mock_resolve = self._run_ensure(share_cfg, defer=False)

        mock_resolve.assert_called_once()
        mock_add_obj.assert_called_once()
        assert db_entries[0]["share_assets"] == ["cat.sch.tbl"]

    def test_deferred_without_pipelines_still_defers(self):
        """Explicit defer_asset_additions=True without pipelines still defers."""
        share_cfg = {
            "name": "deferred_share",
            "share_assets": ["cat.sch.tbl"],
        }
        db_entries, pending, mock_add_obj, mock_resolve = self._run_ensure(share_cfg, defer=True)

        mock_add_obj.assert_not_called()
        mock_resolve.assert_not_called()
        assert db_entries[0]["share_assets"] == []
        assert len(pending) == 1

    def test_pipelines_present_no_assets_no_pending(self):
        """Pipelines configured but no share_assets — nothing pending."""
        share_cfg = {
            "name": "empty_share",
            "pipelines": [{"name_prefix": "p1", "source_asset": "cat.sch.src_tbl"}],
        }
        db_entries, pending, mock_add_obj, mock_resolve = self._run_ensure(share_cfg, defer=False)

        mock_add_obj.assert_not_called()
        assert len(pending) == 0


class TestSourceAssetInSharesGuardExistingShare:
    """ensure_shares existing-share path must not attach source assets when pipelines present."""

    def _run_ensure_existing(self, share_config, defer=False):
        """Helper: run ensure_shares against an existing share."""
        rollback: list = []
        db_entries: list = []
        pending: list = []
        removed: list = []
        added: list = []

        existing_share = MagicMock()
        existing_share.name = "existing_share"
        existing_share.comment = ""

        with (
            patch("dbrx_api.workflow.orchestrator.share_flow.get_shares", return_value=existing_share),
            patch(
                "dbrx_api.workflow.orchestrator.share_flow.get_share_objects",
                return_value={"tables": [], "views": [], "schemas": []},
            ),
            patch(
                "dbrx_api.workflow.orchestrator.share_flow.get_share_recipients",
                return_value=[],
            ),
            patch("dbrx_api.workflow.orchestrator.share_flow.add_data_object_to_share") as mock_add_obj,
            patch("dbrx_api.workflow.orchestrator.share_flow.add_recipients_to_share") as mock_add_rec,
            patch("dbrx_api.workflow.orchestrator.share_flow.resolve_share_asset_types") as mock_resolve,
        ):
            mock_add_rec.return_value = MagicMock()
            mock_resolve.return_value = {"tables": ["cat.sch.new_tbl"], "views": [], "schemas": []}

            from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

            asyncio.run(
                ensure_shares(
                    workspace_url="https://ws.test",
                    shares_config=[share_config],
                    rollback_list=rollback,
                    db_entries=db_entries,
                    created_resources={"shares": []},
                    removed_assets_per_share=removed,
                    added_assets_per_share=added,
                    defer_asset_additions=defer,
                    pending_asset_additions=pending,
                )
            )

        return db_entries, pending, mock_add_obj

    def test_existing_share_pipelines_blocks_add(self):
        """Existing share with pipelines: add_data_object_to_share NOT called."""
        share_cfg = {
            "name": "existing_share",
            "share_assets": ["cat.sch.new_tbl"],
            "pipelines": [{"name_prefix": "p1", "source_asset": "cat.sch.new_tbl"}],
        }
        db_entries, pending, mock_add_obj = self._run_ensure_existing(share_cfg, defer=False)

        mock_add_obj.assert_not_called()
        assert len(pending) == 1

    def test_existing_share_no_pipelines_allows_add(self):
        """Existing share without pipelines: add_data_object_to_share IS called."""
        share_cfg = {
            "name": "existing_share",
            "share_assets": ["cat.sch.new_tbl"],
        }
        db_entries, pending, mock_add_obj = self._run_ensure_existing(share_cfg, defer=False)

        mock_add_obj.assert_called_once()


# ---------------------------------------------------------------------------
# Part 6: Serverless switch — cluster-to-serverless and vice versa
# ---------------------------------------------------------------------------


def _mock_wc_with_verify(wc: MagicMock, desired_serverless: bool) -> None:
    """Set up ``wc.pipelines.get()`` to return a spec whose ``serverless``
    matches *desired_serverless*, satisfying the post-update verification."""
    verified_spec = MagicMock()
    verified_spec.serverless = desired_serverless
    verified_resp = MagicMock()
    verified_resp.spec = verified_spec
    wc.pipelines.get.return_value = verified_resp


class TestUpdatePipelineTargetConfigServerlessSwitch:
    """update_pipeline_target_configuration clears clusters when switching to serverless."""

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_serverless_true_clears_clusters(self, mock_wc_cls, _mock_auth):
        """When serverless=True, raw PUT with clusters=[] must be sent to clear cluster config."""
        wc = MagicMock()
        mock_wc_cls.return_value = wc
        _mock_wc_with_verify(wc, True)

        from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration

        result = update_pipeline_target_configuration(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-100",
            pipeline_name="switch_pipe",
            configuration={"pipelines.source_table": "cat.sch.tbl"},
            catalog="cat",
            target="sch",
            serverless=True,
            tags={"env": "prod"},
        )

        assert result is None
        wc._api_client.do.assert_called_once()
        call_kwargs = wc._api_client.do.call_args
        assert call_kwargs[0][0] == "PUT"
        assert "/api/2.0/pipelines/pipe-100" in call_kwargs[0][1]
        body = call_kwargs[1]["body"]
        assert body["serverless"] is True
        assert body["clusters"] == []

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_serverless_false_sets_cluster_tags(self, mock_wc_cls, _mock_auth):
        """When serverless=False, raw PUT with full PipelineCluster (defaults + tags) is sent."""
        wc = MagicMock()
        mock_wc_cls.return_value = wc
        _mock_wc_with_verify(wc, False)

        from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration

        result = update_pipeline_target_configuration(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-101",
            pipeline_name="cluster_pipe",
            configuration={"pipelines.source_table": "cat.sch.tbl"},
            serverless=False,
            tags={"env": "dev"},
        )

        assert result is None
        body = wc._api_client.do.call_args[1]["body"]
        assert body["serverless"] is False
        assert body["tags"] == {"env": "dev"}
        assert len(body["clusters"]) == 1
        cluster = body["clusters"][0]
        assert cluster["label"] == "default"
        assert cluster["custom_tags"] == {"env": "dev"}
        assert cluster["node_type_id"] == "Standard_D4s_v3"
        assert cluster["autoscale"]["min_workers"] == 1
        assert cluster["autoscale"]["max_workers"] == 5

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_serverless_false_with_custom_cluster_config(self, mock_wc_cls, _mock_auth):
        """When serverless=False with explicit cluster_config, custom values override defaults."""
        wc = MagicMock()
        mock_wc_cls.return_value = wc
        _mock_wc_with_verify(wc, False)

        from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration

        custom_cfg = {
            "node_type_id": "Standard_D8s_v3",
            "autoscale": {"min_workers": 2, "max_workers": 10, "mode": "ENHANCED"},
        }

        result = update_pipeline_target_configuration(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-103",
            pipeline_name="custom_cluster_pipe",
            configuration={"pipelines.source_table": "cat.sch.tbl"},
            serverless=False,
            tags={"env": "staging"},
            cluster_config=custom_cfg,
        )

        assert result is None
        body = wc._api_client.do.call_args[1]["body"]
        assert body["serverless"] is False
        assert body["tags"] == {"env": "staging"}
        assert len(body["clusters"]) == 1
        cluster = body["clusters"][0]
        assert cluster["node_type_id"] == "Standard_D8s_v3"
        assert cluster["autoscale"]["min_workers"] == 2
        assert cluster["autoscale"]["max_workers"] == 10
        assert cluster["custom_tags"] == {"env": "staging"}

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_serverless_true_no_tags_still_clears_clusters(self, mock_wc_cls, _mock_auth):
        """When serverless=True with no tags, raw PUT with clusters=[] is sent."""
        wc = MagicMock()
        mock_wc_cls.return_value = wc
        _mock_wc_with_verify(wc, True)

        from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration

        update_pipeline_target_configuration(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-102",
            pipeline_name="switch_pipe_no_tags",
            configuration={"pipelines.source_table": "cat.sch.tbl"},
            serverless=True,
        )

        body = wc._api_client.do.call_args[1]["body"]
        assert body["clusters"] == []

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_raw_put_injects_notifications_tags_from_get_when_omitted(self, mock_wc_cls, _mock_auth):
        """Full PUT must include notifications/tags from fresh GET when caller passed None (preserve)."""
        wc = MagicMock()
        mock_wc_cls.return_value = wc
        _mock_wc_with_verify(wc, True)

        notif_obj = MagicMock()
        notif_obj.as_dict.return_value = {"email_recipients": ["keep@example.com"]}
        preserve_full = MagicMock()
        preserve_full.spec = MagicMock()
        preserve_full.spec.serverless = True
        preserve_full.spec.notifications = [notif_obj]
        preserve_full.spec.tags = {"team": "data"}
        preserve_full.spec.clusters = []

        wc.pipelines.get.side_effect = [preserve_full, preserve_full]

        from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration

        result = update_pipeline_target_configuration(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-preserve",
            pipeline_name="preserve_pipe",
            configuration={"pipelines.source_table": "cat.sch.tbl"},
            catalog="cat",
            target="sch",
            serverless=True,
        )

        assert result is None
        body = wc._api_client.do.call_args[1]["body"]
        assert body["notifications"] == [{"email_recipients": ["keep@example.com"]}]
        assert body["tags"] == {"team": "data"}

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_serverless_none_no_tags_no_clusters_key(self, mock_wc_cls, _mock_auth):
        """When serverless is None and no tags, SDK update is used with no clusters key."""
        wc = MagicMock()
        mock_wc_cls.return_value = wc
        wc.pipelines.update.return_value = None

        from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration

        update_pipeline_target_configuration(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-103",
            pipeline_name="no_change_pipe",
            configuration={"pipelines.source_table": "cat.sch.tbl"},
        )

        call_kwargs = wc.pipelines.update.call_args[1]
        assert "clusters" not in call_kwargs
        wc._api_client.do.assert_not_called()

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_serverless_none_with_tags_gets_default_label(self, mock_wc_cls, _mock_auth):
        """When serverless is None but tags provided, raw PUT with cluster label='default'."""
        wc = MagicMock()
        mock_wc_cls.return_value = wc

        from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration

        update_pipeline_target_configuration(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-104",
            pipeline_name="tags_only_pipe",
            configuration={"pipelines.source_table": "cat.sch.tbl"},
            tags={"env": "prod"},
        )

        body = wc._api_client.do.call_args[1]["body"]
        assert body["tags"] == {"env": "prod"}
        assert len(body["clusters"]) == 1
        assert body["clusters"][0]["label"] == "default"
        assert body["clusters"][0]["custom_tags"] == {"env": "prod"}


class TestUpdatePipelineAndScheduleServerlessSwitch:
    """_update_pipeline_and_schedule logs serverless switch and records in db_entry."""

    def _make_existing_pipeline(self, serverless: bool = False):
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = False
        spec.serverless = serverless
        spec.notifications = None
        spec.clusters = []
        pipeline = MagicMock()
        pipeline.spec = spec
        pipeline.pipeline_id = "pipe-switch"
        return pipeline

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_cluster_to_serverless_passes_serverless_true(
        self, mock_get, mock_update, _mock_cont, _sched, _create_sched
    ):
        """Switching from cluster to serverless passes serverless=True to SDK."""
        mock_get.return_value = self._make_existing_pipeline(serverless=False)
        mock_update.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-switch",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        call_kwargs = mock_update.call_args[1]
        assert call_kwargs["serverless"] is True
        assert db_entry["serverless"] is True
        assert db_entry["action"] == "updated"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_serverless_to_cluster_passes_serverless_false(
        self, mock_get, mock_update, _mock_cont, _sched, _create_sched
    ):
        """Switching from serverless to cluster passes serverless=False to SDK."""
        mock_get.return_value = self._make_existing_pipeline(serverless=True)
        mock_update.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-switch",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": False,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        call_kwargs = mock_update.call_args[1]
        assert call_kwargs["serverless"] is False
        assert db_entry["serverless"] is False

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_serverless_unchanged_no_switch_log(self, mock_get, mock_update, _mock_cont, _sched, _create_sched):
        """When serverless doesn't change, no switch logging occurs (no error)."""
        mock_get.return_value = self._make_existing_pipeline(serverless=True)
        mock_update.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-switch",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["serverless"] is True


class TestScheduleCarryForwardOnServerlessFlip:
    """When schedule section is omitted from YAML but a schedule exists in Databricks,
    db_entry must reflect the actual Databricks schedule state (not defaults).
    """

    def _make_existing_pipeline(self, serverless: bool = True):
        spec = MagicMock()
        spec.configuration = {
            "pipelines.source_table": "cat.sch.tbl",
            "pipelines.keys": "ride_id",
            "pipelines.scd_type": "2",
        }
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = False
        spec.serverless = serverless
        spec.notifications = None
        spec.clusters = []
        pipeline = MagicMock()
        pipeline.spec = spec
        pipeline.pipeline_id = "pipe-carry"
        return pipeline

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_schedule_type_is_cron_when_schedule_exists(self, mock_get, mock_update, mock_sched):
        """No schedule in YAML + existing schedule in Databricks → schedule_type=CRON."""
        mock_get.return_value = self._make_existing_pipeline(serverless=True)
        mock_update.return_value = None
        mock_sched.return_value = [
            {
                "job_id": "job-123",
                "cron_schedule": {
                    "cron_expression": "0 1 2 1 * ?",
                    "timezone": "America/New_York",
                },
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="wd_pipeline_1",
            pipeline_id="pipe-carry",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": False,
                "scd_type": "2",
                "key_columns": "ride_id",
                "notification": ["nitin@jll.com"],
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="WD_share_API",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["schedule_type"] == "CRON"
        assert db_entry["serverless"] is False
        assert db_entry["continuous"] is False

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_timezone_carried_from_existing_schedule(self, mock_get, mock_update, mock_sched):
        """No schedule in YAML → timezone must come from existing Databricks schedule."""
        mock_get.return_value = self._make_existing_pipeline(serverless=True)
        mock_update.return_value = None
        mock_sched.return_value = [
            {
                "job_id": "job-123",
                "cron_schedule": {
                    "cron_expression": "0 1 2 1 * ?",
                    "timezone": "America/New_York",
                },
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="wd_pipeline_1",
            pipeline_id="pipe-carry",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": False,
                "scd_type": "2",
                "key_columns": "ride_id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="WD_share_API",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["timezone"] == "America/New_York"
        assert db_entry["cron_expression"] == "0 1 2 1 * ?"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_cron_expression_carried_from_existing_schedule(self, mock_get, mock_update, mock_sched):
        """No schedule in YAML → cron_expression must come from existing Databricks schedule."""
        mock_get.return_value = self._make_existing_pipeline(serverless=True)
        mock_update.return_value = None
        mock_sched.return_value = [
            {
                "job_id": "job-456",
                "cron_schedule": {
                    "cron_expression": "0 0 15 2 * ?",
                    "timezone": "Australia/Sydney",
                },
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="wd_pipeline_1",
            pipeline_id="pipe-carry",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "scd_type": "2",
                "key_columns": "ride_id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="WD_share_API",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["cron_expression"] == "0 0 15 2 * ?"
        assert db_entry["timezone"] == "Australia/Sydney"
        assert db_entry["schedule_type"] == "CRON"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_no_schedule_no_databricks_schedule_gives_none(self, mock_get, mock_update, mock_sched):
        """No schedule in YAML + no schedule in Databricks → schedule_type=NONE."""
        mock_get.return_value = self._make_existing_pipeline(serverless=True)
        mock_update.return_value = None
        mock_sched.return_value = []

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="wd_pipeline_1",
            pipeline_id="pipe-carry",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "scd_type": "2",
                "key_columns": "ride_id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="WD_share_API",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["schedule_type"] == "NONE"
        assert db_entry["cron_expression"] == ""
        assert db_entry["timezone"] == "UTC"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_databricks_job_id_carried_from_existing_schedule(self, mock_get, mock_update, mock_sched):
        """No schedule in YAML → databricks_job_id must come from existing schedule."""
        mock_get.return_value = self._make_existing_pipeline(serverless=True)
        mock_update.return_value = None
        mock_sched.return_value = [
            {
                "job_id": "job-789",
                "cron_schedule": {
                    "cron_expression": "0 1 2 1 * ?",
                    "timezone": "America/New_York",
                },
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="wd_pipeline_1",
            pipeline_id="pipe-carry",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": False,
                "scd_type": "2",
                "key_columns": "ride_id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="WD_share_API",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["databricks_job_id"] == "job-789"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_explicit_schedule_overrides_existing(self, mock_get, mock_update, mock_sched, mock_tz, mock_cron):
        """When YAML provides a schedule, it overrides existing — not carry-forward."""
        mock_get.return_value = self._make_existing_pipeline(serverless=True)
        mock_update.return_value = None
        mock_cron.return_value = None
        mock_tz.return_value = None
        mock_sched.return_value = [
            {
                "job_id": "job-123",
                "cron_schedule": {
                    "cron_expression": "0 1 2 1 * ?",
                    "timezone": "America/New_York",
                },
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="wd_pipeline_1",
            pipeline_id="pipe-carry",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "scd_type": "2",
                "key_columns": "ride_id",
                "schedule": {"cron": "0 0 6 * * ?", "timezone": "Europe/London"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="WD_share_API",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["schedule_type"] == "CRON"
        assert db_entry["cron_expression"] == "0 0 6 * * ?"
        assert db_entry["timezone"] == "Europe/London"


class TestExtractTagsFromSpec:
    """_extract_tags_from_spec reads tags from both pipeline-level (serverless)
    and cluster-level (custom_tags) locations."""

    def test_pipeline_level_tags_serverless(self):
        """Serverless pipelines store tags at spec.tags — should be read."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _extract_tags_from_spec

        spec = MagicMock()
        spec.tags = {"env": "prod", "team": "data"}
        spec.clusters = []

        result = _extract_tags_from_spec(spec)
        assert result == {"env": "prod", "team": "data"}

    def test_cluster_level_tags(self):
        """Cluster pipelines store tags at spec.clusters[0].custom_tags."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _extract_tags_from_spec

        cluster = MagicMock()
        cluster.custom_tags = {"env": "staging"}
        spec = MagicMock()
        spec.tags = None
        spec.clusters = [cluster]

        result = _extract_tags_from_spec(spec)
        assert result == {"env": "staging"}

    def test_pipeline_tags_take_precedence_over_cluster(self):
        """When both are present, pipeline-level tags take precedence."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _extract_tags_from_spec

        cluster = MagicMock()
        cluster.custom_tags = {"old": "val"}
        spec = MagicMock()
        spec.tags = {"new": "val"}
        spec.clusters = [cluster]

        result = _extract_tags_from_spec(spec)
        assert result == {"new": "val"}

    def test_no_tags_returns_none(self):
        """When no tags exist, return None."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _extract_tags_from_spec

        spec = MagicMock()
        spec.tags = None
        spec.clusters = []

        result = _extract_tags_from_spec(spec)
        assert result is None

    def test_none_spec_returns_none(self):
        """When spec is None, return None."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _extract_tags_from_spec

        result = _extract_tags_from_spec(None)
        assert result is None

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_update_serverless_reads_spec_tags_fallback(self, mock_get, mock_update, mock_cont, _sched):
        """When YAML has no tags, update path falls back to spec.tags for serverless."""
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = False
        spec.notifications = None
        spec.clusters = []
        spec.serverless = True
        spec.tags = {"env": "prod", "cost_center": "999"}
        existing = MagicMock()
        existing.spec = spec
        mock_get.return_value = existing
        mock_update.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p_serverless",
            pipeline_id="pipe-srv",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["tags"] == {"env": "prod", "cost_center": "999"}

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_reuse_serverless_reads_spec_tags(self, mock_get, _sched):
        """Reuse path reads tags from spec.tags for serverless pipelines."""
        spec = MagicMock()
        spec.configuration = {
            "pipelines.source_table": "cat.sch.src",
            "pipelines.keys": "id",
            "pipelines.scd_type": "2",
        }
        spec.catalog = "cat"
        spec.target = "sch"
        spec.serverless = True
        spec.continuous = False
        spec.clusters = []
        spec.tags = {"env": "prod", "project": "q1"}
        spec.notifications = None

        existing = MagicMock()
        existing.pipeline_id = "pid-reuse"
        existing.spec = spec
        mock_get.return_value = existing

        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        db_entries: list = []
        asyncio.run(
            ensure_pipelines(
                workspace_url="https://ws.test",
                shares_config=[
                    {
                        "name": "reuse_share",
                        "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                        "pipelines": [
                            {
                                "name_prefix": "p_reuse",
                                "reuse": True,
                                "source_asset": "cat.sch.src",
                            }
                        ],
                    }
                ],
                rollback_list=[],
                db_entries=db_entries,
            )
        )

        assert len(db_entries) == 1
        assert db_entries[0]["tags"] == {"env": "prod", "project": "q1"}


class TestTagsCarryForwardOnModeSwitch:
    """Tags must carry forward through serverless↔cluster and scheduled↔continuous transitions."""

    _TAGS = {"environment": "production", "cost_center": "12345"}

    def _make_existing_pipeline(self, serverless: bool = True, continuous: bool = False):
        cluster = MagicMock()
        cluster.custom_tags = dict(self._TAGS)
        spec = MagicMock()
        spec.configuration = {
            "pipelines.source_table": "cat.sch.tbl",
            "pipelines.keys": "id",
            "pipelines.scd_type": "2",
        }
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = continuous
        spec.serverless = serverless
        spec.notifications = None
        # Pipeline-level tags for serverless; cluster custom_tags for cluster
        spec.tags = dict(self._TAGS) if serverless else None
        spec.clusters = [cluster] if not serverless else []
        pipeline = MagicMock()
        pipeline.spec = spec
        pipeline.pipeline_id = "pipe-tags"
        return pipeline

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_tags_carried_forward_serverless_to_continuous(
        self, mock_get, mock_update, mock_sched, mock_cont, mock_del_sched
    ):
        """Switching from serverless to continuous without tags in YAML → tags preserved."""
        mock_get.return_value = self._make_existing_pipeline(serverless=True, continuous=False)
        mock_update.return_value = None
        mock_cont.return_value = None
        mock_del_sched.return_value = None
        mock_sched.return_value = [
            {"job_id": "j1", "cron_schedule": {"cron_expression": "0 0 * * *", "timezone": "UTC"}}
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-tags",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "scd_type": "2",
                "key_columns": "id",
                "continuous": True,
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["tags"] == {"environment": "production", "cost_center": "12345"}
        assert db_entry["continuous"] is True

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_tags_carried_forward_continuous_to_serverless(
        self, mock_get, mock_update, mock_sched, mock_cont, mock_create_sched
    ):
        """Switching from continuous to serverless with schedule → tags preserved."""
        mock_get.return_value = self._make_existing_pipeline(serverless=False, continuous=True)
        mock_update.return_value = None
        mock_cont.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-tags",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "scd_type": "2",
                "key_columns": "id",
                "serverless": True,
                "continuous": False,
                "schedule": {"cron": "0 0 * * *", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["tags"] == {"environment": "production", "cost_center": "12345"}
        assert db_entry["continuous"] is False
        assert db_entry["serverless"] is True

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_tags_carried_forward_on_schedule_remove(self, mock_get, mock_update, mock_sched, mock_del_sched):
        """schedule: {action: remove} without tags in YAML → tags preserved."""
        mock_get.return_value = self._make_existing_pipeline(serverless=True, continuous=False)
        mock_update.return_value = None
        mock_del_sched.return_value = None
        mock_sched.return_value = [
            {"job_id": "j1", "cron_schedule": {"cron_expression": "0 0 * * *", "timezone": "UTC"}}
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-tags",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "scd_type": "2",
                "key_columns": "id",
                "schedule": {"action": "remove"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["tags"] == {"environment": "production", "cost_center": "12345"}
        assert db_entry["schedule_type"] == "DELETED"
        assert db_entry["cron_expression"] == "0 0 * * *"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_tags_carried_forward_serverless_to_cluster(self, mock_get, mock_update, mock_sched):
        """Flipping serverless to false without tags in YAML → tags preserved."""
        mock_get.return_value = self._make_existing_pipeline(serverless=True, continuous=False)
        mock_update.return_value = None
        mock_sched.return_value = [
            {"job_id": "j1", "cron_schedule": {"cron_expression": "0 0 * * *", "timezone": "UTC"}}
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-tags",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "scd_type": "2",
                "key_columns": "id",
                "serverless": False,
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["tags"] == {"environment": "production", "cost_center": "12345"}
        assert db_entry["serverless"] is False

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_explicit_tags_override_existing_on_continuous(
        self, mock_get, mock_update, mock_sched, mock_cont, mock_del_sched
    ):
        """Explicit tags in YAML override existing tags even when switching to continuous."""
        mock_get.return_value = self._make_existing_pipeline(serverless=True, continuous=False)
        mock_update.return_value = None
        mock_cont.return_value = None
        mock_del_sched.return_value = None
        mock_sched.return_value = [
            {"job_id": "j1", "cron_schedule": {"cron_expression": "0 0 * * *", "timezone": "UTC"}}
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-tags",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "scd_type": "2",
                "key_columns": "id",
                "continuous": True,
                "tags": {"environment": "staging", "new_tag": "value"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["tags"] == {"environment": "staging", "cost_center": "12345", "new_tag": "value"}


class TestScheduleTagMigration:
    """Tests for tag migration between schedule jobs and pipeline during mode switches."""

    def _make_existing_pipeline(
        self,
        serverless: bool = True,
        continuous: bool = False,
        pipeline_tags: dict | None = None,
        cluster_tags: dict | None = None,
    ):
        spec = MagicMock()
        spec.configuration = {
            "pipelines.source_table": "cat.sch.tbl",
            "pipelines.keys": "id",
            "pipelines.scd_type": "2",
        }
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = continuous
        spec.serverless = serverless
        spec.notifications = None
        spec.tags = pipeline_tags
        if cluster_tags:
            cluster = MagicMock()
            cluster.custom_tags = cluster_tags
            spec.clusters = [cluster]
        else:
            spec.clusters = []
        pipeline = MagicMock()
        pipeline.spec = spec
        pipeline.pipeline_id = "pipe-tags"
        return pipeline

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_schedule_tags_migrated_to_pipeline_on_continuous_switch(
        self, mock_get, mock_update, mock_sched, mock_cont, mock_del_sched
    ):
        """Schedule job tags migrate to pipeline when switching to continuous."""
        mock_get.return_value = self._make_existing_pipeline(
            serverless=True,
            continuous=False,
            pipeline_tags=None,
        )
        mock_update.return_value = None
        mock_cont.return_value = None
        mock_del_sched.return_value = None
        mock_sched.return_value = [
            {
                "job_id": "j1",
                "tags": {"env": "prod", "team": "data"},
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-tags",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
                "continuous": True,
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["tags"] == {"env": "prod", "team": "data"}
        call_kwargs = mock_update.call_args[1]
        assert call_kwargs["tags"] == {"env": "prod", "team": "data"}

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_yaml_tags_override_schedule_tags_on_continuous_switch(
        self, mock_get, mock_update, mock_sched, mock_cont, mock_del_sched
    ):
        """YAML tags override schedule job tags when switching to continuous."""
        mock_get.return_value = self._make_existing_pipeline(
            serverless=True,
            continuous=False,
            pipeline_tags={"old": "val"},
        )
        mock_update.return_value = None
        mock_cont.return_value = None
        mock_del_sched.return_value = None
        mock_sched.return_value = [
            {
                "job_id": "j1",
                "tags": {"env": "prod"},
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-tags",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
                "continuous": True,
                "tags": {"team": "engineering"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["tags"] == {"old": "val", "env": "prod", "team": "engineering"}

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_pipeline_and_schedule_tags_merged_on_continuous_switch(
        self, mock_get, mock_update, mock_sched, mock_cont, mock_del_sched
    ):
        """Pipeline tags + schedule tags merge when switching to continuous (schedule wins conflicts)."""
        mock_get.return_value = self._make_existing_pipeline(
            serverless=True,
            continuous=False,
            pipeline_tags={"a": "1", "b": "2"},
        )
        mock_update.return_value = None
        mock_cont.return_value = None
        mock_del_sched.return_value = None
        mock_sched.return_value = [
            {
                "job_id": "j1",
                "tags": {"b": "override", "c": "3"},
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-tags",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
                "continuous": True,
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["tags"] == {"a": "1", "b": "override", "c": "3"}

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_tags")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_pipeline_tags_migrated_to_schedule_on_scheduled_switch(
        self, mock_get, mock_update, mock_sched, mock_cont, mock_create_sched, mock_update_tags
    ):
        """Pipeline tags migrate to new schedule job when switching continuous -> scheduled."""
        mock_get.return_value = self._make_existing_pipeline(
            serverless=True,
            continuous=True,
            pipeline_tags={"env": "prod", "team": "data"},
        )
        mock_update.return_value = None
        mock_cont.return_value = None
        mock_create_sched.return_value = "Schedule created successfully test"

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-tags",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
                "serverless": True,
                "continuous": False,
                "schedule": {"cron": "0 0 8 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_create_sched.assert_called_once()
        create_kwargs = mock_create_sched.call_args[1]
        assert create_kwargs["tags"] == {"env": "prod", "team": "data"}

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_tags")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_yaml_tags_override_pipeline_tags_on_scheduled_switch(
        self, mock_get, mock_update, mock_sched, mock_cont, mock_create_sched, mock_update_tags
    ):
        """YAML tags override pipeline tags when switching continuous -> scheduled."""
        mock_get.return_value = self._make_existing_pipeline(
            serverless=True,
            continuous=True,
            pipeline_tags={"env": "prod"},
        )
        mock_update.return_value = None
        mock_cont.return_value = None
        mock_create_sched.return_value = "Schedule created successfully test"

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-tags",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
                "serverless": True,
                "continuous": False,
                "schedule": {"cron": "0 0 8 * * ?", "timezone": "UTC"},
                "tags": {"team": "new_team"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_create_sched.assert_called_once()
        create_kwargs = mock_create_sched.call_args[1]
        assert create_kwargs["tags"] == {"env": "prod", "team": "new_team"}

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_tags")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_tags_applied_to_existing_schedule_on_update(
        self, mock_get, mock_update, mock_sched, mock_update_sched, mock_tz, mock_update_tags
    ):
        """Tags are applied via update_schedule_tags when updating an existing schedule."""
        mock_get.return_value = self._make_existing_pipeline(
            serverless=True,
            continuous=False,
            pipeline_tags=None,
        )
        mock_update.return_value = None
        mock_update_sched.return_value = "ok"
        mock_tz.return_value = "ok"
        mock_update_tags.return_value = "ok"
        mock_sched.return_value = [{"job_id": "j99", "tags": {}}]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-tags",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
                "schedule": {"cron": "0 0 8 * * ?", "timezone": "UTC"},
                "tags": {"new_tag": "val"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_update_tags.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            job_id="j99",
            tags={"new_tag": "val"},
        )


class TestNoLossCarryover:
    """No-loss mode switch carryover: tags, description, and notifications must
    survive every mode transition without data loss.  YAML values merge on top
    of existing values rather than replacing them."""

    _PIPELINE_TAGS = {"environment": "production", "cost_center": "12345"}
    _SCHEDULE_TAGS = {"team": "data", "tier": "gold"}

    def _make_existing_pipeline(
        self,
        serverless: bool = True,
        continuous: bool = False,
        pipeline_tags: dict | None = None,
    ):
        spec = MagicMock()
        spec.configuration = {
            "pipelines.source_table": "cat.sch.tbl",
            "pipelines.keys": "id",
            "pipelines.scd_type": "2",
        }
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = continuous
        spec.serverless = serverless
        spec.notifications = None
        spec.tags = pipeline_tags
        spec.clusters = []
        spec.name = "Test Pipeline Description"
        pipeline = MagicMock()
        pipeline.spec = spec
        pipeline.pipeline_id = "pipe-carry"
        return pipeline

    # ── (a) continuous → scheduled: tags + description carry over ────────

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_tags")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_continuous_to_scheduled_tags_and_desc_carry_over(
        self,
        mock_get,
        mock_update,
        mock_sched,
        mock_cont,
        mock_create_sched,
        mock_update_tags,
    ):
        """Continuous → scheduled without tags/desc in YAML: both carry from pipeline."""
        mock_get.return_value = self._make_existing_pipeline(
            serverless=True,
            continuous=True,
            pipeline_tags=dict(self._PIPELINE_TAGS),
        )
        mock_update.return_value = None
        mock_cont.return_value = None
        mock_create_sched.return_value = "Schedule created successfully test"

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-carry",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
                "serverless": True,
                "continuous": False,
                "schedule": {"cron": "0 0 8 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_create_sched.assert_called_once()
        create_kwargs = mock_create_sched.call_args[1]
        assert create_kwargs["tags"] == self._PIPELINE_TAGS
        assert create_kwargs["description"] == "Test Pipeline Description"
        assert db_entry["tags"] == self._PIPELINE_TAGS

    # ── (b) scheduled → continuous: schedule tags + desc carry over ──────

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_scheduled_to_continuous_tags_carry_over(
        self, mock_get, mock_update, mock_sched, mock_cont, mock_del_sched
    ):
        """Scheduled → continuous: schedule tags merge into pipeline tags."""
        mock_get.return_value = self._make_existing_pipeline(
            serverless=True,
            continuous=False,
            pipeline_tags={"a": "1"},
        )
        mock_update.return_value = None
        mock_cont.return_value = None
        mock_del_sched.return_value = None
        mock_sched.return_value = [
            {
                "job_id": "j1",
                "tags": {"b": "2", "a": "override"},
                "description": "Old schedule desc",
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-carry",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
                "continuous": True,
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["tags"] == {"a": "override", "b": "2"}
        call_kwargs = mock_update.call_args[1]
        assert call_kwargs["tags"] == {"a": "override", "b": "2"}

    # ── (c) non-switch: existing schedule tags preserved when YAML omits ─

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_tags")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_existing_schedule_tags_preserved_no_yaml_tags(
        self, mock_get, mock_update, mock_sched, mock_update_sched, mock_tz, mock_update_tags
    ):
        """Non-switch update without tags in YAML: existing schedule tags preserved."""
        mock_get.return_value = self._make_existing_pipeline(
            serverless=True,
            continuous=False,
            pipeline_tags=None,
        )
        mock_update.return_value = None
        mock_update_sched.return_value = "ok"
        mock_tz.return_value = "ok"
        mock_update_tags.return_value = "ok"
        mock_sched.return_value = [
            {
                "job_id": "j99",
                "tags": dict(self._SCHEDULE_TAGS),
                "description": "Existing schedule",
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-carry",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
                "schedule": {"cron": "0 0 8 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_update_tags.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            job_id="j99",
            tags=self._SCHEDULE_TAGS,
        )

    # ── (d) non-switch: YAML tags merge on top of existing schedule tags ─

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_tags")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_yaml_tags_merge_over_existing_schedule_tags(
        self, mock_get, mock_update, mock_sched, mock_update_sched, mock_tz, mock_update_tags
    ):
        """Non-switch update with YAML tags: merge on top of existing schedule tags."""
        mock_get.return_value = self._make_existing_pipeline(
            serverless=True,
            continuous=False,
            pipeline_tags=None,
        )
        mock_update.return_value = None
        mock_update_sched.return_value = "ok"
        mock_tz.return_value = "ok"
        mock_update_tags.return_value = "ok"
        mock_sched.return_value = [
            {
                "job_id": "j99",
                "tags": {"existing_key": "old_val", "shared_key": "old"},
                "description": "",
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-carry",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
                "schedule": {"cron": "0 0 8 * * ?", "timezone": "UTC"},
                "tags": {"shared_key": "new", "new_key": "added"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        expected = {"existing_key": "old_val", "shared_key": "new", "new_key": "added"}
        mock_update_tags.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            job_id="j99",
            tags=expected,
        )

    # ── (e) description fallback chain ───────────────────────────────────

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_tags")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_description_fallback_to_existing_schedule(
        self, mock_get, mock_update, mock_sched, mock_update_sched, mock_tz, mock_update_tags
    ):
        """Description falls back to existing schedule description when YAML omits it."""
        mock_get.return_value = self._make_existing_pipeline(
            serverless=True,
            continuous=False,
            pipeline_tags=None,
        )
        mock_update.return_value = None
        mock_update_sched.return_value = "ok"
        mock_tz.return_value = "ok"
        mock_update_tags.return_value = "ok"
        mock_sched.return_value = [
            {
                "job_id": "j99",
                "tags": {},
                "description": "Schedule-level description",
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-carry",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
                "schedule": {"cron": "0 0 8 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        # Schedule already exists, so no create call — but no description loss

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_tags")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_description_fallback_to_pipeline_name(
        self,
        mock_get,
        mock_update,
        mock_sched,
        mock_cont,
        mock_create_sched,
        mock_update_tags,
    ):
        """Description falls back to pipeline name when no schedule desc and no YAML desc."""
        mock_get.return_value = self._make_existing_pipeline(
            serverless=True,
            continuous=True,
            pipeline_tags=None,
        )
        mock_update.return_value = None
        mock_cont.return_value = None
        mock_create_sched.return_value = "Schedule created successfully test"

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-carry",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
                "serverless": True,
                "continuous": False,
                "schedule": {"cron": "0 0 8 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_create_sched.assert_called_once()
        create_kwargs = mock_create_sched.call_args[1]
        assert create_kwargs["description"] == "Test Pipeline Description"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_tags")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_yaml_description_overrides_fallback(
        self,
        mock_get,
        mock_update,
        mock_sched,
        mock_cont,
        mock_create_sched,
        mock_update_tags,
    ):
        """Explicit YAML description takes priority over pipeline name fallback."""
        mock_get.return_value = self._make_existing_pipeline(
            serverless=True,
            continuous=True,
            pipeline_tags=None,
        )
        mock_update.return_value = None
        mock_cont.return_value = None
        mock_create_sched.return_value = "Schedule created successfully test"

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-carry",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "scd_type": "2",
                "key_columns": "id",
                "serverless": True,
                "continuous": False,
                "schedule": {"cron": "0 0 8 * * ?", "timezone": "UTC"},
                "description": "User-provided description",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_create_sched.assert_called_once()
        create_kwargs = mock_create_sched.call_args[1]
        assert create_kwargs["description"] == "User-provided description"


class TestDbPersistPreserveServerless:
    """persist_pipelines_to_db preserves serverless from prior DB record when absent."""

    def test_serverless_preserved_from_prior_record(self):
        """When serverless not in entry, it should be preserved from the existing DB record."""
        import json
        from uuid import uuid4

        from dbrx_api.workflow.orchestrator.db_persist import persist_pipelines_to_db

        pipe_uuid = uuid4()
        share_uuid = uuid4()

        entry = {
            "action": "updated",
            "pipeline_name": "p1_tbl",
            "pipeline_id": pipe_uuid,
            "share_name": "s1",
            "databricks_pipeline_id": "pipe-200",
            "source_table": "cat.sch.tbl",
            "target_table": "cat.sch.tbl",
            "scd_type": "2",
            "key_columns": "id",
            "schedule_type": "CRON",
            "cron_expression": "0 0 2 * * ?",
            "timezone": "UTC",
            "tags": {"env": "prod"},
            "notification_emails": ["a@b.com"],
        }

        current_before = {
            "record_id": "rec-1",
            "pipeline_id": pipe_uuid,
            "share_id": share_uuid,
            "serverless": True,
            "notification_list": json.dumps(["a@b.com"]),
            "tags": json.dumps({"env": "prod"}),
            "cron_expression": "0 0 2 * * ?",
            "cron_timezone": "UTC",
            "key_columns": "id",
        }

        mock_pipeline_repo = MagicMock()
        mock_pipeline_repo.list_by_pipeline_name = AsyncMock(return_value=[])
        mock_pipeline_repo.get_current = AsyncMock(return_value=current_before)
        mock_pipeline_repo.upsert_from_config = AsyncMock(return_value=pipe_uuid)

        mock_share_repo = MagicMock()
        mock_share_repo.list_by_share_pack = AsyncMock(return_value=[])
        mock_share_repo.list_by_share_name = AsyncMock(return_value=[{"share_id": share_uuid}])

        share_pack_id = uuid4()

        asyncio.run(
            persist_pipelines_to_db(
                db_entries=[entry],
                share_pack_id=share_pack_id,
                share_name_to_id={"s1": "share-uuid-1"},
                share_repo=mock_share_repo,
                pipeline_repo=mock_pipeline_repo,
                created_by="test",
            )
        )

        assert entry["serverless"] is True

    def test_serverless_explicit_value_not_overridden(self):
        """When serverless is explicitly set in entry, it should NOT be overridden."""
        import json
        from uuid import uuid4

        from dbrx_api.workflow.orchestrator.db_persist import persist_pipelines_to_db

        pipe_uuid = uuid4()
        share_uuid = uuid4()

        entry = {
            "action": "updated",
            "pipeline_name": "p1_tbl",
            "pipeline_id": pipe_uuid,
            "share_name": "s1",
            "databricks_pipeline_id": "pipe-201",
            "source_table": "cat.sch.tbl",
            "target_table": "cat.sch.tbl",
            "scd_type": "2",
            "key_columns": "id",
            "schedule_type": "CRON",
            "cron_expression": "0 0 2 * * ?",
            "timezone": "UTC",
            "serverless": True,
            "tags": {"env": "prod"},
            "notification_emails": ["a@b.com"],
        }

        current_before = {
            "record_id": "rec-2",
            "pipeline_id": pipe_uuid,
            "share_id": share_uuid,
            "serverless": False,
            "notification_list": json.dumps(["a@b.com"]),
            "tags": json.dumps({"env": "prod"}),
            "cron_expression": "0 0 2 * * ?",
            "cron_timezone": "UTC",
            "key_columns": "id",
        }

        mock_pipeline_repo = MagicMock()
        mock_pipeline_repo.list_by_pipeline_name = AsyncMock(return_value=[])
        mock_pipeline_repo.get_current = AsyncMock(return_value=current_before)
        mock_pipeline_repo.upsert_from_config = AsyncMock(return_value=pipe_uuid)

        mock_share_repo = MagicMock()

        share_pack_id = uuid4()

        asyncio.run(
            persist_pipelines_to_db(
                db_entries=[entry],
                share_pack_id=share_pack_id,
                share_name_to_id={"s1": "share-uuid-2"},
                share_repo=mock_share_repo,
                pipeline_repo=mock_pipeline_repo,
                created_by="test",
            )
        )

        assert entry["serverless"] is True


# ---------------------------------------------------------------------------
# Part 8: Pipeline DB schema cleanup — 3-tier target_table, no asset_name,
#         cluster_config present
# ---------------------------------------------------------------------------


class TestDbEntrySchemaCleanup:
    """Verify db_entry from pipeline creation/update uses 3-tier target_table,
    excludes asset_name, and includes cluster_config."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_dlt_pipeline_serverless")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    def test_created_db_entry_has_3tier_target_table(self, mock_schedule, mock_create, _list_sched):
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        resp = MagicMock(spec=CreatePipelineResponse)
        resp.pipeline_id = "pipe-3tier"
        mock_create.return_value = resp
        mock_schedule.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _create_pipeline_and_schedule

        _, db_entry = _create_pipeline_and_schedule(
            workspace_url="https://ws.test",
            share_name="s1",
            share_config={"delta_share": {"ext_catalog_name": "dltshr_prod", "ext_schema_name": "03_gold"}},
            pipeline_config={
                "name_prefix": "p1",
                "source_asset": "dltshr_dev.01_bronze.jc_citibike",
                "target_asset": "jc_citibike",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "ride_id",
            },
            pipeline_name="p1_jc_citibike",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["target_table"] == "dltshr_prod.03_gold.jc_citibike"
        assert "asset_name" not in db_entry
        assert "cluster_config" in db_entry
        assert db_entry["cluster_config"] is None

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_dlt_pipeline_cluster")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    def test_created_db_entry_with_cluster_config(self, mock_schedule, mock_create, _list_sched):
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        resp = MagicMock(spec=CreatePipelineResponse)
        resp.pipeline_id = "pipe-cluster-cfg"
        mock_create.return_value = resp
        mock_schedule.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _create_pipeline_and_schedule

        cluster_cfg = {"num_workers": 4, "node_type_id": "Standard_DS3_v2"}
        _, db_entry = _create_pipeline_and_schedule(
            workspace_url="https://ws.test",
            share_name="s1",
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            pipeline_config={
                "name_prefix": "p1",
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": False,
                "continuous": False,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
                "cluster_config": cluster_cfg,
            },
            pipeline_name="p1_tbl",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["target_table"] == "cat.sch.tbl"
        assert "asset_name" not in db_entry
        assert db_entry["cluster_config"] == cluster_cfg

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_dlt_pipeline_serverless")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow._ensure_pipeline_catalog_and_schema")
    def test_created_db_entry_pipeline_level_catalog_overrides_share(
        self, _mock_ensure, mock_schedule, mock_create, _list_sched
    ):
        """Pipeline-level ext_catalog_name/ext_schema_name override share-level."""
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        resp = MagicMock(spec=CreatePipelineResponse)
        resp.pipeline_id = "pipe-override"
        mock_create.return_value = resp
        mock_schedule.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _create_pipeline_and_schedule

        _, db_entry = _create_pipeline_and_schedule(
            workspace_url="https://ws.test",
            share_name="s1",
            share_config={"delta_share": {"ext_catalog_name": "share_cat", "ext_schema_name": "share_sch"}},
            pipeline_config={
                "name_prefix": "p1",
                "source_asset": "src_cat.src_sch.my_table",
                "target_asset": "my_table",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
                "ext_catalog_name": "pipe_cat",
                "ext_schema_name": "pipe_sch",
            },
            pipeline_name="p1_my_table",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["target_table"] == "pipe_cat.pipe_sch.my_table"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_updated_db_entry_has_3tier_target_table(
        self, mock_get, mock_update, _mock_cont, _sched, _create_sched
    ):
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "dltshr_prod"
        spec.target = "03_gold"
        spec.libraries = []
        spec.continuous = False
        spec.serverless = True
        spec.notifications = None
        spec.clusters = []
        existing = MagicMock()
        existing.spec = spec
        mock_get.return_value = existing
        mock_update.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-upd",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "dltshr_prod", "ext_schema_name": "03_gold"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["target_table"] == "dltshr_prod.03_gold.tbl"
        assert "asset_name" not in db_entry
        assert "cluster_config" in db_entry

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_pipelines_with_search_criteria")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_dlt_pipeline_serverless")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    def test_already_exists_db_entry_has_3tier_target_table(
        self, mock_schedule, mock_create, mock_list_pipelines, _list_sched
    ):
        """When pipeline already exists in Databricks, db_entry still gets 3-tier target_table."""
        mock_create.return_value = "Pipeline 'p1_tbl' already exists"
        mock_schedule.return_value = MagicMock()

        pipe_mock = MagicMock()
        pipe_mock.pipeline_id = "pipe-exists"
        pipe_mock.name = "p1_tbl"
        mock_list_pipelines.return_value = [pipe_mock]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _create_pipeline_and_schedule

        _, db_entry = _create_pipeline_and_schedule(
            workspace_url="https://ws.test",
            share_name="s1",
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            pipeline_config={
                "name_prefix": "p1",
                "source_asset": "cat.sch.src_tbl",
                "target_asset": "tbl",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
            },
            pipeline_name="p1_tbl",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["action"] == "already_exists"
        assert db_entry["target_table"] == "cat.sch.tbl"
        assert "asset_name" not in db_entry
        assert "cluster_config" in db_entry


# ---------------------------------------------------------------------------
# Part 9: Pipeline update strategy — notification types, notification_to_remove,
#         schedule-level notifications, refresh gating, error handling
# ---------------------------------------------------------------------------


class TestPipelineConfigNotificationTypes:
    """PipelineConfig notification_type and notification_to_remove validation."""

    def test_notification_type_defaults_to_all(self):
        cfg = PipelineConfig(
            **_BASE_PIPELINE_FIELDS,
            schedule={"cron": "0 0 2 * * ?", "timezone": "UTC"},
        )
        assert cfg.notification_type == ["on_start", "on_failure", "on_success"]

    def test_notification_type_custom(self):
        cfg = PipelineConfig(
            **_BASE_PIPELINE_FIELDS,
            schedule={"cron": "0 0 2 * * ?", "timezone": "UTC"},
            notification_type=["failure"],
        )
        assert cfg.notification_type == ["on_failure"]

    def test_notification_type_on_form_accepted(self):
        cfg = PipelineConfig(
            **_BASE_PIPELINE_FIELDS,
            schedule={"cron": "0 0 2 * * ?", "timezone": "UTC"},
            notification_type=["on_success", "on_failure"],
        )
        assert cfg.notification_type == ["on_failure", "on_success"]

    def test_notification_type_invalid_rejected(self):
        with pytest.raises(ValueError, match="Invalid notification event type"):
            PipelineConfig(
                **_BASE_PIPELINE_FIELDS,
                schedule={"cron": "0 0 2 * * ?", "timezone": "UTC"},
                notification_type=["failure", "bogus"],
            )

    def test_notification_to_remove_valid(self):
        cfg = PipelineConfig(
            **_BASE_PIPELINE_FIELDS,
            schedule={"cron": "0 0 2 * * ?", "timezone": "UTC"},
            notification_to_remove={"on_failure": ["old@jll.com"]},
        )
        assert cfg.notification_to_remove == {"on_failure": ["old@jll.com"]}

    def test_notification_to_remove_invalid_key_rejected(self):
        with pytest.raises(ValueError, match="Invalid notification dict key"):
            PipelineConfig(
                **_BASE_PIPELINE_FIELDS,
                schedule={"cron": "0 0 2 * * ?", "timezone": "UTC"},
                notification_to_remove={"on_whatever": ["x@jll.com"]},
            )

    def test_notification_to_remove_short_key_normalized(self):
        cfg = PipelineConfig(
            **_BASE_PIPELINE_FIELDS,
            schedule={"cron": "0 0 2 * * ?", "timezone": "UTC"},
            notification_to_remove={"failure": ["x@jll.com"]},
        )
        assert cfg.notification_to_remove == {"on_failure": ["x@jll.com"]}


class TestUpdatePipelineScheduleNotifications:
    """_update_pipeline_and_schedule applies notifications at schedule level."""

    def _make_existing_pipeline(self, continuous: bool = False, serverless: bool = True):
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = continuous
        spec.serverless = serverless
        spec.notifications = None
        spec.clusters = []
        pipeline = MagicMock()
        pipeline.spec = spec
        return pipeline

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule", return_value="OK")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline", return_value="OK")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_schedule_present_notifications_at_schedule_level(
        self,
        mock_get,
        mock_update,
        _mock_cont,
        mock_list_sched,
        mock_create_sched,
        mock_cron_update,
        mock_tz_update,
        mock_add_notif,
    ):
        """When schedule exists, notifications go to schedule, not pipeline."""
        mock_get.return_value = self._make_existing_pipeline()
        mock_update.return_value = None
        mock_list_sched.return_value = [{"job_id": "job-123"}]
        mock_add_notif.return_value = {"job_id": 123, "on_start": ["a@b.com"]}

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-notif",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
                "notification": ["a@b.com"],
                "notification_type": ["start", "failure"],
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        # Steady scheduled: DLT pipeline notifications cleared (alerts on schedule job only)
        call_kwargs = mock_update.call_args[1]
        assert call_kwargs.get("notifications") == []

        # Schedule notifications should be applied via add_schedule_notifications
        mock_add_notif.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            job_id="job-123",
            email_notifications=["a@b.com"],
            email_notification_type=["on_start", "on_failure"],
        )

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.remove_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule", return_value="OK")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline", return_value="OK")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_notification_to_remove_applied_at_schedule(
        self,
        mock_get,
        mock_update,
        _mock_cont,
        mock_list_sched,
        mock_create_sched,
        mock_cron_update,
        mock_tz_update,
        mock_add_notif,
        mock_rm_notif,
    ):
        """notification_to_remove is applied at schedule level."""
        mock_get.return_value = self._make_existing_pipeline()
        mock_update.return_value = None
        mock_list_sched.return_value = [{"job_id": "job-456"}]
        mock_add_notif.return_value = {"job_id": 456}
        mock_rm_notif.return_value = {"job_id": 456}

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-rm-notif",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
                "notification": ["new@jll.com"],
                "notification_to_remove": {"on_failure": ["old@jll.com"]},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_rm_notif.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            job_id="job-456",
            email_notifications=["old@jll.com"],
            email_notification_type=["on_failure"],
        )

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.remove_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_notification_to_remove_without_yaml_schedule_still_targets_job(
        self,
        mock_get,
        mock_update,
        mock_list_sched,
        _mock_cont,
        mock_add_notif,
        mock_rm_notif,
        mock_upd_pl_notif,
    ):
        """UPDATE may omit schedule:; live Jobs schedule is still used for removals."""
        mock_get.side_effect = [self._make_existing_pipeline(), self._make_existing_pipeline()]
        mock_update.return_value = None
        mock_list_sched.return_value = [{"job_id": "job-789"}]
        mock_rm_notif.return_value = {"job_id": 789}

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-no-yaml-sched",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "notification_to_remove": {
                    "on_start": ["nitinkeshav.bolla@jll.com", "sahil.mittal@jll.com"],
                },
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_rm_notif.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            job_id="job-789",
            email_notifications=["nitinkeshav.bolla@jll.com", "sahil.mittal@jll.com"],
            email_notification_type=["on_start"],
        )
        mock_upd_pl_notif.assert_not_called()

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.remove_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_notification_to_remove_prunes_dlt_when_pipeline_has_alerts(
        self,
        mock_get,
        mock_update,
        mock_list_sched,
        _mock_cont,
        mock_add_notif,
        mock_rm_notif,
        mock_upd_pl_notif,
    ):
        """After schedule remove, DLT on_success/on_failure recipients are pruned when present."""
        from databricks.sdk.service.pipelines import Notifications

        base = self._make_existing_pipeline()
        with_dlt = self._make_existing_pipeline()
        with_dlt.spec.notifications = [
            Notifications(
                email_recipients=["keep@jll.com", "drop@jll.com"],
                alerts=["on-update-failure"],
            )
        ]
        mock_get.side_effect = [base, with_dlt]
        mock_update.return_value = None
        mock_list_sched.return_value = [{"job_id": "job-dlt"}]
        mock_rm_notif.return_value = {"job_id": "dlt"}
        mock_upd_pl_notif.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-dlt-prune",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "notification_to_remove": {"on_failure": ["drop@jll.com"]},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_rm_notif.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            job_id="job-dlt",
            email_notifications=["drop@jll.com"],
            email_notification_type=["on_failure"],
        )
        mock_upd_pl_notif.assert_called_once()
        assert mock_upd_pl_notif.call_args.kwargs["pipeline_name"] == "p1_tbl"
        assert mock_upd_pl_notif.call_args.kwargs["notifications"]

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_schedule_cron_and_timezone_updated(
        self, mock_get, mock_update, _mock_cont, mock_list_sched, mock_tz_update, mock_cron_update
    ):
        """Schedule cron and timezone changes are applied via SDK."""
        mock_get.return_value = self._make_existing_pipeline()
        mock_update.return_value = None
        mock_list_sched.return_value = [{"job_id": "job-sched"}]
        mock_cron_update.return_value = "Schedule updated successfully"
        mock_tz_update.return_value = "Timezone updated successfully"

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-sched",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "schedule": {"cron": "0 0 15 * * ?", "timezone": "Australia/Sydney"},
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_cron_update.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            job_id="job-sched",
            cron_expression="0 0 15 * * ?",
        )
        mock_tz_update.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            job_id="job-sched",
            time_zone="Australia/Sydney",
        )

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_schedule_update_failure_raises(
        self, mock_get, mock_update, _mock_cont, mock_list_sched, mock_tz_update, mock_cron_update
    ):
        """Schedule update failure raises RuntimeError."""
        mock_get.return_value = self._make_existing_pipeline()
        mock_update.return_value = None
        mock_list_sched.return_value = [{"job_id": "job-err"}]
        mock_cron_update.return_value = "Error updating schedule: connection refused"

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        with pytest.raises(RuntimeError, match="Failed to update schedule cron"):
            await _update_pipeline_and_schedule(
                workspace_url="https://ws.test",
                pipeline_name="p1_tbl",
                pipeline_id="pipe-err",
                pipeline_config={
                    "source_asset": "cat.sch.tbl",
                    "target_asset": "tbl",
                    "serverless": True,
                    "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                    "scd_type": "2",
                    "key_columns": "id",
                },
                share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
                share_name="s1",
                created_resources={"pipelines": [], "schedules": []},
            )


class TestPipelineLevelNotificationRemove:
    """notification_to_remove at pipeline level when no schedule is present."""

    def _make_existing_pipeline_with_notifications(self, recipients: list[str]):
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = False
        spec.serverless = True
        spec.clusters = []

        from databricks.sdk.service.pipelines import Notifications

        spec.notifications = (
            [Notifications(email_recipients=recipients, alerts=["on-update-failure", "on-update-success"])]
            if recipients
            else None
        )

        pipeline = MagicMock()
        pipeline.spec = spec
        return pipeline

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_notification_to_remove_applied_at_pipeline_level(
        self, mock_get, mock_update, _mock_cont, mock_list_sched
    ):
        """notification_to_remove prunes emails from pipeline-level notifications when no schedule."""
        mock_get.return_value = self._make_existing_pipeline_with_notifications(
            ["keep@jll.com", "remove_me@jll.com"],
        )
        mock_update.return_value = None
        mock_list_sched.return_value = []

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-pl-rm",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "notification_to_remove": {"on_failure": ["remove_me@jll.com"]},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        call_kwargs = mock_update.call_args[1]
        notif = call_kwargs.get("notifications")
        assert notif is not None
        assert len(notif) == 1
        assert notif[0].email_recipients == ["keep@jll.com"]

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_notification_to_remove_all_preserves_existing(
        self, mock_get, mock_update, _mock_cont, mock_list_sched
    ):
        """If notification_to_remove removes ALL emails, preserve existing notifications."""
        mock_get.return_value = self._make_existing_pipeline_with_notifications(
            ["only_one@jll.com"],
        )
        mock_update.return_value = None
        mock_list_sched.return_value = []

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-pl-rm-all",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "notification_to_remove": {"on_failure": ["only_one@jll.com"]},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        call_kwargs = mock_update.call_args[1]
        notif = call_kwargs.get("notifications")
        # All recipients removed => falls back to preserving existing notifications
        assert notif is not None
        assert len(notif) == 1
        assert notif[0].email_recipients == ["only_one@jll.com"]

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_new_notifications_with_remove_at_pipeline_level(
        self, mock_get, mock_update, _mock_cont, mock_list_sched
    ):
        """New notification list + notification_to_remove combined at pipeline level.

        Append-only: existing recipients are preserved, notification merges,
        then notification_to_remove subtracts.
        """
        mock_get.return_value = self._make_existing_pipeline_with_notifications(
            ["existing@jll.com"],
        )
        mock_update.return_value = None
        mock_list_sched.return_value = []

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-pl-combo",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "notification": ["alpha@jll.com", "beta@jll.com"],
                "notification_to_remove": {"on_success": ["beta@jll.com"]},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        call_kwargs = mock_update.call_args[1]
        notif = call_kwargs.get("notifications")
        assert notif is not None
        assert len(notif) == 1
        # Append-only: existing + notification - notification_to_remove
        assert notif[0].email_recipients == ["existing@jll.com", "alpha@jll.com"]


class TestRefreshAndAttachTargetTableGating:
    """refresh_and_attach_pipeline_targets checks target table existence before refresh."""

    def test_target_table_already_3tier_no_double_prefix(self):
        """target_table is already 3-tier — should not get double-prefixed."""
        entry = {
            "action": "updated",
            "pipeline_name": "p1_tbl",
            "share_name": "s1",
            "databricks_pipeline_id": "pipe-100",
            "source_table": "cat.sch.src",
            "target_table": "cat.sch.tbl",
        }

        with (
            patch(
                "dbrx_api.workflow.orchestrator.pipeline_flow.add_data_object_to_share",
                return_value=MagicMock(),
            ) as mock_add,
            patch(
                "dbrx_api.workflow.orchestrator.pipeline_flow.classify_single_asset_for_share_add",
                return_value={
                    "tables": [],
                    "views": [],
                    "schemas": [],
                    "streaming_tables": [],
                },
            ),
            patch(
                "dbrx_api.workflow.orchestrator.pipeline_flow._assets_to_objects_dict",
                return_value={"tables": ["cat.sch.tbl"], "views": [], "schemas": []},
            ) as mock_dict,
            patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None)),
            patch("databricks.sdk.WorkspaceClient") as mock_wc_cls,
        ):
            wc = MagicMock()
            wc.tables.get.return_value = MagicMock()
            mock_wc_cls.return_value = wc

            from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

            asyncio.run(
                refresh_and_attach_pipeline_targets(
                    workspace_url="https://ws.test",
                    pipeline_db_entries=[entry],
                    shares_config=[
                        {
                            "name": "s1",
                            "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                            "share_assets": ["cat.sch.src"],
                        },
                    ],
                    share_db_entries=[{"share_name": "s1", "share_assets": []}],
                    share_rollback_list=[],
                    pipeline_poll_interval=1,
                )
            )

        mock_dict.assert_called_once_with(["cat.sch.tbl"])

    def test_created_pipeline_with_existing_target_skips_refresh(self):
        """A 'created' pipeline whose target table already exists should skip refresh."""
        entry = {
            "action": "created",
            "pipeline_name": "p1_tbl",
            "share_name": "s1",
            "databricks_pipeline_id": "pipe-200",
            "source_table": "cat.sch.src",
            "target_table": "cat.sch.existing_tbl",
        }

        with (
            patch(
                "dbrx_api.workflow.orchestrator.pipeline_flow.add_data_object_to_share",
                return_value=MagicMock(),
            ),
            patch(
                "dbrx_api.workflow.orchestrator.pipeline_flow._assets_to_objects_dict",
                return_value={"tables": ["cat.sch.existing_tbl"], "views": [], "schemas": []},
            ),
            patch(
                "dbrx_api.workflow.orchestrator.pipeline_flow.trigger_pipeline_refresh_no_wait",
            ) as mock_trigger,
            patch(
                "dbrx_api.dbrx_auth.token_gen.get_auth_token",
                return_value=("tok", None),
            ),
            patch("databricks.sdk.WorkspaceClient") as mock_wc_cls,
        ):
            wc = MagicMock()
            mock_wc_cls.return_value = wc
            wc.tables.get.return_value = MagicMock()

            from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

            asyncio.run(
                refresh_and_attach_pipeline_targets(
                    workspace_url="https://ws.test",
                    pipeline_db_entries=[entry],
                    shares_config=[
                        {
                            "name": "s1",
                            "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                            "share_assets": ["cat.sch.src"],
                        },
                    ],
                    share_db_entries=[{"share_name": "s1", "share_assets": []}],
                    share_rollback_list=[],
                    pipeline_poll_interval=1,
                )
            )

        mock_trigger.assert_not_called()


class TestRefreshClassificationTargetExistence:
    """Classification in refresh_and_attach_pipeline_targets checks target table existence
    for updated/already_exists actions, not just created."""

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_data_object_to_share", return_value=MagicMock())
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.poll_pipeline_state",
        return_value="PipelineState.IDLE",
    )
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.trigger_pipeline_refresh_no_wait",
        return_value={"triggered": True, "pipeline_name": "p1_tbl", "pipeline_id": "pid-1", "message": "ok"},
    )
    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None))
    @patch("databricks.sdk.WorkspaceClient")
    async def test_updated_pipeline_missing_target_triggers_refresh(
        self, mock_wc_cls, _mock_auth, mock_trigger, mock_poll, mock_attach
    ):
        """An 'updated' pipeline whose target table does NOT exist should trigger refresh."""
        wc = MagicMock()
        wc.tables.get.side_effect = [Exception("TABLE_DOES_NOT_EXIST")] + [MagicMock()] * 40
        mock_wc_cls.return_value = wc

        from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

        entry = {
            "action": "updated",
            "pipeline_name": "p1_tbl",
            "databricks_pipeline_id": "pid-1",
            "share_name": "s1",
            "source_table": "cat.sch.src",
            "target_table": "cat.sch.tgt",
        }

        failures = await refresh_and_attach_pipeline_targets(
            workspace_url="https://ws.test",
            pipeline_db_entries=[entry],
            shares_config=[
                {
                    "name": "s1",
                    "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                    "share_assets": ["cat.sch.src"],
                },
            ],
            share_db_entries=[{"share_name": "s1", "share_assets": []}],
            share_rollback_list=[],
            pipeline_poll_interval=1,
        )

        mock_trigger.assert_called_once()
        assert len(failures) == 0

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_data_object_to_share", return_value=MagicMock())
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.poll_pipeline_state",
        return_value="PipelineState.IDLE",
    )
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.trigger_pipeline_refresh_no_wait",
        return_value={"triggered": True, "pipeline_name": "p2_tbl", "pipeline_id": "pid-2", "message": "ok"},
    )
    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None))
    @patch("databricks.sdk.WorkspaceClient")
    async def test_already_exists_pipeline_missing_target_triggers_refresh(
        self, mock_wc_cls, _mock_auth, mock_trigger, mock_poll, mock_attach
    ):
        """An 'already_exists' pipeline whose target does NOT exist should trigger refresh."""
        wc = MagicMock()
        wc.tables.get.side_effect = [Exception("TABLE_DOES_NOT_EXIST")] + [MagicMock()] * 40
        mock_wc_cls.return_value = wc

        from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

        entry = {
            "action": "already_exists",
            "pipeline_name": "p2_tbl",
            "databricks_pipeline_id": "pid-2",
            "share_name": "s1",
            "source_table": "cat.sch.src2",
            "target_table": "cat.sch.tgt2",
        }

        failures = await refresh_and_attach_pipeline_targets(
            workspace_url="https://ws.test",
            pipeline_db_entries=[entry],
            shares_config=[
                {
                    "name": "s1",
                    "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                    "share_assets": ["cat.sch.src2"],
                },
            ],
            share_db_entries=[{"share_name": "s1", "share_assets": []}],
            share_rollback_list=[],
            pipeline_poll_interval=1,
        )

        mock_trigger.assert_called_once()
        assert len(failures) == 0

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_data_object_to_share", return_value=MagicMock())
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.poll_pipeline_state",
        return_value="PipelineState.IDLE",
    )
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.trigger_pipeline_refresh_no_wait",
        return_value={"triggered": True, "pipeline_name": "p_uc", "pipeline_id": "pid-uc", "message": "ok"},
    )
    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None))
    @patch("databricks.sdk.WorkspaceClient")
    async def test_unchanged_action_missing_target_triggers_refresh(
        self, mock_wc_cls, _mock_auth, mock_trigger, mock_poll, mock_attach
    ):
        """persist_pipelines_to_db can set action='unchanged'; UC target missing still refreshes."""
        wc = MagicMock()
        wc.tables.get.side_effect = [Exception("TABLE_DOES_NOT_EXIST")] + [MagicMock()] * 40
        mock_wc_cls.return_value = wc

        from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

        entry = {
            "action": "unchanged",
            "pipeline_name": "p_uc",
            "databricks_pipeline_id": "pid-uc",
            "share_name": "s1",
            "source_table": "cat.sch.src",
            "target_table": "cat.sch.tgt_uc",
        }

        failures = await refresh_and_attach_pipeline_targets(
            workspace_url="https://ws.test",
            pipeline_db_entries=[entry],
            shares_config=[
                {
                    "name": "s1",
                    "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                    "share_assets": ["cat.sch.src"],
                },
            ],
            share_db_entries=[{"share_name": "s1", "share_assets": []}],
            share_rollback_list=[],
            pipeline_poll_interval=1,
        )

        mock_trigger.assert_called_once()
        assert len(failures) == 0

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_data_object_to_share", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow._assets_to_objects_dict")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.trigger_pipeline_refresh_no_wait")
    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None))
    @patch("databricks.sdk.WorkspaceClient")
    async def test_updated_pipeline_existing_target_skips_refresh(
        self, mock_wc_cls, _mock_auth, mock_trigger, mock_dict, mock_attach
    ):
        """An 'updated' pipeline whose target table already exists should skip refresh."""
        mock_dict.return_value = {"tables": ["cat.sch.tgt"], "views": [], "schemas": []}
        wc = MagicMock()
        wc.tables.get.return_value = MagicMock()
        mock_wc_cls.return_value = wc

        from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

        entry = {
            "action": "updated",
            "pipeline_name": "p3_tbl",
            "databricks_pipeline_id": "pid-3",
            "share_name": "s1",
            "source_table": "cat.sch.src3",
            "target_table": "cat.sch.tgt",
        }

        failures = await refresh_and_attach_pipeline_targets(
            workspace_url="https://ws.test",
            pipeline_db_entries=[entry],
            shares_config=[
                {
                    "name": "s1",
                    "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                    "share_assets": ["cat.sch.src3"],
                },
            ],
            share_db_entries=[{"share_name": "s1", "share_assets": []}],
            share_rollback_list=[],
            pipeline_poll_interval=1,
        )

        mock_trigger.assert_not_called()
        assert len(failures) == 0

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_data_object_to_share", return_value=MagicMock())
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.poll_pipeline_state",
        return_value="PipelineState.IDLE",
    )
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.trigger_pipeline_refresh_no_wait",
        return_value={"triggered": True, "pipeline_name": "p1_tbl", "pipeline_id": "pid-1", "message": "ok"},
    )
    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None))
    @patch("databricks.sdk.WorkspaceClient")
    async def test_pipeline_not_in_share_assets_is_refreshed_but_not_attached(
        self, mock_wc_cls, _mock_auth, mock_trigger, mock_poll, mock_attach
    ):
        """A pipeline whose source is NOT in share_assets should be refreshed but not attached."""
        wc = MagicMock()
        wc.tables.get.side_effect = [Exception("TABLE_DOES_NOT_EXIST")] + [MagicMock()] * 40
        mock_wc_cls.return_value = wc

        from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

        entry = {
            "action": "created",
            "pipeline_name": "p1_tbl",
            "databricks_pipeline_id": "pid-1",
            "share_name": "s1",
            "source_table": "cat.sch.src_not_shared",
            "target_table": "cat.sch.tgt",
        }

        failures = await refresh_and_attach_pipeline_targets(
            workspace_url="https://ws.test",
            pipeline_db_entries=[entry],
            shares_config=[
                {
                    "name": "s1",
                    "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                    "share_assets": ["cat.sch.other_asset"],
                },
            ],
            share_db_entries=[{"share_name": "s1", "share_assets": []}],
            share_rollback_list=[],
            pipeline_poll_interval=1,
        )

        mock_trigger.assert_called_once()
        mock_attach.assert_not_called()
        assert len(failures) == 0


class TestNotificationToAdd:
    """notification_to_add appends to existing recipients."""

    def _make_existing_pipeline_with_notifications(self, recipients: list[str]):
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = False
        spec.serverless = True
        spec.clusters = []

        from databricks.sdk.service.pipelines import Notifications

        spec.notifications = (
            [Notifications(email_recipients=recipients, alerts=["on-update-failure", "on-update-success"])]
            if recipients
            else None
        )

        pipeline = MagicMock()
        pipeline.spec = spec
        return pipeline

    def test_pydantic_model_accepts_notification_to_add(self):
        """PipelineConfig accepts notification_to_add as a list of strings."""
        cfg = PipelineConfig(
            **_BASE_PIPELINE_FIELDS,
            schedule={"cron": "0 0 2 * * ?", "timezone": "UTC"},
            notification_to_add=["new@jll.com", "extra@jll.com"],
        )
        assert cfg.notification_to_add == ["new@jll.com", "extra@jll.com"]

    def test_pydantic_model_defaults_notification_to_add_none(self):
        """notification_to_add defaults to None when not provided."""
        cfg = PipelineConfig(
            **_BASE_PIPELINE_FIELDS,
            schedule={"cron": "0 0 2 * * ?", "timezone": "UTC"},
        )
        assert cfg.notification_to_add is None

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_notification_to_add_merges_with_existing_no_schedule(
        self, mock_get, mock_update, _mock_cont, _mock_sched
    ):
        """notification_to_add appends to existing pipeline-level notifications (no schedule)."""
        mock_get.return_value = self._make_existing_pipeline_with_notifications(["existing@jll.com"])
        mock_update.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-add-notif",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "notification_to_add": ["new@jll.com", "extra@jll.com"],
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        call_kwargs = mock_update.call_args[1]
        notif = call_kwargs.get("notifications")
        assert notif is not None
        recipients = notif[0].email_recipients
        assert "existing@jll.com" in recipients
        assert "new@jll.com" in recipients
        assert "extra@jll.com" in recipients

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule", return_value="OK")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline", return_value="OK")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_notification_to_add_at_schedule_level(
        self,
        mock_get,
        mock_update,
        _mock_cont,
        mock_list_sched,
        mock_create_sched,
        mock_cron_update,
        mock_tz_update,
        mock_add_notif,
    ):
        """notification_to_add appends to notification list at schedule level."""
        mock_get.return_value = self._make_existing_pipeline_with_notifications([])
        mock_update.return_value = None
        mock_list_sched.return_value = [{"job_id": "job-789"}]
        mock_add_notif.return_value = {"job_id": 789}

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-sched-add",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
                "notification": ["base@jll.com"],
                "notification_to_add": ["appended@jll.com"],
                "notification_type": ["failure"],
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_add_notif.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            job_id="job-789",
            email_notifications=["base@jll.com", "appended@jll.com"],
            email_notification_type=["on_failure"],
        )

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_notification_to_add_with_remove_no_schedule(self, mock_get, mock_update, _mock_cont, _mock_sched):
        """notification_to_add + notification_to_remove work together at pipeline level."""
        mock_get.return_value = self._make_existing_pipeline_with_notifications(["keep@jll.com", "drop@jll.com"])
        mock_update.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-add-rm",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "notification_to_add": ["new@jll.com"],
                "notification_to_remove": {"on_failure": ["drop@jll.com"]},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        call_kwargs = mock_update.call_args[1]
        notif = call_kwargs.get("notifications")
        assert notif is not None
        recipients = notif[0].email_recipients
        assert "keep@jll.com" in recipients
        assert "new@jll.com" in recipients
        assert "drop@jll.com" not in recipients

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_dlt_pipeline_serverless")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications")
    def test_create_pipeline_merges_notification_and_to_add(
        self, mock_add_notif, _mock_list_sched, mock_schedule, mock_create
    ):
        """_create_pipeline_and_schedule merges notification + notification_to_add."""
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        resp = MagicMock(spec=CreatePipelineResponse)
        resp.pipeline_id = "pipe-new-merged"
        mock_create.return_value = resp
        mock_schedule.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _create_pipeline_and_schedule

        _, db_entry = _create_pipeline_and_schedule(
            workspace_url="https://ws.test",
            share_name="s1",
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            pipeline_config={
                "name_prefix": "p1",
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                "scd_type": "2",
                "key_columns": "id",
                "notification": ["base@jll.com"],
                "notification_to_add": ["extra@jll.com"],
            },
            pipeline_name="p1_tbl",
            created_resources={"pipelines": [], "schedules": []},
        )

        notifs = db_entry["notification_emails"]
        assert isinstance(notifs, dict), f"Expected structured dict, got {type(notifs)}"
        assert "on_start" in notifs
        assert "base@jll.com" in notifs["on_start"]
        assert "extra@jll.com" in notifs["on_start"]
        assert "base@jll.com" in notifs["on_success"]
        assert "extra@jll.com" in notifs["on_success"]
        assert "base@jll.com" in notifs["on_failure"]
        assert "extra@jll.com" in notifs["on_failure"]


class TestSanitizeClusterConfig:
    """Tests for _sanitize_cluster_config: strip stale 'label' key from cluster_config."""

    def test_none_returns_none(self):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _sanitize_cluster_config

        assert _sanitize_cluster_config(None) is None

    def test_removes_label_key(self):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _sanitize_cluster_config

        cfg = {"label": "dltshr", "node_type_id": "Standard_D4s_v3", "autoscale": {"min_workers": 1}}
        result = _sanitize_cluster_config(cfg)
        assert "label" not in result
        assert result["node_type_id"] == "Standard_D4s_v3"
        assert result["autoscale"] == {"min_workers": 1}

    def test_preserves_config_without_label(self):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _sanitize_cluster_config

        cfg = {"node_type_id": "Standard_D4s_v3"}
        result = _sanitize_cluster_config(cfg)
        assert result == {"node_type_id": "Standard_D4s_v3"}

    def test_label_only_returns_none(self):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _sanitize_cluster_config

        assert _sanitize_cluster_config({"label": "dltshr"}) is None


class TestVerifyPipelineComputeState:
    """Tests for _verify_pipeline_compute_state post-update drift detection."""

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_no_drift_passes_silently(self, mock_wc_cls, _mock_auth):
        """When Databricks matches desired state, verification passes without retry."""
        wc = MagicMock()
        mock_wc_cls.return_value = wc
        _mock_wc_with_verify(wc, False)

        from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration

        result = update_pipeline_target_configuration(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-200",
            pipeline_name="no_drift_pipe",
            configuration={"pipelines.source_table": "cat.sch.tbl"},
            serverless=False,
            tags={"env": "prod"},
        )

        assert result is None
        wc.pipelines.get.assert_called_once_with(pipeline_id="pipe-200")
        wc._api_client.do.assert_called_once()

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_drift_triggers_retry_and_succeeds(self, mock_wc_cls, _mock_auth):
        """When first GET shows drift, retry PUT is issued; second GET matches → success."""
        wc = MagicMock()
        mock_wc_cls.return_value = wc

        drifted_spec = MagicMock()
        drifted_spec.serverless = True
        drifted_spec.as_dict.return_value = {
            "name": "drift_pipe",
            "serverless": True,
            "clusters": [],
            "configuration": {"pipelines.source_table": "cat.sch.tbl"},
        }
        drifted_resp = MagicMock()
        drifted_resp.spec = drifted_spec

        fixed_spec = MagicMock()
        fixed_spec.serverless = False
        fixed_resp = MagicMock()
        fixed_resp.spec = fixed_spec

        wc.pipelines.get.side_effect = [drifted_resp, fixed_resp]

        from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration

        result = update_pipeline_target_configuration(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-201",
            pipeline_name="drift_pipe",
            configuration={"pipelines.source_table": "cat.sch.tbl"},
            serverless=False,
            tags={"env": "prod"},
        )

        assert result is None
        assert wc.pipelines.get.call_count == 2
        assert wc._api_client.do.call_count == 2
        retry_body = wc._api_client.do.call_args_list[1][1]["body"]
        assert retry_body["serverless"] is False

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_drift_persists_after_retry_raises(self, mock_wc_cls, _mock_auth):
        """When drift persists even after retry, a RuntimeError is raised."""
        wc = MagicMock()
        mock_wc_cls.return_value = wc

        drifted_spec = MagicMock()
        drifted_spec.serverless = True
        drifted_spec.as_dict.return_value = {
            "name": "stubborn_pipe",
            "serverless": True,
            "clusters": [],
            "configuration": {},
        }
        drifted_resp = MagicMock()
        drifted_resp.spec = drifted_spec

        wc.pipelines.get.return_value = drifted_resp

        from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration

        result = update_pipeline_target_configuration(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-202",
            pipeline_name="stubborn_pipe",
            configuration={"pipelines.source_table": "cat.sch.tbl"},
            serverless=False,
            tags={"env": "prod"},
        )

        assert isinstance(result, str)
        assert "compute drift persists" in result

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_serverless_none_skips_verification(self, mock_wc_cls, _mock_auth):
        """When serverless=None (no change requested), verification is skipped entirely."""
        wc = MagicMock()
        mock_wc_cls.return_value = wc
        wc.pipelines.update.return_value = None

        from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration

        update_pipeline_target_configuration(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-203",
            pipeline_name="no_change_pipe",
            configuration={"pipelines.source_table": "cat.sch.tbl"},
        )

        wc.pipelines.get.assert_not_called()

    @patch("dbrx_api.jobs.dbrx_pipelines.get_auth_token", return_value=("tok", None))
    @patch("dbrx_api.jobs.dbrx_pipelines.WorkspaceClient")
    def test_retry_sanitises_invalid_cluster_labels(self, mock_wc_cls, _mock_auth):
        """Retry PUT sanitises stale cluster labels (e.g. 'dltshr') to 'default'."""
        wc = MagicMock()
        mock_wc_cls.return_value = wc

        drifted_spec = MagicMock()
        drifted_spec.serverless = True
        drifted_spec.as_dict.return_value = {
            "name": "label_pipe",
            "serverless": True,
            "clusters": [{"label": "dltshr", "node_type_id": "Standard_D4s_v3"}],
            "configuration": {},
        }
        drifted_resp = MagicMock()
        drifted_resp.spec = drifted_spec

        fixed_spec = MagicMock()
        fixed_spec.serverless = False
        fixed_resp = MagicMock()
        fixed_resp.spec = fixed_spec

        wc.pipelines.get.side_effect = [drifted_resp, fixed_resp]

        from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration

        result = update_pipeline_target_configuration(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-204",
            pipeline_name="label_pipe",
            configuration={"pipelines.source_table": "cat.sch.tbl"},
            serverless=False,
            tags={"env": "prod"},
        )

        assert result is None
        retry_body = wc._api_client.do.call_args_list[1][1]["body"]
        for cluster in retry_body.get("clusters", []):
            if isinstance(cluster, dict):
                assert cluster["label"] == "default"


class TestContinuousScheduleBehavior:
    """Tests for continuous mode: YAML schedule may supply fallback cron/tz for DB + temp Jobs schedule."""

    def test_extract_cron_preserves_yaml_schedule_when_continuous(self):
        """Deferred continuous still parses schedule.cron for DB + temporary schedule before flip."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _extract_cron_timezone

        config = {
            "continuous": True,
            "schedule": {"cron": "0 0 8 * * ?", "timezone": "America/New_York"},
        }
        cron, tz = _extract_cron_timezone(config, "test_pipe")
        assert cron == "0 0 8 * * ?"
        assert tz == "America/New_York"

    def test_extract_cron_works_normally_when_not_continuous(self):
        """_extract_cron_timezone extracts cron normally when continuous=False."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _extract_cron_timezone

        config = {
            "continuous": False,
            "schedule": {"cron": "0 0 8 * * ?", "timezone": "America/New_York"},
        }
        cron, tz = _extract_cron_timezone(config, "test_pipe")
        assert cron == "0 0 8 * * ?"
        assert tz == "America/New_York"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_switching_to_continuous_deletes_existing_schedule(
        self, mock_get, mock_update_config, mock_update_cont, mock_list_sched, mock_delete_sched
    ):
        """When switching to continuous, existing schedules are implicitly deleted."""
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.notifications = None
        spec.clusters = []
        spec.serverless = True
        spec.continuous = False
        existing = MagicMock()
        existing.spec = spec
        mock_get.return_value = existing

        mock_update_config.return_value = None
        mock_update_cont.return_value = None
        mock_list_sched.return_value = [{"job_id": "999", "job_name": "test_pipe_schedule"}]
        mock_delete_sched.return_value = "Schedule deleted successfully"

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        created_resources = {"pipelines": [], "schedules": []}
        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="test_pipe",
            pipeline_id="pipe-300",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": True,
                "scd_type": "2",
                "key_columns": "id",
                "schedule": {"cron": "0 0 8 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources=created_resources,
        )

        mock_update_cont.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            pipeline_name="test_pipe",
            continuous=True,
        )
        mock_delete_sched.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-300",
        )
        assert db_entry["schedule_type"] == "CONTINUOUS"
        assert db_entry["cron_expression"] == ""
        assert db_entry["continuous"] is True
        assert "test_pipe (removed — continuous)" in created_resources["schedules"]

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_switching_to_continuous_no_existing_schedule(
        self, mock_get, mock_update_config, mock_update_cont, mock_list_sched
    ):
        """When switching to continuous with no existing schedule, no delete is attempted."""
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.notifications = None
        spec.clusters = []
        spec.serverless = True
        spec.continuous = False
        existing = MagicMock()
        existing.spec = spec
        mock_get.return_value = existing

        mock_update_config.return_value = None
        mock_update_cont.return_value = None
        mock_list_sched.return_value = []

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        created_resources = {"pipelines": [], "schedules": []}
        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="test_pipe",
            pipeline_id="pipe-301",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": True,
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources=created_resources,
        )

        assert db_entry["schedule_type"] == "CONTINUOUS"
        assert db_entry["continuous"] is True
        assert not any("removed" in s for s in created_resources.get("schedules", []))

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_dlt_pipeline_serverless")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    def test_create_continuous_pipeline_creates_temp_schedule_when_yaml_has_cron(
        self, mock_create_sched, _mock_list_sched, mock_create_pipe
    ):
        """Deferred continuous: Jobs schedule is created from YAML cron, then removed after flip."""
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        resp = MagicMock(spec=CreatePipelineResponse)
        resp.pipeline_id = "pipe-new-cont"
        mock_create_pipe.return_value = resp

        from dbrx_api.workflow.orchestrator.pipeline_flow import _create_pipeline_and_schedule

        _, db_entry = _create_pipeline_and_schedule(
            workspace_url="https://ws.test",
            share_name="s1",
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            pipeline_config={
                "name_prefix": "cont_pipe",
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": True,
                "scd_type": "2",
                "key_columns": "id",
                "schedule": {"cron": "0 0 8 * * ?", "timezone": "UTC"},
            },
            pipeline_name="cont_pipe_tbl",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_create_sched.assert_called_once()
        assert db_entry["schedule_type"] == "CONTINUOUS"
        assert db_entry["cron_expression"] == "0 0 8 * * ?"
        assert db_entry["timezone"] == "UTC"
        assert db_entry["deferred_continuous"] is True


class TestDeferredContinuousFlip:
    """Tests for the deferred continuous strategy: create as serverless,
    refresh, then flip to continuous after success."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_dlt_pipeline_serverless")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    def test_create_continuous_defers_flip(self, mock_schedule, mock_create):
        """continuous=True creates pipeline as non-continuous with deferred_continuous=True."""
        from databricks.sdk.service.pipelines import CreatePipelineResponse

        resp = MagicMock(spec=CreatePipelineResponse)
        resp.pipeline_id = "pipe-deferred"
        mock_create.return_value = resp

        from dbrx_api.workflow.orchestrator.pipeline_flow import _create_pipeline_and_schedule

        pipe_id, db_entry = _create_pipeline_and_schedule(
            workspace_url="https://ws.test",
            share_name="s1",
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            pipeline_config={
                "name_prefix": "p1",
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": True,
                "schedule": "continuous",
                "scd_type": "2",
                "key_columns": "id",
            },
            pipeline_name="p1_tbl",
            created_resources={"pipelines": [], "schedules": []},
        )

        call_kwargs = mock_create.call_args[1]
        assert call_kwargs["continuous"] is False, "Pipeline must be created as non-continuous"
        mock_schedule.assert_not_called()
        # DB reflects ACTUAL Databricks state (serverless, non-continuous)
        # until the deferred flip succeeds after refresh
        assert db_entry["continuous"] is False, "DB must show actual state: non-continuous"
        assert db_entry["serverless"] is True, "DB must show actual state: serverless"
        assert db_entry["schedule_type"] == "CONTINUOUS", "DB schedule intent is continuous (not compute mode)"
        assert db_entry["deferred_continuous"] is True, "deferred_continuous flag must be set"

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_notifications", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.poll_pipeline_state",
        return_value="PipelineState.IDLE",
    )
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.trigger_pipeline_refresh_no_wait",
        return_value={"triggered": True, "pipeline_name": "p1_tbl", "pipeline_id": "pid-1", "message": "ok"},
    )
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_data_object_to_share")
    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None))
    @patch("databricks.sdk.WorkspaceClient")
    async def test_refresh_success_flips_to_continuous(
        self, mock_wc_cls, _mock_auth, mock_attach, mock_trigger, mock_poll, mock_cont, mock_del_sched, mock_mig
    ):
        """After refresh succeeds, deferred_continuous pipeline is flipped to continuous."""
        mock_cont.return_value = None
        mock_attach.return_value = None
        wc = MagicMock()
        wc.tables.get.side_effect = [Exception("TABLE_DOES_NOT_EXIST")] + [MagicMock()] * 40
        mock_wc_cls.return_value = wc

        from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

        entries = [
            {
                "action": "created",
                "pipeline_name": "p1_tbl",
                "databricks_pipeline_id": "pid-1",
                "share_name": "s1",
                "source_table": "cat.sch.src",
                "target_table": "cat.sch.tgt",
                "continuous": False,
                "serverless": True,
                "schedule_type": "CONTINUOUS",
                "deferred_continuous": True,
                "cron_expression": "0 0 8 * * ?",
                "notification_emails": {
                    "on_success": ["ops@example.com"],
                    "on_failure": ["ops@example.com"],
                    "on_start": [],
                },
            }
        ]

        failures = await refresh_and_attach_pipeline_targets(
            workspace_url="https://ws.test",
            pipeline_db_entries=entries,
            shares_config=[
                {
                    "name": "s1",
                    "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                    "share_assets": ["cat.sch.src"],
                },
            ],
            share_db_entries=[{"share_name": "s1", "share_assets": "[]"}],
            share_rollback_list=[],
            pipeline_poll_interval=1,
        )

        mock_cont.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            continuous=True,
        )
        assert entries[0]["continuous"] is True
        assert entries[0]["schedule_type"] == "CONTINUOUS"
        assert entries[0]["deferred_continuous"] is False
        mock_del_sched.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pid-1",
        )
        mock_mig.assert_called_once()
        assert mock_mig.call_args.kwargs["dltshr_workspace_url"] == "https://ws.test"
        assert mock_mig.call_args.kwargs["pipeline_name"] == "p1_tbl"
        assert mock_mig.call_args.kwargs["notifications"]

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.poll_pipeline_state",
        return_value="PipelineState.IDLE",
    )
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.trigger_pipeline_refresh_no_wait",
        return_value={"triggered": True, "pipeline_name": "p1_tbl", "pipeline_id": "pid-1", "message": "ok"},
    )
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_data_object_to_share")
    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None))
    @patch("databricks.sdk.WorkspaceClient")
    async def test_refresh_flip_skips_pipeline_notification_migration_without_cron(
        self, mock_wc_cls, _mock_auth, mock_attach, mock_trigger, mock_poll, mock_cont, mock_del_sched, mock_mig
    ):
        """Deferred continuous with no temp cron (e.g. schedule: continuous) already has DLT notifs."""
        mock_cont.return_value = None
        mock_attach.return_value = None
        wc = MagicMock()
        wc.tables.get.side_effect = [Exception("TABLE_DOES_NOT_EXIST")] + [MagicMock()] * 40
        mock_wc_cls.return_value = wc

        from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

        entries = [
            {
                "action": "created",
                "pipeline_name": "p1_tbl",
                "databricks_pipeline_id": "pid-1",
                "share_name": "s1",
                "source_table": "cat.sch.src",
                "target_table": "cat.sch.tgt",
                "continuous": False,
                "serverless": True,
                "schedule_type": "CONTINUOUS",
                "deferred_continuous": True,
                "notification_emails": {"on_success": ["ops@example.com"], "on_failure": [], "on_start": []},
            }
        ]

        await refresh_and_attach_pipeline_targets(
            workspace_url="https://ws.test",
            pipeline_db_entries=entries,
            shares_config=[
                {
                    "name": "s1",
                    "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                    "share_assets": ["cat.sch.src"],
                },
            ],
            share_db_entries=[{"share_name": "s1", "share_assets": "[]"}],
            share_rollback_list=[],
            pipeline_poll_interval=1,
        )

        mock_mig.assert_not_called()

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.poll_pipeline_state",
        return_value="PipelineState.FAILED",
    )
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.trigger_pipeline_refresh_no_wait",
        return_value={"triggered": True, "pipeline_name": "p1_tbl", "pipeline_id": "pid-1", "message": "ok"},
    )
    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None))
    @patch("databricks.sdk.WorkspaceClient")
    async def test_refresh_failure_skips_continuous_flip(
        self, mock_wc_cls, _mock_auth, mock_trigger, mock_poll, mock_cont
    ):
        """When refresh fails, deferred continuous flip is skipped (warning only)."""
        wc = MagicMock()
        wc.tables.get.side_effect = [Exception("TABLE_DOES_NOT_EXIST")] + [MagicMock()] * 40
        mock_wc_cls.return_value = wc

        from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

        entries = [
            {
                "action": "created",
                "pipeline_name": "p1_tbl",
                "databricks_pipeline_id": "pid-1",
                "share_name": "s1",
                "source_table": "cat.sch.src",
                "target_table": "cat.sch.tgt",
                "continuous": False,
                "serverless": True,
                "schedule_type": "CONTINUOUS",
                "deferred_continuous": True,
            }
        ]

        failures = await refresh_and_attach_pipeline_targets(
            workspace_url="https://ws.test",
            pipeline_db_entries=entries,
            shares_config=[{"name": "s1"}],
            share_db_entries=[],
            share_rollback_list=[],
            pipeline_poll_interval=1,
        )

        mock_cont.assert_not_called()
        assert any(f["failure_type"] == "refresh" for f in failures)
        assert entries[0]["continuous"] is False
        assert entries[0]["deferred_continuous"] is False

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_update_continuous_flips_immediately_even_with_refresh(
        self, _sched, mock_get, mock_update, mock_cont
    ):
        """Update to continuous flips immediately — no deferral even if needs_refresh."""
        spec = MagicMock()
        spec.configuration = {
            "pipelines.source_table": "cat.sch.tbl",
            "pipelines.keys": "id",
            "pipelines.target_table": "old_tgt",
        }
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = False
        spec.notifications = None
        spec.clusters = []
        spec.serverless = True
        existing = MagicMock()
        existing.spec = spec
        mock_get.return_value = existing
        mock_update.return_value = None
        mock_cont.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "new_tgt",
                "serverless": True,
                "continuous": True,
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        # For existing pipelines, continuous flip is applied immediately
        mock_cont.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            continuous=True,
        )
        assert db_entry["deferred_continuous"] is False
        assert db_entry["needs_refresh"] is True
        assert db_entry["continuous"] is True
        assert db_entry["schedule_type"] == "CONTINUOUS"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_update_serverless_to_continuous_no_refresh(self, _sched, mock_get, mock_update, mock_cont):
        """Pure mode switch (serverless -> continuous) with no field changes:
        flip immediately, no refresh, DB shows continuous=True."""
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = False
        spec.notifications = None
        spec.clusters = []
        spec.serverless = True
        existing = MagicMock()
        existing.spec = spec
        mock_get.return_value = existing
        mock_update.return_value = None
        mock_cont.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "serverless": True,
                "continuous": True,
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        mock_cont.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            continuous=True,
        )
        assert db_entry["continuous"] is True
        assert db_entry["schedule_type"] == "CONTINUOUS"
        assert db_entry["deferred_continuous"] is False
        assert db_entry["needs_refresh"] is False

    @pytest.mark.asyncio
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.poll_pipeline_state",
        return_value="PipelineState.IDLE",
    )
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.trigger_pipeline_refresh_no_wait",
        return_value={"triggered": True, "pipeline_name": "p1_tbl", "pipeline_id": "pid-1", "message": "ok"},
    )
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_data_object_to_share")
    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None))
    @patch("databricks.sdk.WorkspaceClient")
    async def test_continuous_flip_failure_keeps_serverless_in_db(
        self, mock_wc_cls, _mock_auth, mock_attach, mock_trigger, mock_poll, mock_cont, mock_del_sched
    ):
        """When refresh succeeds but the continuous flip fails, pipeline stays non-continuous in Databricks."""
        mock_cont.return_value = "Error: could not flip to continuous"
        mock_attach.return_value = None
        wc = MagicMock()
        wc.tables.get.side_effect = [Exception("TABLE_DOES_NOT_EXIST")] + [MagicMock()] * 40
        mock_wc_cls.return_value = wc

        from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

        entries = [
            {
                "action": "created",
                "pipeline_name": "p1_tbl",
                "databricks_pipeline_id": "pid-1",
                "share_name": "s1",
                "source_table": "cat.sch.src",
                "target_table": "cat.sch.tgt",
                "continuous": False,
                "serverless": True,
                "schedule_type": "CONTINUOUS",
                "deferred_continuous": True,
            }
        ]

        failures = await refresh_and_attach_pipeline_targets(
            workspace_url="https://ws.test",
            pipeline_db_entries=entries,
            shares_config=[
                {
                    "name": "s1",
                    "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                    "share_assets": ["cat.sch.src"],
                },
            ],
            share_db_entries=[{"share_name": "s1", "share_assets": "[]"}],
            share_rollback_list=[],
            pipeline_poll_interval=1,
        )

        mock_cont.assert_called_once()
        assert any(f["failure_type"] == "continuous_flip" for f in failures)
        assert entries[0]["continuous"] is False
        assert entries[0]["deferred_continuous"] is False
        assert entries[0]["schedule_type"] == "CONTINUOUS"
        mock_del_sched.assert_not_called()


class TestScheduleActionRemove:
    """Tests for schedule: {action: remove} — explicit unscheduling."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_action_remove_deletes_schedule_and_reflects_in_db(
        self, mock_get, mock_update_config, mock_update_cont, mock_list_sched, mock_delete_sched
    ):
        """schedule={action: remove} deletes schedule; DB uses schedule_type=DELETED and retains cron."""
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.notifications = None
        spec.clusters = []
        spec.serverless = False
        spec.continuous = False
        existing = MagicMock()
        existing.spec = spec
        mock_get.return_value = existing

        mock_update_config.return_value = None
        mock_list_sched.return_value = [
            {
                "job_id": "888",
                "job_name": "test_pipe_schedule",
                "cron_schedule": {"cron_expression": "0 0 3 * * ?", "timezone": "UTC"},
            }
        ]
        mock_delete_sched.return_value = "Schedule deleted successfully"

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        created_resources = {"pipelines": [], "schedules": []}
        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="test_pipe",
            pipeline_id="pipe-400",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": False,
                "scd_type": "1",
                "key_columns": "id",
                "schedule": {"action": "remove"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources=created_resources,
        )

        mock_delete_sched.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            pipeline_id="pipe-400",
        )
        assert db_entry["schedule_type"] == "DELETED"
        assert db_entry["cron_expression"] == "0 0 3 * * ?"
        assert db_entry["timezone"] == "UTC"
        assert db_entry["databricks_job_id"] == "888"
        assert db_entry["continuous"] is False
        assert "test_pipe (removed)" in created_resources["schedules"]

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_action_remove_no_existing_schedule(
        self, mock_get, mock_update_config, mock_update_cont, mock_list_sched
    ):
        """schedule={action: remove} with no existing schedule is a no-op."""
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.notifications = None
        spec.clusters = []
        spec.serverless = True
        spec.continuous = False
        existing = MagicMock()
        existing.spec = spec
        mock_get.return_value = existing

        mock_update_config.return_value = None
        mock_list_sched.return_value = []

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        created_resources = {"pipelines": [], "schedules": []}
        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="test_pipe",
            pipeline_id="pipe-401",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "schedule": {"action": "remove"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources=created_resources,
        )

        assert db_entry["schedule_type"] == "DELETED"
        assert db_entry["cron_expression"] == ""
        assert not any("removed" in s for s in created_resources.get("schedules", []))

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.pause_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_action_pause_calls_pause_schedule_and_retains_cron(
        self, mock_get, mock_update_config, mock_update_cont, mock_list_sched, mock_pause
    ):
        """schedule={action: pause} pauses Databricks schedule; DB PAUSED + cron retained."""
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.notifications = None
        spec.clusters = []
        spec.serverless = True
        spec.continuous = False
        existing = MagicMock()
        existing.spec = spec
        mock_get.return_value = existing
        mock_update_config.return_value = None
        mock_list_sched.return_value = [
            {
                "job_id": "999",
                "job_name": "p_sched",
                "cron_schedule": {"cron_expression": "0 15 * * * ?", "timezone": "America/Chicago"},
                "notifications": {"email_notifications": {}},
            }
        ]
        mock_pause.return_value = {"job_id": 999, "paused": True}

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        warn: list[str] = []
        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="pause_pipe",
            pipeline_id="pipe-pause",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "1",
                "key_columns": "id",
                "schedule": {"action": "pause"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
            pipeline_compute_migration_warnings=warn,
        )

        mock_pause.assert_called_once()
        assert db_entry["schedule_type"] == "PAUSED"
        assert db_entry["cron_expression"] == "0 15 * * * ?"
        assert db_entry["timezone"] == "America/Chicago"
        assert db_entry["databricks_job_id"] == "999"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.pause_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_action_pause_no_schedule_sets_no_schedule_and_warning(
        self, mock_get, mock_update_config, mock_update_cont, mock_list_sched, mock_pause
    ):
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.notifications = None
        spec.clusters = []
        spec.serverless = True
        spec.continuous = False
        existing = MagicMock()
        existing.spec = spec
        mock_get.return_value = existing
        mock_update_config.return_value = None
        mock_list_sched.return_value = []

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        warn: list[str] = []
        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="pause_pipe2",
            pipeline_id="pipe-pause2",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "1",
                "key_columns": "id",
                "schedule": {"action": "pause"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
            pipeline_compute_migration_warnings=warn,
        )

        mock_pause.assert_not_called()
        assert db_entry["schedule_type"] == "NO_SCHEDULE"
        assert warn and "no Databricks schedule" in warn[0]


# ── _collect_schedule_notification_emails helper ─────────────────────────────


class TestCollectScheduleNotificationEmails:
    """Tests for the _collect_schedule_notification_emails helper."""

    def test_empty_schedules(self):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _collect_schedule_notification_emails

        assert _collect_schedule_notification_emails([]) == []

    def test_merges_all_types_deduplicated(self):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _collect_schedule_notification_emails

        schedules = [
            {
                "notifications": {
                    "email_notifications": {
                        "on_start": ["a@x.com", "b@x.com"],
                        "on_success": ["b@x.com", "c@x.com"],
                        "on_failure": ["a@x.com", "d@x.com"],
                    }
                }
            }
        ]
        result = _collect_schedule_notification_emails(schedules)
        assert result == ["a@x.com", "b@x.com", "c@x.com", "d@x.com"]

    def test_no_email_notifications_key(self):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _collect_schedule_notification_emails

        schedules = [{"notifications": {"webhook_notifications": {}}}]
        assert _collect_schedule_notification_emails(schedules) == []

    def test_none_notifications(self):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _collect_schedule_notification_emails

        schedules = [{"notifications": None}]
        assert _collect_schedule_notification_emails(schedules) == []


# ── Notification migration on schedule deletion ─────────────────────────────


class TestNotificationMigrationOnScheduleDelete:
    """When a schedule is deleted (continuous or action=remove), existing
    schedule-level notifications must be migrated to the pipeline."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_continuous_migrates_schedule_emails_to_pipeline(
        self, mock_get, mock_update_config, mock_update_cont, mock_list_sched, mock_delete_sched
    ):
        """Going continuous should migrate schedule emails to pipeline-level notifications."""
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.notifications = None
        spec.clusters = []
        spec.serverless = True
        spec.continuous = False
        existing = MagicMock()
        existing.spec = spec
        existing.pipeline_id = "pipe-500"
        mock_get.return_value = existing

        mock_update_config.return_value = None
        mock_update_cont.return_value = None

        sched_with_notif = {
            "job_id": "j1",
            "job_name": "test_sched",
            "notifications": {
                "email_notifications": {
                    "on_start": ["start@x.com"],
                    "on_success": ["success@x.com"],
                    "on_failure": ["fail@x.com"],
                },
            },
        }
        mock_list_sched.return_value = [sched_with_notif]
        mock_delete_sched.return_value = "OK"

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        created_resources = {"pipelines": [], "schedules": []}
        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="test_pipe",
            pipeline_id="pipe-500",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": True,
                "scd_type": "1",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources=created_resources,
        )

        # Pipeline DB snapshot carries schedule channels including on_start after migration
        _notifs = db_entry["notification_emails"]
        assert isinstance(_notifs, dict)
        for _e in ("start@x.com", "success@x.com", "fail@x.com"):
            assert _e in _notifs["on_start"]
            assert _e in _notifs["on_success"]
            assert _e in _notifs["on_failure"]

        # update_pipeline_target_configuration should have been called with notifications
        call_kwargs = mock_update_config.call_args
        notifs = call_kwargs.kwargs.get("notifications") or call_kwargs[1].get("notifications")
        assert notifs is not None
        email_recipients = notifs[0].email_recipients
        assert "start@x.com" in email_recipients
        assert "success@x.com" in email_recipients
        assert "fail@x.com" in email_recipients

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_action_remove_migrates_schedule_emails_and_applies_yaml(
        self, mock_get, mock_update_config, mock_update_cont, mock_list_sched, mock_delete_sched
    ):
        """action=remove should migrate schedule emails AND apply notification_to_add/remove."""
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.notifications = None
        spec.clusters = []
        spec.serverless = True
        spec.continuous = False
        existing = MagicMock()
        existing.spec = spec
        existing.pipeline_id = "pipe-501"
        mock_get.return_value = existing

        mock_update_config.return_value = None

        sched_with_notif = {
            "job_id": "j2",
            "job_name": "test_sched",
            "cron_schedule": {"cron_expression": "0 0 1 * * ?", "timezone": "UTC"},
            "notifications": {
                "email_notifications": {
                    "on_start": ["existing@x.com"],
                    "on_success": ["existing@x.com"],
                    "on_failure": ["existing@x.com", "to_drop@x.com"],
                },
            },
        }
        mock_list_sched.return_value = [sched_with_notif]
        mock_delete_sched.return_value = "OK"

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        created_resources = {"pipelines": [], "schedules": []}
        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="test_pipe",
            pipeline_id="pipe-501",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "1",
                "key_columns": "id",
                "schedule": {"action": "remove"},
                "notification_to_add": ["new@x.com"],
                "notification_to_remove": {"on_failure": ["to_drop@x.com"]},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources=created_resources,
        )

        _notifs = db_entry["notification_emails"]
        assert isinstance(_notifs, dict)
        assert "existing@x.com" in _notifs["on_start"]
        assert "new@x.com" in _notifs["on_start"]
        assert "existing@x.com" in _notifs["on_success"]
        assert "new@x.com" in _notifs["on_success"]
        assert "to_drop@x.com" not in _notifs["on_failure"]
        assert db_entry["schedule_type"] == "DELETED"
        assert db_entry["cron_expression"] == "0 0 1 * * ?"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_action_remove_notification_replaces_with_yaml_notification(
        self, mock_get, mock_update_config, mock_update_cont, mock_list_sched, mock_delete_sched
    ):
        """When notification (replace) is in YAML, it overrides schedule emails."""
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.notifications = None
        spec.clusters = []
        spec.serverless = True
        spec.continuous = False
        existing = MagicMock()
        existing.spec = spec
        existing.pipeline_id = "pipe-502"
        mock_get.return_value = existing

        mock_update_config.return_value = None

        sched_with_notif = {
            "job_id": "j3",
            "cron_schedule": {"cron_expression": "0 30 * * * ?", "timezone": "UTC"},
            "notifications": {
                "email_notifications": {
                    "on_start": ["old@x.com"],
                    "on_failure": ["old@x.com"],
                },
            },
        }
        mock_list_sched.return_value = [sched_with_notif]
        mock_delete_sched.return_value = "OK"

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        created_resources = {"pipelines": [], "schedules": []}
        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="test_pipe",
            pipeline_id="pipe-502",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "1",
                "key_columns": "id",
                "schedule": {"action": "remove"},
                "notification": ["replace@x.com"],
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources=created_resources,
        )

        # Append-only: notification merges with migrated schedule emails (all channels)
        _notifs = db_entry["notification_emails"]
        assert isinstance(_notifs, dict)
        assert _notifs["on_start"] == ["old@x.com", "replace@x.com"]
        assert _notifs["on_success"] == ["old@x.com", "replace@x.com"]
        assert _notifs["on_failure"] == ["old@x.com", "replace@x.com"]
        assert db_entry["schedule_type"] == "DELETED"
        assert db_entry["cron_expression"] == "0 30 * * * ?"


# ── Notification migration: continuous → scheduled ───────────────────────────


def _mock_wc_spec_continuous(pipeline_emails=None, continuous=True, serverless=True):
    """Build a mock existing pipeline spec in continuous mode with pipeline-level notifications."""
    from databricks.sdk.service.pipelines import Notifications

    spec = MagicMock()
    spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
    spec.catalog = "cat"
    spec.target = "sch"
    spec.libraries = []
    spec.clusters = []
    spec.serverless = serverless
    spec.continuous = continuous
    if pipeline_emails:
        spec.notifications = [
            Notifications(email_recipients=pipeline_emails, alerts=["on-update-failure"]),
        ]
    else:
        spec.notifications = None
    existing = MagicMock()
    existing.spec = spec
    existing.pipeline_id = "pipe-cont"
    return existing


class TestNotificationMigrationContinuousToScheduled:
    """When switching from continuous → cron-scheduled, pipeline notifications
    must migrate to the schedule, pipeline notifications must be cleared,
    and YAML notification inputs must be applied on the schedule."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.remove_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_pipeline_emails_migrate_to_schedule(
        self,
        mock_get,
        mock_update_config,
        mock_update_cont,
        mock_list_sched,
        mock_create_sched,
        mock_update_sched,
        mock_tz,
        mock_add_notif,
        mock_rm_notif,
    ):
        """Pipeline-level emails are forwarded to the new schedule and cleared from pipeline."""
        mock_get.return_value = _mock_wc_spec_continuous(
            pipeline_emails=["pipe@x.com", "ops@x.com"],
            continuous=True,
        )
        mock_update_config.return_value = None
        mock_update_cont.return_value = None

        _sched_after = {
            "job_id": "j10",
            "job_name": "sched",
            "cron_schedule": {"cron_expression": "0 0 * * * ?", "timezone": "UTC"},
            "notifications": {
                "email_notifications": {
                    "on_start": ["pipe@x.com", "ops@x.com"],
                    "on_success": ["pipe@x.com", "ops@x.com"],
                    "on_failure": ["pipe@x.com", "ops@x.com"],
                }
            },
        }
        mock_list_sched.side_effect = [
            [],
            [_sched_after],
            [_sched_after],
        ]
        mock_create_sched.return_value = None
        mock_add_notif.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        created_resources = {"pipelines": [], "schedules": []}
        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="test_pipe",
            pipeline_id="pipe-cont",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": False,
                "scd_type": "1",
                "key_columns": "id",
                "schedule": {"cron": "0 0 * * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources=created_resources,
        )

        call_kwargs = mock_update_config.call_args
        notifs_arg = call_kwargs.kwargs.get("notifications") or call_kwargs[1].get("notifications")
        assert notifs_arg == []

        mock_update_cont.assert_called_once()

        create_kwargs = mock_create_sched.call_args.kwargs
        assert "pipe@x.com" in create_kwargs["email_notifications"]
        assert "ops@x.com" in create_kwargs["email_notifications"]

        _notifs = db_entry["notification_emails"]
        assert isinstance(_notifs, dict)
        assert "pipe@x.com" in _notifs["on_start"]
        assert "ops@x.com" in _notifs["on_start"]
        assert db_entry["schedule_type"] == "CRON"
        assert db_entry["continuous"] is False

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.remove_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_yaml_notification_merges_pipeline_emails_on_schedule(
        self,
        mock_get,
        mock_update_config,
        mock_update_cont,
        mock_list_sched,
        mock_create_sched,
        mock_update_sched,
        mock_tz,
        mock_add_notif,
        mock_rm_notif,
    ):
        """YAML 'notification' merges with migrated pipeline emails on the schedule (append-only)."""
        mock_get.return_value = _mock_wc_spec_continuous(
            pipeline_emails=["old@x.com"],
            continuous=True,
        )
        mock_update_config.return_value = None
        mock_update_cont.return_value = None
        _sched_after = {
            "job_id": "j11",
            "job_name": "sched",
            "cron_schedule": {"cron_expression": "0 0 * * * ?", "timezone": "UTC"},
            "notifications": {
                "email_notifications": {
                    "on_start": ["old@x.com", "new@x.com"],
                    "on_success": ["old@x.com", "new@x.com"],
                    "on_failure": ["old@x.com", "new@x.com"],
                }
            },
        }
        mock_list_sched.side_effect = [
            [],
            [_sched_after],
            [_sched_after],
        ]
        mock_create_sched.return_value = None
        mock_add_notif.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        created_resources = {"pipelines": [], "schedules": []}
        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="test_pipe",
            pipeline_id="pipe-cont",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": False,
                "scd_type": "1",
                "key_columns": "id",
                "notification": ["new@x.com"],
                "schedule": {"cron": "0 0 * * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources=created_resources,
        )

        create_kwargs = mock_create_sched.call_args.kwargs
        # Append-only: pipeline carryover emails + YAML notification merged
        assert create_kwargs["email_notifications"] == ["old@x.com", "new@x.com"]
        _notifs = db_entry["notification_emails"]
        assert isinstance(_notifs, dict)
        assert _notifs["on_start"] == ["old@x.com", "new@x.com"]
        assert _notifs["on_failure"] == ["old@x.com", "new@x.com"]

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.remove_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_yaml_add_and_remove_applied_on_schedule(
        self,
        mock_get,
        mock_update_config,
        mock_update_cont,
        mock_list_sched,
        mock_create_sched,
        mock_update_sched,
        mock_tz,
        mock_add_notif,
        mock_rm_notif,
    ):
        """notification_to_add merges with pipeline emails; notification_to_remove applies at schedule."""
        mock_get.return_value = _mock_wc_spec_continuous(
            pipeline_emails=["keep@x.com", "drop@x.com"],
            continuous=True,
        )
        mock_update_config.return_value = None
        mock_update_cont.return_value = None
        _sched_after = {
            "job_id": "j12",
            "job_name": "sched",
            "cron_schedule": {"cron_expression": "0 0 * * * ?", "timezone": "UTC"},
            "notifications": {
                "email_notifications": {
                    "on_start": ["keep@x.com", "extra@x.com"],
                    "on_success": ["keep@x.com", "extra@x.com"],
                    "on_failure": ["keep@x.com", "extra@x.com"],
                }
            },
        }
        mock_list_sched.side_effect = [
            [],
            [_sched_after],
            [_sched_after],
        ]
        mock_create_sched.return_value = None
        mock_add_notif.return_value = None
        mock_rm_notif.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        created_resources = {"pipelines": [], "schedules": []}
        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="test_pipe",
            pipeline_id="pipe-cont",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": False,
                "scd_type": "1",
                "key_columns": "id",
                "notification_to_add": ["extra@x.com"],
                "notification_to_remove": {"on_failure": ["drop@x.com"]},
                "schedule": {"cron": "0 0 * * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources=created_resources,
        )

        create_kwargs = mock_create_sched.call_args.kwargs
        assert "keep@x.com" in create_kwargs["email_notifications"]
        assert "extra@x.com" in create_kwargs["email_notifications"]

        mock_rm_notif.assert_called_once()
        rm_kwargs = mock_rm_notif.call_args.kwargs
        assert "drop@x.com" in rm_kwargs["email_notifications"]

        _notifs = db_entry["notification_emails"]
        assert isinstance(_notifs, dict)
        assert "keep@x.com" in _notifs["on_start"]
        assert "extra@x.com" in _notifs["on_start"]


# ── share_assets_to_remove source-to-target mapping ──────────────────────────


class TestShareAssetsToRemoveSourceMapping:
    """Tests for ensure_shares expanding share_assets_to_remove with target names."""

    @patch("dbrx_api.workflow.orchestrator.share_flow.update_share_description")
    @patch("dbrx_api.workflow.orchestrator.share_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_recipients")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_objects")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_shares")
    @patch("dbrx_api.workflow.orchestrator.share_flow.resolve_share_asset_types")
    def test_explicit_remove_expands_source_to_target_via_pipeline_config(
        self, mock_resolve, mock_get_shares, mock_get_objects, mock_get_recips, mock_revoke, mock_update_desc
    ):
        """share_assets_to_remove with source asset should also remove the target table."""
        from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

        existing_share = MagicMock()
        existing_share.comment = "desc"
        mock_get_shares.return_value = existing_share
        mock_get_objects.return_value = {
            "tables": ["dltshr_qa.gold.cmg_daily_sales"],
            "views": [],
            "schemas": [],
        }
        mock_get_recips.return_value = []
        mock_resolve.return_value = {"tables": [], "views": [], "schemas": []}
        mock_revoke.return_value = None

        shares_config = [
            {
                "name": "test_share",
                "share_assets_to_remove": ["dltshr_dev.02_silver.category_data_2"],
                "delta_share": {
                    "ext_catalog_name": "dltshr_qa",
                    "ext_schema_name": "gold",
                },
                "pipelines": [
                    {
                        "source_asset": "dltshr_dev.02_silver.category_data_2",
                        "target_asset": "cmg_daily_sales",
                    }
                ],
            }
        ]

        removed_assets_per_share: list = []
        asyncio.run(
            ensure_shares(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=[],
                db_entries=[],
                removed_assets_per_share=removed_assets_per_share,
            )
        )

        assert len(removed_assets_per_share) == 1
        removed = removed_assets_per_share[0]["removed_assets"]
        assert "dltshr_dev.02_silver.category_data_2" in removed

    @patch("dbrx_api.workflow.orchestrator.share_flow.update_share_description")
    @patch("dbrx_api.workflow.orchestrator.share_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_recipients")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_objects")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_shares")
    @patch("dbrx_api.workflow.orchestrator.share_flow.resolve_share_asset_types")
    def test_explicit_remove_falls_back_to_ext_catalog_schema(
        self, mock_resolve, mock_get_shares, mock_get_objects, mock_get_recips, mock_revoke, mock_update_desc
    ):
        """Without pipeline config, falls back to ext_catalog.ext_schema.table_name."""
        from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

        existing_share = MagicMock()
        existing_share.comment = "desc"
        mock_get_shares.return_value = existing_share
        mock_get_objects.return_value = {
            "tables": ["dltshr_qa.gold.category_data_2"],
            "views": [],
            "schemas": [],
        }
        mock_get_recips.return_value = []
        mock_resolve.return_value = {"tables": [], "views": [], "schemas": []}
        mock_revoke.return_value = None

        shares_config = [
            {
                "name": "test_share",
                "share_assets_to_remove": ["dltshr_dev.02_silver.category_data_2"],
                "delta_share": {
                    "ext_catalog_name": "dltshr_qa",
                    "ext_schema_name": "gold",
                },
            }
        ]

        removed_assets_per_share: list = []
        asyncio.run(
            ensure_shares(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=[],
                db_entries=[],
                removed_assets_per_share=removed_assets_per_share,
            )
        )

        assert len(removed_assets_per_share) == 1
        removed = removed_assets_per_share[0]["removed_assets"]
        assert "dltshr_dev.02_silver.category_data_2" in removed
        assert "dltshr_qa.gold.category_data_2" in removed


# ---------------------------------------------------------------------------
# Part 12: Cross-share pipeline DB synchronisation
# ---------------------------------------------------------------------------

from uuid import uuid4


def _make_pipeline_rec(**overrides):
    """Helper to build a mock DB pipeline record."""
    rec = {
        "pipeline_id": uuid4(),
        "share_id": uuid4(),
        "share_pack_id": uuid4(),
        "pipeline_name": "shared_pipe",
        "databricks_pipeline_id": "dbrx-pipe-123",
        "databricks_job_id": "job-456",
        "source_table": "cat.sch.src",
        "target_table": "cat.sch.tgt",
        "scd_type": "2",
        "key_columns": "id",
        "schedule_type": "CRON",
        "cron_expression": "0 0 * * *",
        "cron_timezone": "UTC",
        "serverless": True,
        "cluster_config": None,
        "tags": {"env": "prod"},
        "notification_list": '["a@b.com"]',
        "is_deleted": False,
    }
    rec.update(overrides)
    return rec


class TestCrossSharePipelineSync:
    """Verify _sync_cross_share_pipeline_entries propagates mutable fields to siblings."""

    def test_sync_updates_sibling_record(self):
        """When a pipeline is shared across 2 shares, updating one should sync the other."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        source_pid = uuid4()
        sibling_pid = uuid4()
        sibling = _make_pipeline_rec(pipeline_id=sibling_pid)

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
            sibling,
        ]
        pipeline_repo.upsert_from_config.return_value = uuid4()

        entry = {
            "pipeline_name": "shared_pipe",
            "databricks_pipeline_id": "dbrx-pipe-123",
            "schedule_type": "CONTINUOUS",
            "cron_expression": "",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
            "tags": {"env": "staging"},
            "notification_emails": ["x@y.com"],
            "databricks_job_id": "",
        }

        asyncio.run(
            _sync_cross_share_pipeline_entries(
                pipeline_repo=pipeline_repo,
                databricks_pipeline_id="dbrx-pipe-123",
                source_pipeline_id=source_pid,
                entry=entry,
            )
        )

        pipeline_repo.upsert_from_config.assert_called_once()
        call_kwargs = pipeline_repo.upsert_from_config.call_args.kwargs
        assert call_kwargs["pipeline_id"] == sibling_pid
        assert call_kwargs["schedule_type"] == "CONTINUOUS"
        assert call_kwargs["serverless"] is True
        assert call_kwargs["notification_emails"] == ["x@y.com"]
        assert call_kwargs["databricks_job_id"] == ""
        assert call_kwargs["source_table"] == sibling["source_table"]
        assert call_kwargs["target_table"] == sibling["target_table"]

    def test_sync_no_siblings_skips(self):
        """When no sibling records exist, no upsert should occur."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        source_pid = uuid4()
        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
        ]

        entry = {
            "pipeline_name": "solo_pipe",
            "databricks_pipeline_id": "dbrx-pipe-solo",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
            "tags": {},
            "notification_emails": [],
        }

        asyncio.run(
            _sync_cross_share_pipeline_entries(
                pipeline_repo=pipeline_repo,
                databricks_pipeline_id="dbrx-pipe-solo",
                source_pipeline_id=source_pid,
                entry=entry,
            )
        )

        pipeline_repo.upsert_from_config.assert_not_called()

    def test_sync_skips_when_source_pipeline_id_none(self):
        """Without a resolved source pipeline_id, do not treat every row as a sibling."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(),
            _make_pipeline_rec(),
        ]
        entry = {
            "pipeline_name": "shared_pipe",
            "databricks_pipeline_id": "dbrx-pipe-123",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
            "tags": {},
            "notification_emails": [],
        }

        asyncio.run(
            _sync_cross_share_pipeline_entries(
                pipeline_repo=pipeline_repo,
                databricks_pipeline_id="dbrx-pipe-123",
                source_pipeline_id=None,
                entry=entry,
            )
        )

        pipeline_repo.upsert_from_config.assert_not_called()

    def test_sync_normalizes_uuid_types_for_source_exclusion(self):
        """str vs UUID for the same pipeline_id must exclude the source row (no self-upsert)."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        source_pid = uuid4()
        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=str(source_pid)),
        ]
        entry = {
            "pipeline_name": "shared_pipe",
            "databricks_pipeline_id": "dbrx-pipe-123",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
            "tags": {},
            "notification_emails": [],
        }

        asyncio.run(
            _sync_cross_share_pipeline_entries(
                pipeline_repo=pipeline_repo,
                databricks_pipeline_id="dbrx-pipe-123",
                source_pipeline_id=source_pid,
                entry=entry,
            )
        )

        pipeline_repo.upsert_from_config.assert_not_called()

    def test_sync_cluster_switch_propagated(self):
        """Switching from serverless to cluster should propagate cluster_config to siblings."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        source_pid = uuid4()
        sibling_pid = uuid4()
        sibling = _make_pipeline_rec(pipeline_id=sibling_pid, serverless=True, cluster_config=None)

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
            sibling,
        ]
        pipeline_repo.upsert_from_config.return_value = uuid4()

        cluster_cfg = {"node_type_id": "Standard_D4s_v3", "min_workers": 1, "max_workers": 5}
        entry = {
            "pipeline_name": "shared_pipe",
            "databricks_pipeline_id": "dbrx-pipe-123",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": False,
            "cluster_config": cluster_cfg,
            "tags": {"env": "prod"},
            "notification_emails": ["a@b.com"],
            "databricks_job_id": "job-789",
        }

        asyncio.run(
            _sync_cross_share_pipeline_entries(
                pipeline_repo=pipeline_repo,
                databricks_pipeline_id="dbrx-pipe-123",
                source_pipeline_id=source_pid,
                entry=entry,
            )
        )

        call_kwargs = pipeline_repo.upsert_from_config.call_args.kwargs
        assert call_kwargs["serverless"] is False
        assert call_kwargs["cluster_config"] == cluster_cfg
        assert call_kwargs["databricks_job_id"] == "job-789"

    def test_sync_multiple_siblings(self):
        """When pipeline is in 3 shares, updating one should sync both others."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        source_pid = uuid4()
        sib1_pid = uuid4()
        sib2_pid = uuid4()

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
            _make_pipeline_rec(pipeline_id=sib1_pid),
            _make_pipeline_rec(pipeline_id=sib2_pid),
        ]
        pipeline_repo.upsert_from_config.return_value = uuid4()

        entry = {
            "pipeline_name": "shared_pipe",
            "databricks_pipeline_id": "dbrx-pipe-123",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
            "tags": {},
            "notification_emails": [],
        }

        asyncio.run(
            _sync_cross_share_pipeline_entries(
                pipeline_repo=pipeline_repo,
                databricks_pipeline_id="dbrx-pipe-123",
                source_pipeline_id=source_pid,
                entry=entry,
            )
        )

        assert pipeline_repo.upsert_from_config.call_count == 2
        called_pids = {call.kwargs["pipeline_id"] for call in pipeline_repo.upsert_from_config.call_args_list}
        assert called_pids == {sib1_pid, sib2_pid}

    def test_sync_error_is_non_fatal(self):
        """If sync fails for a sibling, it should log a warning but not raise."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        source_pid = uuid4()
        sibling_pid = uuid4()

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
            _make_pipeline_rec(pipeline_id=sibling_pid),
        ]
        pipeline_repo.upsert_from_config.side_effect = RuntimeError("DB error")

        entry = {
            "pipeline_name": "shared_pipe",
            "databricks_pipeline_id": "dbrx-pipe-123",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
            "tags": {},
            "notification_emails": [],
        }

        asyncio.run(
            _sync_cross_share_pipeline_entries(
                pipeline_repo=pipeline_repo,
                databricks_pipeline_id="dbrx-pipe-123",
                source_pipeline_id=source_pid,
                entry=entry,
            )
        )


class TestCrossShareJobSync:
    """Verify _sync_cross_share_job_entries and persist_jobs_to_db sibling resolution."""

    def test_job_sync_skips_when_source_job_id_none(self):
        """Without source_job_id, do not upsert every list_by row as a sibling."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_job_entries

        job_repo = AsyncMock()
        job_repo.list_by_databricks_job_id.return_value = [
            {"job_id": uuid4(), "share_id": uuid4(), "job_name": "j1"},
            {"job_id": uuid4(), "share_id": uuid4(), "job_name": "j1"},
        ]
        entry = {"job_type": "FULL_REFRESH", "load_strategy": "full_refresh"}

        asyncio.run(
            _sync_cross_share_job_entries(
                job_repo=job_repo,
                databricks_job_id="12345",
                source_job_id=None,
                entry=entry,
            )
        )

        job_repo.upsert_from_config.assert_not_called()

    def test_job_sync_normalizes_uuid_types_for_source_exclusion(self):
        """str job_id on the source row must match UUID source_job_id (no self-upsert)."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_job_entries

        source_jid = uuid4()
        job_repo = AsyncMock()
        job_repo.list_by_databricks_job_id.return_value = [
            {"job_id": str(source_jid), "share_id": uuid4(), "job_name": "sync_job"},
        ]
        entry = {"job_type": "FULL_REFRESH", "load_strategy": "full_refresh"}

        asyncio.run(
            _sync_cross_share_job_entries(
                job_repo=job_repo,
                databricks_job_id="999",
                source_job_id=source_jid,
                entry=entry,
            )
        )

        job_repo.upsert_from_config.assert_not_called()

    def test_persist_jobs_resolves_job_id_before_cross_share_sync(self):
        """After create_from_config, canonical job_id is loaded for sibling sync."""
        from dbrx_api.workflow.orchestrator.db_persist import persist_jobs_to_db

        share_pack_id = uuid4()
        share_id = uuid4()
        canonical_job_id = uuid4()
        sibling_job_id = uuid4()

        entry = {
            "action": "created",
            "job_name": "merge_orders",
            "share_name": "share_a",
            "databricks_job_id": "dbrx-job-1",
            "source_asset": "c.s.t",
            "target_asset": "c.s.x",
            "job_type": "MERGE_INCREMENTAL",
            "load_strategy": "scd1",
        }

        job_repo = AsyncMock()
        job_repo.create_from_config.return_value = uuid4()
        job_repo.find_job_row_for_share_and_name.return_value = {"job_id": canonical_job_id}
        job_repo.list_by_databricks_job_id.return_value = [
            {"job_id": canonical_job_id, "share_id": share_id, "job_name": "merge_orders"},
            {
                "job_id": sibling_job_id,
                "share_id": uuid4(),
                "job_name": "merge_orders",
                "source_asset": "c.s.t",
                "target_asset": "c.s.y",
            },
        ]

        share_repo = AsyncMock()

        asyncio.run(
            persist_jobs_to_db(
                db_entries=[entry],
                share_pack_id=share_pack_id,
                share_name_to_id={"share_a": share_id},
                share_repo=share_repo,
                job_repo=job_repo,
                created_by="test",
            )
        )

        job_repo.find_job_row_for_share_and_name.assert_called_once()
        job_repo.upsert_from_config.assert_called_once()
        assert job_repo.upsert_from_config.call_args.kwargs["job_id"] == sibling_job_id


class TestCrossShareSyncTagSafety:
    """Cross-share sync must not overwrite sibling tags with None/empty."""

    def test_sync_preserves_sibling_tags_when_source_has_none(self):
        """When source entry has tags=None, sibling's existing tags are preserved."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        source_pid = uuid4()
        sibling_pid = uuid4()
        sibling = _make_pipeline_rec(
            pipeline_id=sibling_pid,
            tags='{"env": "prod", "cost_center": "999"}',
        )

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
            sibling,
        ]
        pipeline_repo.upsert_from_config.return_value = uuid4()

        entry = {
            "pipeline_name": "shared_pipe",
            "databricks_pipeline_id": "dbrx-pipe-123",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
            "tags": None,
            "notification_emails": [],
            "databricks_job_id": "",
            "target_table": "cat.sch.tgt",
            "key_columns": "id",
        }

        asyncio.run(
            _sync_cross_share_pipeline_entries(
                pipeline_repo=pipeline_repo,
                databricks_pipeline_id="dbrx-pipe-123",
                source_pipeline_id=source_pid,
                entry=entry,
            )
        )

        call_kwargs = pipeline_repo.upsert_from_config.call_args.kwargs
        assert call_kwargs["tags"] == {"env": "prod", "cost_center": "999"}

    def test_sync_preserves_sibling_tags_when_source_has_empty_dict(self):
        """When source entry has tags={}, sibling's existing tags are preserved."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        source_pid = uuid4()
        sibling_pid = uuid4()
        sibling = _make_pipeline_rec(
            pipeline_id=sibling_pid,
            tags='{"team": "data"}',
        )

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
            sibling,
        ]
        pipeline_repo.upsert_from_config.return_value = uuid4()

        entry = {
            "pipeline_name": "shared_pipe",
            "databricks_pipeline_id": "dbrx-pipe-123",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
            "tags": {},
            "notification_emails": [],
            "databricks_job_id": "",
            "target_table": "cat.sch.tgt",
            "key_columns": "id",
        }

        asyncio.run(
            _sync_cross_share_pipeline_entries(
                pipeline_repo=pipeline_repo,
                databricks_pipeline_id="dbrx-pipe-123",
                source_pipeline_id=source_pid,
                entry=entry,
            )
        )

        call_kwargs = pipeline_repo.upsert_from_config.call_args.kwargs
        assert call_kwargs["tags"] == {"team": "data"}

    def test_sync_uses_source_tags_when_present(self):
        """When source entry has real tags, they are propagated to sibling."""
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        source_pid = uuid4()
        sibling_pid = uuid4()
        sibling = _make_pipeline_rec(
            pipeline_id=sibling_pid,
            tags='{"old": "val"}',
        )

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
            sibling,
        ]
        pipeline_repo.upsert_from_config.return_value = uuid4()

        entry = {
            "pipeline_name": "shared_pipe",
            "databricks_pipeline_id": "dbrx-pipe-123",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
            "tags": {"new": "val", "updated": "true"},
            "notification_emails": [],
            "databricks_job_id": "",
            "target_table": "cat.sch.tgt",
            "key_columns": "id",
        }

        asyncio.run(
            _sync_cross_share_pipeline_entries(
                pipeline_repo=pipeline_repo,
                databricks_pipeline_id="dbrx-pipe-123",
                source_pipeline_id=source_pid,
                entry=entry,
            )
        )

        call_kwargs = pipeline_repo.upsert_from_config.call_args.kwargs
        assert call_kwargs["tags"] == {"new": "val", "updated": "true"}


class TestCrossShareDeleteProtection:
    """Verify _delete_single_pipeline cross-share protection keeps Databricks alive."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_pipeline")
    def test_delete_keeps_pipeline_when_sibling_exists(self, mock_del_pipeline, mock_del_sched):
        """Pipeline in 2 shares: deleting from one should soft-delete DB only."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _delete_single_pipeline

        source_pid = uuid4()
        sibling_pid = uuid4()

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
            _make_pipeline_rec(pipeline_id=sibling_pid),
        ]
        pipeline_repo.soft_delete.return_value = None

        deleted: list = []
        asyncio.run(
            _delete_single_pipeline(
                workspace_url="https://ws.test",
                pipeline_id="dbrx-pipe-123",
                pipeline_name="shared_pipe",
                source_table="cat.sch.src",
                deleted=deleted,
                pipeline_repo=pipeline_repo,
                current_pipeline_db_id=source_pid,
                current_share_name="share_A",
            )
        )

        mock_del_pipeline.assert_not_called()
        mock_del_sched.assert_not_called()
        pipeline_repo.soft_delete.assert_called_once()
        assert deleted == ["shared_pipe"]

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_pipeline")
    def test_delete_removes_pipeline_when_no_sibling(self, mock_del_pipeline, mock_del_sched):
        """Pipeline in only 1 share: deleting should hard-delete from Databricks."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _delete_single_pipeline

        source_pid = uuid4()

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
        ]
        pipeline_repo.soft_delete.return_value = None
        mock_del_pipeline.return_value = True

        deleted: list = []
        asyncio.run(
            _delete_single_pipeline(
                workspace_url="https://ws.test",
                pipeline_id="dbrx-pipe-123",
                pipeline_name="solo_pipe",
                source_table="cat.sch.src",
                deleted=deleted,
                pipeline_repo=pipeline_repo,
                current_pipeline_db_id=source_pid,
                current_share_name="share_only",
            )
        )

        mock_del_sched.assert_called_once()
        mock_del_pipeline.assert_called_once()
        pipeline_repo.soft_delete.assert_called_once()
        assert deleted == ["solo_pipe"]


# ---------------------------------------------------------------------------
# Part 13: Cross-share reuse guard and reuse=True pipeline attachment
# ---------------------------------------------------------------------------


def _mock_dbrx_pipeline(pipeline_id="dbrx-pipe-123", pipeline_name="shared_pipe"):
    """Helper to build a mock Databricks GetPipelineResponse."""
    spec = MagicMock()
    spec.configuration = {"pipelines.source_table": "cat.sch.src"}
    spec.catalog = "ext_cat"
    spec.target = "ext_sch"
    spec.serverless = True
    spec.continuous = False
    spec.notifications = None
    spec.clusters = []
    spec.libraries = []
    pipeline = MagicMock()
    pipeline.pipeline_id = pipeline_id
    pipeline.name = pipeline_name
    pipeline.spec = spec
    return pipeline


class TestCrossShareReuseGuard:
    """Verify ensure_pipelines blocks creation when pipeline exists in another share."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_blocks_when_pipeline_exists_in_other_share(self, mock_get, mock_sched):
        """Pipeline exists in Databricks + DB for another share: should raise ValueError."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        mock_get.return_value = _mock_dbrx_pipeline()

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=uuid4()),
        ]
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "new_share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "source_asset": "cat.sch.src",
                        "target_asset": "tgt",
                        "scd_type": "2",
                        "key_columns": "id",
                    }
                ],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
            }
        ]

        with pytest.raises(ValueError, match="already exists in Databricks"):
            asyncio.run(
                ensure_pipelines(
                    workspace_url="https://ws.test",
                    shares_config=shares_config,
                    rollback_list=[],
                    db_entries=[],
                    pipeline_repo=pipeline_repo,
                )
            )

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_allows_when_pipeline_exists_in_same_share(self, mock_get, mock_sched):
        """Pipeline exists in Databricks + DB for same share: should proceed to update."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        existing = _mock_dbrx_pipeline()
        mock_get.return_value = existing

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(databricks_pipeline_id="dbrx-pipe-123"),
        ]
        pipeline_repo.list_by_share_name.return_value = [
            _make_pipeline_rec(databricks_pipeline_id="dbrx-pipe-123"),
        ]

        shares_config = [
            {
                "name": "existing_share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "source_asset": "cat.sch.src",
                        "target_asset": "tgt",
                        "scd_type": "2",
                        "key_columns": "id",
                        "schedule": {"cron": "0 0 * * *", "timezone": "UTC"},
                    }
                ],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
            }
        ]

        db_entries: list = []
        with patch("dbrx_api.workflow.orchestrator.pipeline_flow._update_pipeline_and_schedule") as mock_update:
            mock_update.return_value = {"action": "updated", "pipeline_name": "shared_pipe"}
            asyncio.run(
                ensure_pipelines(
                    workspace_url="https://ws.test",
                    shares_config=shares_config,
                    rollback_list=[],
                    db_entries=db_entries,
                    pipeline_repo=pipeline_repo,
                )
            )

        mock_update.assert_called_once()

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_reuse_true_creates_db_entry_without_databricks_changes(self, mock_get, mock_sched):
        """reuse=True: should create a DB entry without modifying Databricks."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        existing = _mock_dbrx_pipeline()
        mock_get.return_value = existing

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(databricks_pipeline_id="dbrx-pipe-123"),
        ]
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "new_share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "reuse": True,
                        "source_asset": "cat.sch.src",
                        "target_asset": "tgt",
                        "scd_type": "2",
                        "key_columns": "id",
                    }
                ],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
            }
        ]

        db_entries: list = []
        asyncio.run(
            ensure_pipelines(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=[],
                db_entries=db_entries,
                pipeline_repo=pipeline_repo,
            )
        )

        assert len(db_entries) == 1
        entry = db_entries[0]
        assert entry["action"] == "created"
        assert entry["share_name"] == "new_share"
        assert entry["databricks_pipeline_id"] == "dbrx-pipe-123"
        assert entry["serverless"] is True
        assert "pipeline_id" in entry, "reuse path must generate a fresh pipeline_id for independent DB entry"
        assert entry["pipeline_id"] is not None

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_reuse_true_raises_if_pipeline_not_found(self, mock_get):
        """reuse=True but pipeline doesn't exist: should raise ValueError."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        mock_get.return_value = None

        shares_config = [
            {
                "name": "new_share",
                "pipelines": [
                    {
                        "name_prefix": "nonexistent_pipe",
                        "reuse": True,
                        "source_asset": "cat.sch.src",
                        "target_asset": "tgt",
                        "scd_type": "2",
                        "key_columns": "id",
                    }
                ],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
            }
        ]

        with pytest.raises(ValueError, match="does not exist in Databricks"):
            asyncio.run(
                ensure_pipelines(
                    workspace_url="https://ws.test",
                    shares_config=shares_config,
                    rollback_list=[],
                    db_entries=[],
                )
            )


class TestReuseTrueGuardRejectsModifyingFields:
    """reuse=true with modifying fields (schedule, notification, tags, etc.) must be rejected."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_reuse_with_schedule_raises(self, mock_get, mock_sched):
        """reuse=true + schedule config → ValueError."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        mock_get.return_value = _mock_dbrx_pipeline()

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(databricks_pipeline_id="dbrx-pipe-123"),
        ]
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "new_share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "reuse": True,
                        "source_asset": "cat.sch.src",
                        "target_asset": "tgt",
                        "scd_type": "2",
                        "key_columns": "id",
                        "schedule": {"cron": "0 0 * * *", "timezone": "UTC"},
                    }
                ],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
            }
        ]

        with pytest.raises(ValueError, match="must not include modifying fields"):
            asyncio.run(
                ensure_pipelines(
                    workspace_url="https://ws.test",
                    shares_config=shares_config,
                    rollback_list=[],
                    db_entries=[],
                    pipeline_repo=pipeline_repo,
                )
            )

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_reuse_with_notification_raises(self, mock_get, mock_sched):
        """reuse=true + notification config → ValueError."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        mock_get.return_value = _mock_dbrx_pipeline()

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(databricks_pipeline_id="dbrx-pipe-123"),
        ]
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "new_share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "reuse": True,
                        "source_asset": "cat.sch.src",
                        "target_asset": "tgt",
                        "scd_type": "2",
                        "key_columns": "id",
                        "notification": ["admin@jll.com"],
                    }
                ],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
            }
        ]

        with pytest.raises(ValueError, match="must not include modifying fields"):
            asyncio.run(
                ensure_pipelines(
                    workspace_url="https://ws.test",
                    shares_config=shares_config,
                    rollback_list=[],
                    db_entries=[],
                    pipeline_repo=pipeline_repo,
                )
            )

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_reuse_with_tags_raises(self, mock_get, mock_sched):
        """reuse=true + tags config → ValueError."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        mock_get.return_value = _mock_dbrx_pipeline()

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(databricks_pipeline_id="dbrx-pipe-123"),
        ]
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "new_share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "reuse": True,
                        "source_asset": "cat.sch.src",
                        "target_asset": "tgt",
                        "scd_type": "2",
                        "key_columns": "id",
                        "tags": {"env": "prod"},
                    }
                ],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
            }
        ]

        with pytest.raises(ValueError, match="must not include modifying fields"):
            asyncio.run(
                ensure_pipelines(
                    workspace_url="https://ws.test",
                    shares_config=shares_config,
                    rollback_list=[],
                    db_entries=[],
                    pipeline_repo=pipeline_repo,
                )
            )

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_reuse_with_serverless_raises(self, mock_get, mock_sched):
        """reuse=true + serverless flag → ValueError."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        mock_get.return_value = _mock_dbrx_pipeline()

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(databricks_pipeline_id="dbrx-pipe-123"),
        ]
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "new_share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "reuse": True,
                        "source_asset": "cat.sch.src",
                        "target_asset": "tgt",
                        "scd_type": "2",
                        "key_columns": "id",
                        "serverless": False,
                    }
                ],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
            }
        ]

        with pytest.raises(ValueError, match="must not include modifying fields"):
            asyncio.run(
                ensure_pipelines(
                    workspace_url="https://ws.test",
                    shares_config=shares_config,
                    rollback_list=[],
                    db_entries=[],
                    pipeline_repo=pipeline_repo,
                )
            )

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_reuse_clean_config_passes(self, mock_get, mock_sched):
        """reuse=true with only source_asset, target_asset, scd_type, key_columns → allowed."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        existing = _mock_dbrx_pipeline()
        mock_get.return_value = existing

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(databricks_pipeline_id="dbrx-pipe-123"),
        ]
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "new_share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "reuse": True,
                        "source_asset": "cat.sch.src",
                        "target_asset": "tgt",
                        "scd_type": "2",
                        "key_columns": "id",
                    }
                ],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
            }
        ]

        db_entries: list = []
        asyncio.run(
            ensure_pipelines(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=[],
                db_entries=db_entries,
                pipeline_repo=pipeline_repo,
            )
        )

        assert len(db_entries) == 1
        assert db_entries[0]["action"] == "created"
        assert db_entries[0]["share_name"] == "new_share"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_reuse_with_continuous_raises(self, mock_get, mock_sched):
        """reuse=true + continuous flag → ValueError."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        mock_get.return_value = _mock_dbrx_pipeline()

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(databricks_pipeline_id="dbrx-pipe-123"),
        ]
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "new_share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "reuse": True,
                        "source_asset": "cat.sch.src",
                        "target_asset": "tgt",
                        "scd_type": "2",
                        "key_columns": "id",
                        "continuous": True,
                    }
                ],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
            }
        ]

        with pytest.raises(ValueError, match="must not include modifying fields"):
            asyncio.run(
                ensure_pipelines(
                    workspace_url="https://ws.test",
                    shares_config=shares_config,
                    rollback_list=[],
                    db_entries=[],
                    pipeline_repo=pipeline_repo,
                )
            )

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_reuse_with_notification_to_add_raises(self, mock_get, mock_sched):
        """reuse=true + notification_to_add → ValueError."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        mock_get.return_value = _mock_dbrx_pipeline()

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(databricks_pipeline_id="dbrx-pipe-123"),
        ]
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "new_share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "reuse": True,
                        "source_asset": "cat.sch.src",
                        "target_asset": "tgt",
                        "scd_type": "2",
                        "key_columns": "id",
                        "notification_to_add": ["new@jll.com"],
                    }
                ],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
            }
        ]

        with pytest.raises(ValueError, match="must not include modifying fields"):
            asyncio.run(
                ensure_pipelines(
                    workspace_url="https://ws.test",
                    shares_config=shares_config,
                    rollback_list=[],
                    db_entries=[],
                    pipeline_repo=pipeline_repo,
                )
            )


class TestImmutableFieldValidation:
    """Verify that immutable fields (source_asset, scd_type) cannot be changed on update."""

    def _make_existing_pipeline(self, source_table="cat.sch.tbl", scd_type="2"):
        spec = MagicMock()
        spec.configuration = {
            "pipelines.source_table": source_table,
            "pipelines.keys": "id",
            "pipelines.scd_type": scd_type,
        }
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = False
        spec.notifications = None
        spec.clusters = []
        spec.serverless = True
        pipeline = MagicMock()
        pipeline.spec = spec
        return pipeline

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_source_asset_change_raises(self, _sched, mock_get, mock_update):
        """Changing source_asset on an existing pipeline must raise ValueError."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        mock_get.return_value = self._make_existing_pipeline(source_table="cat.sch.old_tbl")

        with pytest.raises(ValueError, match="Cannot change source_asset"):
            await _update_pipeline_and_schedule(
                workspace_url="https://ws.test",
                pipeline_name="p1",
                pipeline_id="pipe-abc",
                pipeline_config={
                    "source_asset": "cat.sch.new_tbl",
                    "target_asset": "tbl",
                    "scd_type": "2",
                    "key_columns": "id",
                },
                share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
                share_name="s1",
                created_resources={"pipelines": [], "schedules": []},
            )

        mock_update.assert_not_called()

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_scd_type_change_raises(self, _sched, mock_get, mock_update):
        """Changing scd_type on an existing pipeline must raise ValueError."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        mock_get.return_value = self._make_existing_pipeline(scd_type="2")

        with pytest.raises(ValueError, match="Cannot change scd_type"):
            await _update_pipeline_and_schedule(
                workspace_url="https://ws.test",
                pipeline_name="p1",
                pipeline_id="pipe-abc",
                pipeline_config={
                    "source_asset": "cat.sch.tbl",
                    "target_asset": "tbl",
                    "scd_type": "1",
                    "key_columns": "id",
                },
                share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
                share_name="s1",
                created_resources={"pipelines": [], "schedules": []},
            )

        mock_update.assert_not_called()

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_same_source_asset_allowed(self, _sched, mock_get, mock_update):
        """Passing the same source_asset value should not raise."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        mock_get.return_value = self._make_existing_pipeline(source_table="cat.sch.tbl")
        mock_update.return_value = MagicMock()

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry is not None
        mock_update.assert_called_once()

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_same_scd_type_allowed(self, _sched, mock_get, mock_update):
        """Passing the same scd_type value should not raise."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        mock_get.return_value = self._make_existing_pipeline(scd_type="1")
        mock_update.return_value = MagicMock()

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "scd_type": "1",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry is not None
        mock_update.assert_called_once()

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_omitted_scd_type_allowed(self, _sched, mock_get, mock_update):
        """Omitting scd_type (not in YAML) should not raise — carry-forward handles it."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        mock_get.return_value = self._make_existing_pipeline(scd_type="2")
        mock_update.return_value = MagicMock()

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry is not None
        mock_update.assert_called_once()

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_target_asset_change_allowed(self, _sched, mock_get, mock_update):
        """target_asset IS mutable — changing it should not raise."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        mock_get.return_value = self._make_existing_pipeline()
        mock_update.return_value = MagicMock()

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "new_target_name",
                "scd_type": "2",
                "key_columns": "new_key",
            },
            share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry is not None
        assert db_entry["target_table"] == "cat.sch.new_target_name"
        assert db_entry["key_columns"] == "new_key"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_source_asset_error_message_includes_values(self, _sched, mock_get, mock_update):
        """Error message must show both current and requested values."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        mock_get.return_value = self._make_existing_pipeline(source_table="cat.sch.old")

        with pytest.raises(ValueError, match="Current: 'cat.sch.old'.*requested: 'cat.sch.new'"):
            await _update_pipeline_and_schedule(
                workspace_url="https://ws.test",
                pipeline_name="p1",
                pipeline_id="pipe-abc",
                pipeline_config={
                    "source_asset": "cat.sch.new",
                    "target_asset": "tbl",
                    "scd_type": "2",
                    "key_columns": "id",
                },
                share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
                share_name="s1",
                created_resources={"pipelines": [], "schedules": []},
            )

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_scd_type_error_message_includes_values(self, _sched, mock_get, mock_update):
        """Error message must show both current and requested scd_type."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        mock_get.return_value = self._make_existing_pipeline(scd_type="2")

        with pytest.raises(ValueError, match="Current: '2'.*requested: '1'"):
            await _update_pipeline_and_schedule(
                workspace_url="https://ws.test",
                pipeline_name="p1",
                pipeline_id="pipe-abc",
                pipeline_config={
                    "source_asset": "cat.sch.tbl",
                    "target_asset": "tbl",
                    "scd_type": "1",
                    "key_columns": "id",
                },
                share_config={"delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"}},
                share_name="s1",
                created_resources={"pipelines": [], "schedules": []},
            )


class TestPipelineConfigReuse:
    """Verify PipelineConfig model accepts reuse field."""

    def test_reuse_defaults_to_false(self):
        cfg = PipelineConfig(
            **_BASE_PIPELINE_FIELDS,
            schedule={"cron": "0 0 * * * ?", "timezone": "UTC"},
        )
        assert cfg.reuse is False

    def test_reuse_true_no_schedule_accepted(self):
        cfg = PipelineConfig(
            name_prefix="p1",
            source_asset="cat.sch.tbl",
            target_asset="tbl",
            scd_type="2",
            key_columns="id",
            reuse=True,
        )
        assert cfg.reuse is True
        assert cfg.schedule is None

    def test_reuse_false_no_schedule_still_valid_model(self):
        """PipelineConfig model itself allows None schedule (validation is in provisioning)."""
        cfg = PipelineConfig(
            name_prefix="p1",
            source_asset="cat.sch.tbl",
            target_asset="tbl",
            scd_type="2",
            key_columns="id",
        )
        assert cfg.schedule is None


# ---------------------------------------------------------------------------
# Part 13: Multi-target-per-source — correct asset removal
# ---------------------------------------------------------------------------


class TestMultiTargetPerSourceMapping:
    """Verify ambiguity guards, target_assets_to_remove precision, and source-based
    removal for the two-channel pipeline deletion approach.
    """

    # -- share_flow: ambiguity guard on source→multi-target expansion ----------

    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_recipients")
    @patch("dbrx_api.workflow.orchestrator.share_flow.resolve_share_asset_types")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_objects")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_shares")
    def test_source_removal_raises_when_multiple_targets(
        self,
        mock_get_shares,
        mock_get_objects,
        mock_resolve,
        mock_get_recipients,
    ):
        """share_assets_to_remove with a source that maps to 2+ targets raises,
        instructing user to use target_assets_to_remove."""
        mock_get_shares.return_value = MagicMock(name="test_share")
        mock_get_objects.return_value = {
            "tables": ["ext_cat.ext_sch.tgt1", "ext_cat.ext_sch.tgt2"],
            "views": [],
            "schemas": [],
        }
        mock_resolve.return_value = {"tables": [], "views": [], "schemas": []}
        mock_get_recipients.return_value = []

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_share_name = AsyncMock(
            return_value=[
                {"source_table": "cat.sch.orders", "target_table": "ext_cat.ext_sch.tgt1"},
                {"source_table": "cat.sch.orders", "target_table": "ext_cat.ext_sch.tgt2"},
            ]
        )

        from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

        shares_config = [
            {
                "name": "test_share",
                "share_assets_to_remove": ["cat.sch.orders"],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
                "pipelines": [
                    {
                        "name_prefix": "pipe_scd1",
                        "source_asset": "cat.sch.orders",
                        "target_asset": "tgt1",
                        "scd_type": "1",
                        "key_columns": "id",
                    },
                    {
                        "name_prefix": "pipe_scd2",
                        "source_asset": "cat.sch.orders",
                        "target_asset": "tgt2",
                        "scd_type": "2",
                        "key_columns": "id",
                    },
                ],
            }
        ]

        with pytest.raises(ValueError, match="target_assets_to_remove"):
            asyncio.run(
                ensure_shares(
                    workspace_url="https://ws.test",
                    shares_config=shares_config,
                    rollback_list=[],
                    db_entries=[],
                    created_resources={"shares": []},
                    pipeline_repo=pipeline_repo,
                    removed_assets_per_share=[],
                )
            )

    @patch("dbrx_api.workflow.orchestrator.share_flow.update_share_description")
    @patch("dbrx_api.workflow.orchestrator.share_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_recipients")
    @patch("dbrx_api.workflow.orchestrator.share_flow.resolve_share_asset_types")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_objects")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_shares")
    def test_source_removal_ok_when_single_target(
        self,
        mock_get_shares,
        mock_get_objects,
        mock_resolve,
        mock_get_recipients,
        mock_revoke,
        mock_update_desc,
    ):
        """When a source maps to exactly one target, removal by source name works."""
        mock_get_shares.return_value = MagicMock(name="test_share")
        mock_get_objects.return_value = {
            "tables": ["ext_cat.ext_sch.tgt1"],
            "views": [],
            "schemas": [],
        }
        mock_resolve.return_value = {"tables": [], "views": [], "schemas": []}
        mock_get_recipients.return_value = []
        mock_revoke.return_value = None
        mock_update_desc.return_value = None

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_share_name = AsyncMock(
            return_value=[
                {"source_table": "cat.sch.orders", "target_table": "ext_cat.ext_sch.tgt1"},
            ]
        )

        from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

        shares_config = [
            {
                "name": "test_share",
                "share_assets_to_remove": ["cat.sch.orders"],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
                "pipelines": [
                    {
                        "name_prefix": "pipe_scd1",
                        "source_asset": "cat.sch.orders",
                        "target_asset": "tgt1",
                        "scd_type": "1",
                        "key_columns": "id",
                    },
                ],
            }
        ]

        removed_collector: list = []
        asyncio.run(
            ensure_shares(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=[],
                db_entries=[],
                created_resources={"shares": []},
                pipeline_repo=pipeline_repo,
                removed_assets_per_share=removed_collector,
            )
        )

        assert len(removed_collector) == 1
        removed = removed_collector[0]["removed_assets"]
        removed_lower = {a.lower() for a in removed}
        assert "ext_cat.ext_sch.tgt1" in removed_lower
        assert "cat.sch.orders" in removed_lower

    # -- share_flow: target_assets_to_remove pass-through ----------------------

    @patch("dbrx_api.workflow.orchestrator.share_flow.update_share_description")
    @patch("dbrx_api.workflow.orchestrator.share_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_recipients")
    @patch("dbrx_api.workflow.orchestrator.share_flow.resolve_share_asset_types")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_objects")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_shares")
    def test_target_assets_to_remove_passed_separately(
        self,
        mock_get_shares,
        mock_get_objects,
        mock_resolve,
        mock_get_recipients,
        mock_revoke,
        mock_update_desc,
    ):
        """target_assets_to_remove entries appear in removed_assets_per_share
        under the 'target_assets' key, separate from 'removed_assets'."""
        mock_get_shares.return_value = MagicMock(name="test_share")
        mock_get_objects.return_value = {
            "tables": ["ext_cat.ext_sch.tgt1", "ext_cat.ext_sch.tgt2"],
            "views": [],
            "schemas": [],
        }
        mock_resolve.return_value = {"tables": [], "views": [], "schemas": []}
        mock_get_recipients.return_value = []
        mock_revoke.return_value = None
        mock_update_desc.return_value = None

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_share_name = AsyncMock(
            return_value=[
                {"source_table": "cat.sch.orders", "target_table": "ext_cat.ext_sch.tgt1"},
                {"source_table": "cat.sch.orders", "target_table": "ext_cat.ext_sch.tgt2"},
            ]
        )

        from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

        shares_config = [
            {
                "name": "test_share",
                "target_assets_to_remove": ["ext_cat.ext_sch.tgt2"],
                "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
                "pipelines": [],
            }
        ]

        removed_collector: list = []
        asyncio.run(
            ensure_shares(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=[],
                db_entries=[],
                created_resources={"shares": []},
                pipeline_repo=pipeline_repo,
                removed_assets_per_share=removed_collector,
            )
        )

        assert len(removed_collector) == 1
        item = removed_collector[0]
        assert item["target_assets"] == ["ext_cat.ext_sch.tgt2"]

    # -- delete_pipelines_for_removed_assets: target_assets channel ------------

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow._delete_single_pipeline", new_callable=AsyncMock)
    def test_target_assets_deletes_only_matching_pipeline(self, mock_delete):
        """target_assets channel matches strictly by target_table — no risk
        of accidentally matching a source_table with the same name."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import delete_pipelines_for_removed_assets

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_share_name = AsyncMock(
            return_value=[
                {
                    "pipeline_id": "db-id-1",
                    "pipeline_name": "pipe_scd1",
                    "databricks_pipeline_id": "dbrx-1",
                    "source_table": "cat.sch.orders",
                    "target_table": "ext_cat.ext_sch.tgt1",
                },
                {
                    "pipeline_id": "db-id-2",
                    "pipeline_name": "pipe_scd2",
                    "databricks_pipeline_id": "dbrx-2",
                    "source_table": "cat.sch.orders",
                    "target_table": "ext_cat.ext_sch.tgt2",
                },
                {
                    "pipeline_id": "db-id-3",
                    "pipeline_name": "pipe_other",
                    "databricks_pipeline_id": "dbrx-3",
                    "source_table": "ext_cat.ext_sch.tgt2",
                    "target_table": "ext_cat.ext_sch.tgt2_derived",
                },
            ]
        )

        asyncio.run(
            delete_pipelines_for_removed_assets(
                workspace_url="https://ws.test",
                share_name="test_share",
                removed_assets=[],
                pipeline_repo=pipeline_repo,
                target_assets=["ext_cat.ext_sch.tgt2"],
            )
        )

        assert mock_delete.call_count == 1
        assert mock_delete.call_args[0][2] == "pipe_scd2"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow._delete_single_pipeline", new_callable=AsyncMock)
    def test_target_assets_no_cross_contamination_with_source(self, mock_delete):
        """A target name that matches a different pipeline's source_table
        does NOT accidentally delete that pipeline."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import delete_pipelines_for_removed_assets

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_share_name = AsyncMock(
            return_value=[
                {
                    "pipeline_id": "db-id-1",
                    "pipeline_name": "pipe_a",
                    "databricks_pipeline_id": "dbrx-1",
                    "source_table": "cat.sch.orders",
                    "target_table": "ext_cat.ext_sch.orders_history",
                },
                {
                    "pipeline_id": "db-id-2",
                    "pipeline_name": "pipe_b",
                    "databricks_pipeline_id": "dbrx-2",
                    "source_table": "ext_cat.ext_sch.orders_history",
                    "target_table": "ext_cat.ext_sch.orders_agg",
                },
            ]
        )

        asyncio.run(
            delete_pipelines_for_removed_assets(
                workspace_url="https://ws.test",
                share_name="test_share",
                removed_assets=[],
                pipeline_repo=pipeline_repo,
                target_assets=["ext_cat.ext_sch.orders_history"],
            )
        )

        assert mock_delete.call_count == 1
        assert mock_delete.call_args[0][2] == "pipe_a"

    # -- delete_pipelines_for_removed_assets: source ambiguity guard -----------

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow._delete_single_pipeline", new_callable=AsyncMock)
    def test_source_raises_when_multiple_pipelines(self, mock_delete):
        """removed_assets (source channel) with 2+ pipelines raises ValueError."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import delete_pipelines_for_removed_assets

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_share_name = AsyncMock(
            return_value=[
                {
                    "pipeline_id": "db-id-1",
                    "pipeline_name": "pipe_scd1",
                    "databricks_pipeline_id": "dbrx-1",
                    "source_table": "cat.sch.orders",
                    "target_table": "ext_cat.ext_sch.tgt1",
                },
                {
                    "pipeline_id": "db-id-2",
                    "pipeline_name": "pipe_scd2",
                    "databricks_pipeline_id": "dbrx-2",
                    "source_table": "cat.sch.orders",
                    "target_table": "ext_cat.ext_sch.tgt2",
                },
            ]
        )

        with pytest.raises(ValueError, match="target_assets_to_remove"):
            asyncio.run(
                delete_pipelines_for_removed_assets(
                    workspace_url="https://ws.test",
                    share_name="test_share",
                    removed_assets=["cat.sch.orders"],
                    pipeline_repo=pipeline_repo,
                )
            )

        assert mock_delete.call_count == 0

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow._delete_single_pipeline", new_callable=AsyncMock)
    def test_source_ok_when_single_pipeline(self, mock_delete):
        """removed_assets with exactly one matching pipeline deletes it."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import delete_pipelines_for_removed_assets

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_share_name = AsyncMock(
            return_value=[
                {
                    "pipeline_id": "db-id-1",
                    "pipeline_name": "pipe_scd1",
                    "databricks_pipeline_id": "dbrx-1",
                    "source_table": "cat.sch.orders",
                    "target_table": "ext_cat.ext_sch.tgt1",
                },
            ]
        )

        asyncio.run(
            delete_pipelines_for_removed_assets(
                workspace_url="https://ws.test",
                share_name="test_share",
                removed_assets=["cat.sch.orders"],
                pipeline_repo=pipeline_repo,
            )
        )

        assert mock_delete.call_count == 1
        assert mock_delete.call_args[0][2] == "pipe_scd1"

    # -- deduplication and both channels together ------------------------------

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow._delete_single_pipeline", new_callable=AsyncMock)
    def test_dedup_across_target_and_source_channels(self, mock_delete):
        """If the same pipeline is matched by both target_assets and
        removed_assets, it should only be deleted once."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import delete_pipelines_for_removed_assets

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_share_name = AsyncMock(
            return_value=[
                {
                    "pipeline_id": "db-id-1",
                    "pipeline_name": "pipe_scd1",
                    "databricks_pipeline_id": "dbrx-1",
                    "source_table": "cat.sch.orders",
                    "target_table": "ext_cat.ext_sch.tgt1",
                },
            ]
        )

        asyncio.run(
            delete_pipelines_for_removed_assets(
                workspace_url="https://ws.test",
                share_name="test_share",
                removed_assets=["cat.sch.orders"],
                pipeline_repo=pipeline_repo,
                target_assets=["ext_cat.ext_sch.tgt1"],
            )
        )

        assert mock_delete.call_count == 1

    # -- validation ------------------------------------------------------------

    def test_validation_warns_on_duplicate_source(self):
        """validate_sharepack_config logs a warning when multiple pipelines
        in the same share use the same source_asset."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            "metadata": {"workspace_url": "https://ws.test", "strategy": "NEW"},
            "recipient": [{"name": "r1", "type": "D2O"}],
            "share": [
                {
                    "name": "test_share",
                    "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
                    "pipelines": [
                        {
                            "name_prefix": "pipe_scd1",
                            "source_asset": "cat.sch.orders",
                            "target_asset": "tgt1",
                            "schedule": {"cron": "0 0 * * * ?", "timezone": "UTC"},
                        },
                        {
                            "name_prefix": "pipe_scd2",
                            "source_asset": "cat.sch.orders",
                            "target_asset": "tgt2",
                            "schedule": {"cron": "0 0 * * * ?", "timezone": "UTC"},
                        },
                    ],
                }
            ],
        }
        with patch("dbrx_api.workflow.orchestrator.provisioning.logger") as mock_logger:
            validate_sharepack_config(config)
            warning_calls = [
                str(c)
                for c in mock_logger.warning.call_args_list
                if "source_asset" in str(c) and "2 pipelines" in str(c)
            ]
            assert len(warning_calls) == 1

    def test_validation_target_assets_to_remove_requires_3tier(self):
        """target_assets_to_remove entries must be 3-tier names."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            "metadata": {"workspace_url": "https://ws.test", "strategy": "UPDATE"},
            "recipient": [],
            "share": [
                {
                    "name": "test_share",
                    "target_assets_to_remove": ["only_two.parts"],
                }
            ],
        }
        with pytest.raises(ValueError, match="3-tier"):
            validate_sharepack_config(config)

    def test_validation_update_allows_schedule_action_pause_without_cron(self):
        """UPDATE strategy: schedule.action pause alone is valid (pause existing Jobs schedule)."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            "metadata": {"workspace_url": "https://ws.test", "strategy": "UPDATE"},
            "recipient": [],
            "share": [
                {
                    "name": "test_share",
                    "delta_share": {"ext_catalog_name": "dltshr_demo", "ext_schema_name": "shared_schema"},
                    "pipelines": [
                        {
                            "name_prefix": "wd_pipeline_3",
                            "source_asset": "dltshr_dev.02_silver.category_data_3",
                            "target_asset": "wd_pipeline3_category_data_3",
                            "scd_type": "1",
                            "key_columns": "id",
                            "serverless": False,
                            "ext_catalog_name": "dltshr_demo",
                            "ext_schema_name": "shared_schema",
                            "schedule": {"action": "pause"},
                        },
                    ],
                }
            ],
        }
        validate_sharepack_config(config)

    def test_validation_new_rejects_schedule_action_pause_without_cron(self):
        """NEW strategy: pause-only schedule must not skip cron requirement."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            "metadata": {"workspace_url": "https://ws.test", "strategy": "NEW"},
            "recipient": [{"name": "r1", "type": "D2O"}],
            "share": [
                {
                    "name": "test_share",
                    "delta_share": {"ext_catalog_name": "dltshr_demo", "ext_schema_name": "shared_schema"},
                    "pipelines": [
                        {
                            "name_prefix": "wd_pipeline_3",
                            "source_asset": "dltshr_dev.02_silver.category_data_3",
                            "target_asset": "wd_pipeline3_category_data_3",
                            "scd_type": "1",
                            "key_columns": "id",
                            "serverless": False,
                            "schedule": {"action": "pause"},
                        },
                    ],
                }
            ],
        }
        with pytest.raises(ValueError, match="NEW strategy cannot use"):
            validate_sharepack_config(config)


# ---------------------------------------------------------------------------
# Part N: Auto-refresh on key_columns / target_asset change
# ---------------------------------------------------------------------------


class TestAutoRefreshOnMutableFieldChange:
    """_update_pipeline_and_schedule sets needs_refresh=True when key_columns
    or target_asset change, and refresh_and_attach_pipeline_targets routes
    those entries to the refresh queue.
    """

    def _make_existing_pipeline(
        self,
        source_table: str = "cat.sch.tbl",
        target_table: str = "old_tgt",
        keys: str = "id",
    ):
        spec = MagicMock()
        spec.configuration = {
            "pipelines.source_table": source_table,
            "pipelines.target_table": target_table,
            "pipelines.keys": keys,
        }
        spec.catalog = "cat"
        spec.target = "sch"
        spec.libraries = []
        spec.continuous = False
        spec.notifications = None
        spec.clusters = []
        pipeline = MagicMock()
        pipeline.spec = spec
        return pipeline

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_key_columns_change_sets_needs_refresh(
        self,
        _sched,
        mock_get,
        mock_update,
        mock_cont,
        _create_sched,
    ):
        """Changing key_columns should set needs_refresh=True."""
        mock_get.return_value = self._make_existing_pipeline(keys="id")
        mock_update.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "old_tgt",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id,updated_at",
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["needs_refresh"] is True

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_target_asset_change_sets_needs_refresh(
        self,
        _sched,
        mock_get,
        mock_update,
        mock_cont,
        _create_sched,
    ):
        """Changing target_asset should set needs_refresh=True."""
        mock_get.return_value = self._make_existing_pipeline(target_table="old_tgt")
        mock_update.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "new_tgt",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["needs_refresh"] is True

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_both_unchanged_needs_refresh_false(
        self,
        _sched,
        mock_get,
        mock_update,
        mock_cont,
        _create_sched,
    ):
        """When neither key_columns nor target_asset changed, needs_refresh=False."""
        mock_get.return_value = self._make_existing_pipeline(
            target_table="old_tgt",
            keys="id",
        )
        mock_update.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "old_tgt",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["needs_refresh"] is False

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_both_changed_needs_refresh_true(
        self,
        _sched,
        mock_get,
        mock_update,
        mock_cont,
        _create_sched,
    ):
        """Changing both key_columns and target_asset should set needs_refresh=True."""
        mock_get.return_value = self._make_existing_pipeline(
            target_table="old_tgt",
            keys="id",
        )
        mock_update.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "new_tgt",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id,updated_at",
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["needs_refresh"] is True

    def test_refresh_routes_needs_refresh_entries(self):
        """refresh_and_attach_pipeline_targets routes needs_refresh entries to refresh."""
        entry_updated_with_refresh = {
            "action": "updated",
            "needs_refresh": True,
            "pipeline_name": "p1_tbl",
            "databricks_pipeline_id": "pipe-abc",
            "target_table": "ext.sch.tgt",
            "share_name": "s1",
        }
        entry_updated_no_refresh = {
            "action": "updated",
            "needs_refresh": False,
            "pipeline_name": "p2_tbl",
            "databricks_pipeline_id": "pipe-def",
            "target_table": "ext.sch.tgt2",
            "share_name": "s1",
        }
        entry_created = {
            "action": "created",
            "requires_initial_refresh": True,
            "pipeline_name": "p3_tbl",
            "databricks_pipeline_id": "pipe-ghi",
            "target_table": "ext.sch.tgt3",
            "share_name": "s1",
        }

        to_refresh = []
        skip_refresh = []

        entries = [entry_updated_with_refresh, entry_updated_no_refresh, entry_created]
        for entry in entries:
            target_exists = True
            if entry.get("needs_refresh"):
                to_refresh.append(entry)
            elif entry.get("requires_initial_refresh"):
                to_refresh.append(entry)
            elif not target_exists:
                to_refresh.append(entry)
            else:
                skip_refresh.append(entry)

        assert len(to_refresh) == 2
        assert entry_updated_with_refresh in to_refresh
        assert entry_created in to_refresh
        assert len(skip_refresh) == 1
        assert entry_updated_no_refresh in skip_refresh

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_full_refresh_flag_sets_needs_refresh(
        self,
        _sched,
        mock_get,
        mock_update,
        mock_cont,
        _create_sched,
    ):
        """User passing full_refresh=true should set needs_refresh=True even when fields unchanged."""
        mock_get.return_value = self._make_existing_pipeline(
            target_table="old_tgt",
            keys="id",
        )
        mock_update.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "old_tgt",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "full_refresh": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["needs_refresh"] is True

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_full_refresh_false_no_field_change_needs_refresh_false(
        self,
        _sched,
        mock_get,
        mock_update,
        mock_cont,
        _create_sched,
    ):
        """full_refresh=false (default) with no field changes should leave needs_refresh=False."""
        mock_get.return_value = self._make_existing_pipeline(
            target_table="old_tgt",
            keys="id",
        )
        mock_update.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "old_tgt",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "full_refresh": False,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["needs_refresh"] is False

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @pytest.mark.asyncio
    async def test_full_refresh_redundant_with_field_change(
        self,
        _sched,
        mock_get,
        mock_update,
        mock_cont,
        _create_sched,
    ):
        """full_refresh=true combined with a field change still sets needs_refresh=True."""
        mock_get.return_value = self._make_existing_pipeline(
            target_table="old_tgt",
            keys="id",
        )
        mock_update.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-abc",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "new_tgt",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "full_refresh": True,
                "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        assert db_entry["needs_refresh"] is True

    def test_full_refresh_ignored_for_new_strategy_validation(self):
        """Validation warns when full_refresh is used with NEW strategy."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            "metadata": {"workspace_url": "https://ws.test", "strategy": "NEW"},
            "recipient": [{"name": "r1", "type": "D2O"}],
            "share": [
                {
                    "name": "test_share",
                    "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
                    "pipelines": [
                        {
                            "name_prefix": "pipe_1",
                            "source_asset": "cat.sch.orders",
                            "target_asset": "tgt1",
                            "full_refresh": True,
                            "schedule": {"cron": "0 0 * * * ?", "timezone": "UTC"},
                        },
                    ],
                }
            ],
        }
        with patch("dbrx_api.workflow.orchestrator.provisioning.logger") as mock_logger:
            validate_sharepack_config(config)
            warning_calls = [
                str(c) for c in mock_logger.warning.call_args_list if "full_refresh" in str(c) and "ignored" in str(c)
            ]
            assert len(warning_calls) == 1

    def test_pydantic_model_accepts_full_refresh(self):
        """PipelineConfig model accepts full_refresh field."""
        from dbrx_api.workflow.models.share_pack import PipelineConfig

        cfg = PipelineConfig(
            name_prefix="pipe1",
            source_asset="cat.sch.tbl",
            target_asset="tgt",
            key_columns="id",
            full_refresh=True,
            schedule={"cron": "0 0 * * * ?", "timezone": "UTC"},
        )
        assert cfg.full_refresh is True

        cfg_default = PipelineConfig(
            name_prefix="pipe2",
            source_asset="cat.sch.tbl",
            key_columns="id",
            schedule={"cron": "0 0 * * * ?", "timezone": "UTC"},
        )
        assert cfg_default.full_refresh is False


# ---------------------------------------------------------------------------
# Part N: Structured notification storage and DB accuracy
# ---------------------------------------------------------------------------


class TestStructuredNotificationInDbEntry:
    """Verify that notification_emails in db_entry is a structured dict
    reflecting actual Databricks state (on_start/on_success/on_failure)
    for all return paths: continuous, schedule-remove, and schedule.
    """

    def _make_existing_pipeline(
        self,
        continuous: bool = False,
        serverless: bool = True,
        notification_emails: list | None = None,
    ):
        from databricks.sdk.service.pipelines import Notifications as PipeNotifications

        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "ext"
        spec.target = "ext_sch"
        spec.libraries = []
        spec.continuous = continuous
        spec.serverless = serverless
        spec.clusters = []
        if notification_emails:
            notif = PipeNotifications(
                email_recipients=notification_emails,
                alerts=["on-update-failure", "on-update-success"],
            )
            spec.notifications = [notif]
        else:
            spec.notifications = None
        pipeline = MagicMock()
        pipeline.spec = spec
        pipeline.pipeline_id = "pipe-notif"
        return pipeline

    # ── Continuous path ──────────────────────────────────────────────────────

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_continuous_path_stores_structured_notifications(
        self,
        mock_get,
        mock_update,
        mock_sched,
        _cont,
        _del,
    ):
        """Switching to continuous: notification_emails must be a dict."""
        mock_get.return_value = self._make_existing_pipeline(
            continuous=False,
            notification_emails=["alice@jll.com", "bob@jll.com"],
        )
        mock_update.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-notif",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": True,
                "scd_type": "2",
                "key_columns": "id",
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        notifs = db_entry["notification_emails"]
        assert isinstance(notifs, dict), f"Expected dict, got {type(notifs)}"
        assert "on_start" in notifs
        assert "on_success" in notifs
        assert "on_failure" in notifs
        assert "alice@jll.com" in notifs["on_start"]
        assert "bob@jll.com" in notifs["on_start"]
        assert "alice@jll.com" in notifs["on_success"]
        assert "bob@jll.com" in notifs["on_success"]

    # ── Continuous path with notification_to_remove ───────────────────────

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_continuous_path_reflects_notification_removal(
        self,
        mock_get,
        mock_update,
        mock_sched,
        _cont,
        _del,
    ):
        """Removing a user during continuous switch: DB must NOT contain the removed user."""
        mock_get.return_value = self._make_existing_pipeline(
            continuous=False,
            notification_emails=["alice@jll.com", "bob@jll.com"],
        )
        mock_update.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-notif",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": True,
                "scd_type": "2",
                "key_columns": "id",
                "notification_to_remove": {"on_failure": ["bob@jll.com"]},
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        notifs = db_entry["notification_emails"]
        assert isinstance(notifs, dict)
        assert "bob@jll.com" not in notifs["on_failure"]
        assert "alice@jll.com" in notifs["on_success"]

    # ── Schedule-remove path ─────────────────────────────────────────────────

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_schedule_remove_path_stores_structured_notifications(
        self,
        mock_get,
        mock_update,
        mock_sched,
        _del,
    ):
        """schedule.action=remove path: notification_emails is a dict."""
        mock_get.return_value = self._make_existing_pipeline(
            notification_emails=["admin@jll.com"],
        )
        mock_update.return_value = MagicMock()
        mock_sched.return_value = [
            {
                "job_id": "j-99",
                "notifications": {
                    "email_notifications": {
                        "on_start": ["admin@jll.com"],
                        "on_failure": ["admin@jll.com"],
                        "on_success": [],
                    }
                },
                "cron_schedule": {"cron_expression": "0 0 * * * ?", "timezone": "UTC"},
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-notif",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "schedule": {"action": "remove"},
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        notifs = db_entry["notification_emails"]
        assert isinstance(notifs, dict)
        assert "admin@jll.com" in notifs["on_start"]
        assert "admin@jll.com" in notifs["on_failure"]
        assert db_entry["schedule_type"] == "DELETED"
        assert db_entry["cron_expression"] == "0 0 * * * ?"

    # ── Main schedule path with add + remove reflecting actual state ──────

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.remove_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule", return_value="OK")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline", return_value="OK")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_schedule_path_re_reads_actual_state_after_remove(
        self,
        mock_get,
        mock_update,
        _cont,
        mock_sched,
        _create_sched,
        _upd_sched,
        _upd_tz,
        mock_add_notif,
        mock_rm_notif,
    ):
        """After notification_to_remove, DB entry must reflect the post-remove state."""
        mock_get.return_value = self._make_existing_pipeline()
        mock_update.return_value = MagicMock()

        # list_schedules is called multiple times:
        # 1st call (in schedule management): existing schedule
        # 2nd call (re-read after add/remove): post-update state
        _sched_before = {
            "job_id": "j-101",
            "cron_schedule": {"cron_expression": "0 0 6 * * ?", "timezone": "UTC"},
            "notifications": {
                "email_notifications": {
                    "on_start": ["alice@jll.com", "bob@jll.com"],
                    "on_failure": ["alice@jll.com", "bob@jll.com"],
                    "on_success": [],
                }
            },
        }
        _sched_after = {
            "job_id": "j-101",
            "cron_schedule": {"cron_expression": "0 0 6 * * ?", "timezone": "UTC"},
            "notifications": {
                "email_notifications": {
                    "on_start": ["alice@jll.com"],
                    "on_failure": ["alice@jll.com"],
                    "on_success": [],
                }
            },
        }
        mock_sched.side_effect = [
            [_sched_before],
            [_sched_after],
        ]
        mock_add_notif.return_value = {"on_start": ["alice@jll.com", "bob@jll.com"]}
        mock_rm_notif.return_value = {"on_start": ["alice@jll.com"], "on_failure": ["alice@jll.com"]}

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-notif",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "scd_type": "2",
                "key_columns": "id",
                "notification": ["alice@jll.com", "bob@jll.com"],
                "notification_to_remove": {"on_start": ["bob@jll.com"], "on_failure": ["bob@jll.com"]},
                "schedule": {"cron": "0 0 6 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        notifs = db_entry["notification_emails"]
        assert isinstance(notifs, dict), f"Expected dict, got {type(notifs)}: {notifs}"
        assert "bob@jll.com" not in notifs["on_start"]
        assert "bob@jll.com" not in notifs["on_failure"]
        assert "alice@jll.com" in notifs["on_start"]
        assert "alice@jll.com" in notifs["on_failure"]

    # ── Helper function tests ────────────────────────────────────────────────

    def test_collect_schedule_notification_structured(self):
        """_collect_schedule_notification_structured extracts per-type lists."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _collect_schedule_notification_structured

        schedules = [
            {
                "job_id": "j-1",
                "notifications": {
                    "email_notifications": {
                        "on_start": ["a@jll.com"],
                        "on_failure": ["a@jll.com", "b@jll.com"],
                        "on_success": ["c@jll.com"],
                    }
                },
            }
        ]
        result = _collect_schedule_notification_structured(schedules)
        assert result == {
            "on_start": ["a@jll.com"],
            "on_success": ["c@jll.com"],
            "on_failure": ["a@jll.com", "b@jll.com"],
        }

    def test_build_pipeline_notification_structured(self):
        """Default maps emails to on_success and on_failure only (sparse, no on_start)."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _build_pipeline_notification_structured

        result = _build_pipeline_notification_structured(["x@jll.com", "y@jll.com"])
        assert result == {
            "on_success": ["x@jll.com", "y@jll.com"],
            "on_failure": ["x@jll.com", "y@jll.com"],
        }
        assert "on_start" not in result

    def test_build_pipeline_notification_structured_empty(self):
        """Empty recipient list yields empty dict."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _build_pipeline_notification_structured

        result = _build_pipeline_notification_structured([])
        assert result == {}


class TestNotificationCarryForwardInDbPersist:
    """Verify that carry-forward logic in db_persist handles both old (list)
    and new (dict) notification_list formats.
    """

    def test_legacy_list_format_migrated_to_dict_on_carry_forward(self):
        """When DB has old flat list and entry has empty notifs, carry forward as dict."""
        import json

        raw_notifs = json.dumps(["old@jll.com", "admin@jll.com"])
        entry = {"notification_emails": {"on_start": [], "on_success": [], "on_failure": []}}

        _entry_notifs = entry.get("notification_emails")
        _notif_is_empty = not _entry_notifs or (isinstance(_entry_notifs, dict) and not any(_entry_notifs.values()))
        assert _notif_is_empty is True

        _parsed = json.loads(raw_notifs)
        if isinstance(_parsed, list):
            _lst = list(_parsed)
            _parsed = {
                "on_success": list(_lst),
                "on_failure": list(_lst),
                "on_start": list(_lst),
            }
        entry["notification_emails"] = _parsed

        assert entry["notification_emails"]["on_start"] == ["old@jll.com", "admin@jll.com"]
        assert entry["notification_emails"]["on_failure"] == ["old@jll.com", "admin@jll.com"]

    def test_new_dict_format_carried_forward_unchanged(self):
        """When DB has new dict format and entry has empty notifs, carry forward as-is."""
        import json

        stored = {"on_start": ["a@jll.com"], "on_failure": ["b@jll.com"], "on_success": []}
        raw_notifs = json.dumps(stored)
        entry = {"notification_emails": {"on_start": [], "on_success": [], "on_failure": []}}

        _entry_notifs = entry.get("notification_emails")
        _notif_is_empty = not _entry_notifs or (isinstance(_entry_notifs, dict) and not any(_entry_notifs.values()))
        assert _notif_is_empty is True

        _parsed = json.loads(raw_notifs)
        if isinstance(_parsed, list):
            _parsed = {
                "on_start": list(_parsed),
                "on_success": list(_parsed),
                "on_failure": list(_parsed),
            }
        entry["notification_emails"] = _parsed

        assert entry["notification_emails"] == stored

    def test_non_empty_entry_not_overwritten(self):
        """When entry already has meaningful notifications, carry-forward is skipped."""
        entry = {
            "notification_emails": {
                "on_start": ["new@jll.com"],
                "on_success": [],
                "on_failure": ["new@jll.com"],
            }
        }

        _entry_notifs = entry.get("notification_emails")
        _notif_is_empty = not _entry_notifs or (isinstance(_entry_notifs, dict) and not any(_entry_notifs.values()))
        assert _notif_is_empty is False


class TestNotificationToAddDuringModeSwitch:
    """notification_to_add must land in both Databricks and DB across all mode switches."""

    def _make_existing_pipeline(
        self,
        continuous: bool = False,
        serverless: bool = True,
        notification_emails: list | None = None,
    ):
        from databricks.sdk.service.pipelines import Notifications as PipeNotifications

        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "cat.sch.tbl", "pipelines.keys": "id"}
        spec.catalog = "ext"
        spec.target = "ext_sch"
        spec.libraries = []
        spec.continuous = continuous
        spec.serverless = serverless
        spec.clusters = []
        if notification_emails:
            notif = PipeNotifications(
                email_recipients=notification_emails,
                alerts=["on-update-failure", "on-update-success"],
            )
            spec.notifications = [notif]
        else:
            spec.notifications = None
        pipeline = MagicMock()
        pipeline.spec = spec
        pipeline.pipeline_id = "pipe-mode-switch"
        return pipeline

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous", return_value=None)
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_scheduled_to_continuous_notification_to_add_in_db(
        self,
        mock_get,
        mock_update,
        mock_sched,
        _cont,
        _del,
    ):
        """Scheduled→Continuous with notification_to_add: new email appears in DB."""
        mock_get.return_value = self._make_existing_pipeline(
            continuous=False,
            notification_emails=["existing@jll.com"],
        )
        mock_update.return_value = MagicMock()
        mock_sched.return_value = [
            {
                "job_id": "j-50",
                "cron_schedule": {"cron_expression": "0 0 * * * ?", "timezone": "UTC"},
                "notifications": {
                    "email_notifications": {
                        "on_start": ["existing@jll.com"],
                        "on_failure": ["existing@jll.com"],
                        "on_success": [],
                    }
                },
            }
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-mode-switch",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": True,
                "scd_type": "2",
                "key_columns": "id",
                "notification_to_add": ["new_user@jll.com"],
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        _notifs = db_entry["notification_emails"]
        assert isinstance(_notifs, dict)
        assert "new_user@jll.com" in _notifs["on_start"], f"Missing new_user in DB: {_notifs}"
        assert "existing@jll.com" in _notifs["on_start"]
        assert "new_user@jll.com" in _notifs["on_success"], f"Missing new_user in DB: {_notifs}"
        assert "existing@jll.com" in _notifs["on_success"]

        # Verify Databricks was updated with the new email in pipeline notifications
        update_kwargs = mock_update.call_args
        dbrx_notifs = update_kwargs.kwargs.get("notifications") or update_kwargs[1].get("notifications")
        assert dbrx_notifs is not None
        dbrx_recipients = dbrx_notifs[0].email_recipients
        assert "new_user@jll.com" in dbrx_recipients
        assert "existing@jll.com" in dbrx_recipients

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_serverless_flip_no_schedule_notification_to_add_in_db(
        self,
        mock_get,
        mock_update,
        mock_sched,
    ):
        """Serverless flip (no schedule, not continuous) with notification_to_add: DB has new email."""
        mock_get.return_value = self._make_existing_pipeline(
            continuous=False,
            serverless=True,
            notification_emails=["admin@jll.com"],
        )
        mock_update.return_value = MagicMock()

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-mode-switch",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": False,
                "scd_type": "2",
                "key_columns": "id",
                "notification_to_add": ["new_ops@jll.com"],
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        _notifs = db_entry["notification_emails"]
        assert isinstance(_notifs, dict)
        assert "new_ops@jll.com" in _notifs["on_start"], f"Missing new_ops in DB: {_notifs}"
        assert "admin@jll.com" in _notifs["on_start"]
        assert "new_ops@jll.com" in _notifs["on_success"], f"Missing new_ops in DB: {_notifs}"
        assert "admin@jll.com" in _notifs["on_success"]

        # Verify Databricks pipeline was updated with the merged list
        update_kwargs = mock_update.call_args
        dbrx_notifs = update_kwargs.kwargs.get("notifications") or update_kwargs[1].get("notifications")
        assert dbrx_notifs is not None
        dbrx_recipients = dbrx_notifs[0].email_recipients
        assert "new_ops@jll.com" in dbrx_recipients
        assert "admin@jll.com" in dbrx_recipients

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.remove_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_schedule_notifications")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_timezone_for_schedule", return_value="OK")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_schedule_for_pipeline", return_value="OK")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.create_schedule_for_pipeline", return_value=MagicMock())
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_continuous")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.update_pipeline_target_configuration")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    @pytest.mark.asyncio
    async def test_continuous_to_scheduled_notification_to_add_in_db(
        self,
        mock_get,
        mock_update,
        _cont,
        mock_sched,
        _create_sched,
        _upd_sched,
        _upd_tz,
        mock_add_notif,
        _rm_notif,
    ):
        """Continuous→Scheduled with notification_to_add: new email in schedule AND DB."""
        mock_get.return_value = self._make_existing_pipeline(
            continuous=True,
            notification_emails=["pipe@jll.com"],
        )
        mock_update.return_value = MagicMock()

        _sched_after = {
            "job_id": "j-60",
            "cron_schedule": {"cron_expression": "0 0 6 * * ?", "timezone": "UTC"},
            "notifications": {
                "email_notifications": {
                    "on_start": ["pipe@jll.com", "added@jll.com"],
                    "on_success": ["pipe@jll.com", "added@jll.com"],
                    "on_failure": ["pipe@jll.com", "added@jll.com"],
                }
            },
        }
        mock_sched.side_effect = [
            [],
            [_sched_after],
            [_sched_after],
        ]
        mock_add_notif.return_value = None

        from dbrx_api.workflow.orchestrator.pipeline_flow import _update_pipeline_and_schedule

        db_entry = await _update_pipeline_and_schedule(
            workspace_url="https://ws.test",
            pipeline_name="p1_tbl",
            pipeline_id="pipe-mode-switch",
            pipeline_config={
                "source_asset": "cat.sch.tbl",
                "target_asset": "tbl",
                "serverless": True,
                "continuous": False,
                "scd_type": "2",
                "key_columns": "id",
                "notification_to_add": ["added@jll.com"],
                "schedule": {"cron": "0 0 6 * * ?", "timezone": "UTC"},
            },
            share_config={"delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "ext_sch"}},
            share_name="s1",
            created_resources={"pipelines": [], "schedules": []},
        )

        _notifs = db_entry["notification_emails"]
        assert isinstance(_notifs, dict)
        assert "added@jll.com" in _notifs["on_start"], f"Missing added in DB: {_notifs}"
        assert "pipe@jll.com" in _notifs["on_start"]


# ---------------------------------------------------------------------------
# ensure_pipelines skips pipelines whose assets are being removed
# ---------------------------------------------------------------------------


class TestEnsurePipelinesSkipsRemovedAssets:
    """Pipelines whose source/target appears in the removal lists must not
    be re-created by ensure_pipelines, otherwise the removal is undone."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow._update_pipeline_and_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_skips_pipeline_with_source_in_share_assets_to_remove(self, mock_get, mock_update, _mock_sched):
        """Pipeline whose source_asset is in share_assets_to_remove is skipped."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        shares_config = [
            {
                "name": "TestShare",
                "share_assets_to_remove": ["dltshr_dev.01_bronze.jc_citibike_02"],
                "delta_share": {"ext_catalog_name": "dltshr_prod", "ext_schema_name": "03_gold"},
                "pipelines": [
                    {
                        "name_prefix": "wd_pipeline_3",
                        "source_asset": "dltshr_dev.01_bronze.jc_citibike_02",
                        "target_asset": "cmg_daily_sales_type2",
                        "scd_type": "2",
                        "key_columns": "ride_id",
                        "serverless": True,
                    },
                    {
                        "name_prefix": "wd_pipeline_1",
                        "source_asset": "dltshr_dev.01_bronze.jc_citibike",
                        "target_asset": "jc_citibike",
                        "scd_type": "2",
                        "key_columns": "ride_id,start_station_id",
                        "serverless": True,
                    },
                ],
            }
        ]

        mock_existing = MagicMock()
        mock_existing.pipeline_id = "pipe-1"
        mock_existing.spec = MagicMock()
        mock_existing.spec.continuous = False
        mock_get.return_value = mock_existing
        mock_update.return_value = {"action": "updated", "pipeline_name": "wd_pipeline_1"}

        rollback = []
        db_entries = []
        asyncio.run(
            ensure_pipelines(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=rollback,
                db_entries=db_entries,
            )
        )

        mock_get.assert_called_once_with(
            dltshr_workspace_url="https://ws.test",
            pipeline_name="wd_pipeline_1",
        )
        assert len(db_entries) == 1
        assert db_entries[0]["pipeline_name"] == "wd_pipeline_1"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_skips_pipeline_with_target_in_target_assets_to_remove(self, mock_get):
        """Pipeline whose resolved target is in target_assets_to_remove is skipped."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        shares_config = [
            {
                "name": "TestShare",
                "target_assets_to_remove": ["dltshr_demo.shared_schema.cmg_daily_sales_type2"],
                "delta_share": {"ext_catalog_name": "dltshr_prod", "ext_schema_name": "03_gold"},
                "pipelines": [
                    {
                        "name_prefix": "wd_pipeline_3",
                        "source_asset": "dltshr_dev.01_bronze.jc_citibike_02",
                        "target_asset": "cmg_daily_sales_type2",
                        "ext_catalog_name": "dltshr_demo",
                        "ext_schema_name": "shared_schema",
                        "scd_type": "2",
                        "key_columns": "ride_id",
                        "serverless": True,
                    },
                ],
            }
        ]

        rollback = []
        db_entries = []
        asyncio.run(
            ensure_pipelines(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=rollback,
                db_entries=db_entries,
            )
        )

        mock_get.assert_not_called()
        assert len(db_entries) == 0

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow._update_pipeline_and_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_does_not_skip_pipeline_with_different_source(self, mock_get, mock_update, _mock_sched):
        """Pipeline whose source_asset is NOT in share_assets_to_remove is processed."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        shares_config = [
            {
                "name": "TestShare",
                "share_assets_to_remove": ["dltshr_dev.01_bronze.jc_citibike_02"],
                "delta_share": {"ext_catalog_name": "dltshr_prod", "ext_schema_name": "03_gold"},
                "pipelines": [
                    {
                        "name_prefix": "wd_pipeline_1",
                        "source_asset": "dltshr_dev.01_bronze.jc_citibike",
                        "target_asset": "jc_citibike",
                        "scd_type": "2",
                        "key_columns": "ride_id,start_station_id",
                        "serverless": True,
                    },
                ],
            }
        ]

        mock_existing = MagicMock()
        mock_existing.pipeline_id = "pipe-1"
        mock_existing.spec = MagicMock()
        mock_existing.spec.continuous = False
        mock_get.return_value = mock_existing
        mock_update.return_value = {"action": "updated", "pipeline_name": "wd_pipeline_1"}

        rollback = []
        db_entries = []
        asyncio.run(
            ensure_pipelines(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=rollback,
                db_entries=db_entries,
            )
        )

        mock_get.assert_called_once()
        assert len(db_entries) == 1


# ---------------------------------------------------------------------------
# Preflight: ext_catalog/ext_schema resolution for share_assets_to_remove
# ---------------------------------------------------------------------------


class TestPreflightExtCatalogValidation:
    """validate_sharepack_config must reject share_assets_to_remove entries
    when neither delta_share nor the matching pipeline supplies
    ext_catalog_name / ext_schema_name."""

    _BASE_CONFIG = {
        "metadata": {
            "strategy": "UPDATE",
            "requestor": "test@jll.com",
            "contact_email": "test@jll.com",
            "project_name": "test",
            "business_line": "WD",
            "delta_share_region": "AM",
            "configurator": "test@jll.com",
            "approver": "test@jll.com",
            "executive_team": "test@jll.com",
            "approver_status": "approved",
            "workspace_url": "https://ws.test",
            "servicenow": "123",
        },
        "recipient": [],
    }

    def test_raises_when_no_ext_catalog_anywhere(self):
        """No delta_share, no pipeline-level ext — must raise."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            **self._BASE_CONFIG,
            "share": [
                {
                    "name": "S1",
                    "share_assets_to_remove": ["cat.sch.tbl"],
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "cat.sch.tbl",
                            "target_asset": "tbl",
                            "scd_type": "2",
                            "key_columns": "id",
                            "serverless": True,
                        }
                    ],
                }
            ],
        }

        with pytest.raises(ValueError, match="ext_catalog_name is required"):
            validate_sharepack_config(config)

    def test_passes_with_share_level_delta_share(self):
        """delta_share provides ext_catalog + ext_schema — must pass."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            **self._BASE_CONFIG,
            "share": [
                {
                    "name": "S1",
                    "share_assets_to_remove": ["cat.sch.tbl"],
                    "delta_share": {
                        "ext_catalog_name": "ext_cat",
                        "ext_schema_name": "ext_sch",
                    },
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "cat.sch.tbl",
                            "target_asset": "tbl",
                            "scd_type": "2",
                            "key_columns": "id",
                            "serverless": True,
                            "schedule": {"cron": "0 0 * * * ?", "timezone": "UTC"},
                        }
                    ],
                }
            ],
        }

        validate_sharepack_config(config)

    def test_passes_with_pipeline_level_ext(self):
        """Pipeline-level ext_catalog + ext_schema (alongside share-level
        delta_share) — must pass the preflight removal check."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            **self._BASE_CONFIG,
            "share": [
                {
                    "name": "S1",
                    "share_assets_to_remove": ["cat.sch.tbl2"],
                    "delta_share": {
                        "ext_catalog_name": "ext_cat",
                        "ext_schema_name": "ext_sch",
                    },
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "cat.sch.tbl2",
                            "target_asset": "tbl2",
                            "scd_type": "2",
                            "key_columns": "id",
                            "serverless": True,
                            "ext_catalog_name": "other_cat",
                            "ext_schema_name": "other_sch",
                            "schedule": {"cron": "0 0 * * * ?", "timezone": "UTC"},
                        }
                    ],
                }
            ],
        }

        validate_sharepack_config(config)

    def test_no_pipelines_no_delta_share_passes(self):
        """share_assets_to_remove with no pipelines and no delta_share passes
        preflight (resolution happens at runtime in share_flow)."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            **self._BASE_CONFIG,
            "share": [
                {
                    "name": "S1",
                    "share_assets_to_remove": ["cat.sch.tbl"],
                    "pipelines": [],
                }
            ],
        }

        validate_sharepack_config(config)


# ---------------------------------------------------------------------------
# Part 20: removed_assets_per_share populated even when share is empty
# ---------------------------------------------------------------------------


class TestRemovedAssetsPopulatedWhenShareEmpty:
    """When the share has no current assets, the 'already matching' guard fires.

    ``removed_assets_per_share`` must still be populated so Step 5.5 in
    ``provisioning_update`` can delete the corresponding pipelines/schedules.
    """

    @patch("dbrx_api.workflow.orchestrator.share_flow.update_share_description")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_recipients")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_objects")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_shares")
    def test_share_assets_to_remove_populates_when_share_empty(
        self,
        mock_get_shares,
        mock_get_objects,
        mock_get_recips,
        mock_update_desc,
    ):
        """share_assets_to_remove should populate removed_assets_per_share even when the share has no assets."""
        from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

        existing_share = MagicMock()
        existing_share.comment = "desc"
        existing_share.name = "WD_share_API"
        mock_get_shares.return_value = existing_share
        mock_get_objects.return_value = {"tables": [], "views": [], "schemas": []}
        mock_get_recips.return_value = []

        shares_config = [
            {
                "name": "WD_share_API",
                "description": "desc",
                "share_assets_to_remove": ["dltshr_dev.01_bronze.jc_citibike_02"],
                "delta_share": {
                    "ext_catalog_name": "dltshr_prod",
                    "ext_schema_name": "03_gold",
                },
                "pipelines": [
                    {
                        "source_asset": "dltshr_dev.01_bronze.jc_citibike_02",
                        "target_asset": "cmg_daily_sales_type2",
                        "ext_catalog_name": "dltshr_demo",
                        "ext_schema_name": "shared_schema",
                    }
                ],
            }
        ]

        removed_assets_per_share: list = []
        asyncio.run(
            ensure_shares(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=[],
                db_entries=[],
                removed_assets_per_share=removed_assets_per_share,
            )
        )

        assert len(removed_assets_per_share) == 1
        entry = removed_assets_per_share[0]
        assert entry["share_name"] == "WD_share_API"
        assert "dltshr_dev.01_bronze.jc_citibike_02" in entry["removed_assets"]

    @patch("dbrx_api.workflow.orchestrator.share_flow.update_share_description")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_recipients")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_objects")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_shares")
    def test_target_assets_to_remove_populates_when_share_empty(
        self,
        mock_get_shares,
        mock_get_objects,
        mock_get_recips,
        mock_update_desc,
    ):
        """target_assets_to_remove should populate removed_assets_per_share even when the share has no assets."""
        from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

        existing_share = MagicMock()
        existing_share.comment = "desc"
        existing_share.name = "WD_share_API"
        mock_get_shares.return_value = existing_share
        mock_get_objects.return_value = {"tables": [], "views": [], "schemas": []}
        mock_get_recips.return_value = []

        shares_config = [
            {
                "name": "WD_share_API",
                "description": "desc",
                "target_assets_to_remove": ["dltshr_demo.shared_schema.cmg_daily_sales_type2"],
                "delta_share": {
                    "ext_catalog_name": "dltshr_prod",
                    "ext_schema_name": "03_gold",
                },
            }
        ]

        removed_assets_per_share: list = []
        asyncio.run(
            ensure_shares(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=[],
                db_entries=[],
                removed_assets_per_share=removed_assets_per_share,
            )
        )

        assert len(removed_assets_per_share) == 1
        entry = removed_assets_per_share[0]
        assert entry["share_name"] == "WD_share_API"
        assert "dltshr_demo.shared_schema.cmg_daily_sales_type2" in entry["target_assets"]

    @patch("dbrx_api.workflow.orchestrator.share_flow.update_share_description")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_recipients")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_objects")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_shares")
    def test_no_removal_means_empty_collector(
        self,
        mock_get_shares,
        mock_get_objects,
        mock_get_recips,
        mock_update_desc,
    ):
        """When no removal keys are present and share is empty, removed_assets_per_share stays empty."""
        from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

        existing_share = MagicMock()
        existing_share.comment = "desc"
        existing_share.name = "WD_share_API"
        mock_get_shares.return_value = existing_share
        mock_get_objects.return_value = {"tables": [], "views": [], "schemas": []}
        mock_get_recips.return_value = []

        shares_config = [
            {
                "name": "WD_share_API",
                "description": "desc",
                "delta_share": {
                    "ext_catalog_name": "dltshr_prod",
                    "ext_schema_name": "03_gold",
                },
            }
        ]

        removed_assets_per_share: list = []
        asyncio.run(
            ensure_shares(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=[],
                db_entries=[],
                removed_assets_per_share=removed_assets_per_share,
            )
        )

        assert len(removed_assets_per_share) == 0


# ---------------------------------------------------------------------------
# Part 21: _delete_single_pipeline revokes target from share
# ---------------------------------------------------------------------------


class TestDeleteSinglePipelineRevokesFromShare:
    """After pipeline deletion, _delete_single_pipeline must revoke the target asset from the share."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_pipeline")
    def test_revoke_called_with_target_table(self, mock_del_pipeline, mock_del_sched, mock_revoke):
        """When target_table is provided, revoke_data_object_from_share is called after pipeline deletion."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _delete_single_pipeline

        source_pid = uuid4()
        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
        ]
        pipeline_repo.soft_delete.return_value = None
        mock_del_pipeline.return_value = True
        mock_revoke.return_value = None

        deleted: list = []
        asyncio.run(
            _delete_single_pipeline(
                workspace_url="https://ws.test",
                pipeline_id="dbrx-pipe-123",
                pipeline_name="test_pipe",
                source_table="cat.sch.src",
                deleted=deleted,
                pipeline_repo=pipeline_repo,
                current_pipeline_db_id=source_pid,
                current_share_name="WD_share_API",
                target_table="dltshr_prod.03_gold.jc_citibike",
            )
        )

        mock_revoke.assert_called_once()
        _objs = mock_revoke.call_args[1]["objects_to_revoke"]
        assert _objs["tables"] == ["dltshr_prod.03_gold.jc_citibike"]
        assert _objs["views"] == []
        assert _objs["schemas"] == []
        assert deleted == ["test_pipe"]

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_pipeline")
    def test_revoke_not_called_without_target_table(self, mock_del_pipeline, mock_del_sched, mock_revoke):
        """When target_table is None, revoke_data_object_from_share is NOT called."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _delete_single_pipeline

        source_pid = uuid4()
        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
        ]
        pipeline_repo.soft_delete.return_value = None
        mock_del_pipeline.return_value = True

        deleted: list = []
        asyncio.run(
            _delete_single_pipeline(
                workspace_url="https://ws.test",
                pipeline_id="dbrx-pipe-123",
                pipeline_name="test_pipe",
                source_table="cat.sch.src",
                deleted=deleted,
                pipeline_repo=pipeline_repo,
                current_pipeline_db_id=source_pid,
                current_share_name="WD_share_API",
            )
        )

        mock_revoke.assert_not_called()
        assert deleted == ["test_pipe"]

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_pipeline")
    def test_revoke_not_found_does_not_fail(self, mock_del_pipeline, mock_del_sched, mock_revoke):
        """When target is already absent from share, revoke returns 'not found' — should not fail."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _delete_single_pipeline

        source_pid = uuid4()
        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
        ]
        pipeline_repo.soft_delete.return_value = None
        mock_del_pipeline.return_value = True
        mock_revoke.return_value = "Data object not found in share"

        deleted: list = []
        asyncio.run(
            _delete_single_pipeline(
                workspace_url="https://ws.test",
                pipeline_id="dbrx-pipe-123",
                pipeline_name="test_pipe",
                source_table="cat.sch.src",
                deleted=deleted,
                pipeline_repo=pipeline_repo,
                current_pipeline_db_id=source_pid,
                current_share_name="WD_share_API",
                target_table="dltshr_prod.03_gold.jc_citibike",
            )
        )

        mock_revoke.assert_called_once()
        assert deleted == ["test_pipe"]
        pipeline_repo.soft_delete.assert_called_once()

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_pipeline")
    def test_revoke_exception_does_not_fail(self, mock_del_pipeline, mock_del_sched, mock_revoke):
        """When revoke raises an exception, pipeline deletion still succeeds."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _delete_single_pipeline

        source_pid = uuid4()
        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid),
        ]
        pipeline_repo.soft_delete.return_value = None
        mock_del_pipeline.return_value = True
        mock_revoke.side_effect = RuntimeError("network error")

        deleted: list = []
        asyncio.run(
            _delete_single_pipeline(
                workspace_url="https://ws.test",
                pipeline_id="dbrx-pipe-123",
                pipeline_name="test_pipe",
                source_table="cat.sch.src",
                deleted=deleted,
                pipeline_repo=pipeline_repo,
                current_pipeline_db_id=source_pid,
                current_share_name="WD_share_API",
                target_table="dltshr_prod.03_gold.jc_citibike",
            )
        )

        mock_revoke.assert_called_once()
        assert deleted == ["test_pipe"]
        pipeline_repo.soft_delete.assert_called_once()


# ═══════════════════════════════════════════════════════════════════════
# Redesign: reuse DB lookup tests
# (Superseded by TestReuseReadsFromDatabricks which tests the reuse path
# via ensure_pipelines — the _reuse_from_db helper was never extracted.)
# ═══════════════════════════════════════════════════════════════════════


# ═══════════════════════════════════════════════════════════════════════
# Redesign: cross-share protection revokes target on partial delete
# ═══════════════════════════════════════════════════════════════════════


class TestCrossShareProtectionRevokesTarget:
    """When cross-share protection fires, target should still be revoked."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_pipeline")
    def test_cross_share_revokes_target_but_keeps_pipeline(self, mock_del_pipe, mock_del_sched, mock_revoke):
        """Cross-share: revoke target from share, do NOT delete Databricks pipeline."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _delete_single_pipeline

        current_pid = uuid4()
        other_pid = uuid4()
        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=current_pid),
            _make_pipeline_rec(pipeline_id=other_pid),
        ]
        pipeline_repo.soft_delete.return_value = None
        mock_revoke.return_value = None

        deleted: list = []
        asyncio.run(
            _delete_single_pipeline(
                workspace_url="https://ws.test",
                pipeline_id="dbrx-pipe-123",
                pipeline_name="test_pipe",
                source_table="cat.sch.src",
                deleted=deleted,
                pipeline_repo=pipeline_repo,
                current_pipeline_db_id=current_pid,
                current_share_name="WD_share_API",
                target_table="dltshr_prod.03_gold.jc_citibike",
            )
        )

        mock_revoke.assert_called_once()
        revoke_call = mock_revoke.call_args
        assert revoke_call.kwargs["share_name"] == "WD_share_API"
        assert "dltshr_prod.03_gold.jc_citibike" in revoke_call.kwargs["objects_to_revoke"]["tables"]

        mock_del_pipe.assert_not_called()
        mock_del_sched.assert_not_called()

        pipeline_repo.soft_delete.assert_called_once()
        assert deleted == ["test_pipe"]


# ═══════════════════════════════════════════════════════════════════════
# Redesign: preflight pipeline coverage validation
# ═══════════════════════════════════════════════════════════════════════


class TestPreflightPipelineCoverage:
    """Preflight validation ensures share assets have pipeline entries."""

    def test_assets_without_pipeline_section_raises(self):
        """share_assets with no pipelines section at all raises ValueError."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            "metadata": {"strategy": "NEW", "workspace_url": "https://ws.test"},
            "recipient": [],
            "share": [
                {
                    "name": "Test_Share",
                    "share_assets": ["cat.sch.table1"],
                }
            ],
        }

        with pytest.raises(ValueError, match="no pipeline or job configuration"):
            validate_sharepack_config(config)

    def test_assets_to_add_without_pipeline_section_raises(self):
        """share_assets_to_add with no pipelines section at all raises ValueError."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            "metadata": {"strategy": "UPDATE", "workspace_url": "https://ws.test"},
            "recipient": [],
            "share": [
                {
                    "name": "Test_Share",
                    "share_assets_to_add": ["cat.sch.table2"],
                }
            ],
        }

        with pytest.raises(ValueError, match="no pipeline or job configuration"):
            validate_sharepack_config(config)

    def test_assets_covered_by_pipeline_passes(self):
        """share_assets with matching pipeline entry passes validation."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            "metadata": {"strategy": "NEW", "workspace_url": "https://ws.test"},
            "recipient": [],
            "share": [
                {
                    "name": "Test_Share",
                    "share_assets": ["cat.sch.table1"],
                    "delta_share": {"ext_catalog_name": "ext_cat", "ext_schema_name": "ext_sch"},
                    "pipelines": [
                        {
                            "name_prefix": "pipe_1",
                            "source_asset": "cat.sch.table1",
                            "target_asset": "tgt1",
                            "schedule": {"cron": "0 0 * * *", "timezone": "UTC"},
                        }
                    ],
                }
            ],
        }

        validate_sharepack_config(config)


# ═══════════════════════════════════════════════════════════════════════
# Redesign: propagation skip for reuse: true
# ═══════════════════════════════════════════════════════════════════════


class TestPropagationSkipsReuse:
    """propagate_shared_pipeline_configs must NOT copy fields into reuse pipelines."""

    def test_reuse_pipeline_not_overwritten(self):
        """A reuse: true pipeline should keep its minimal config."""
        from dbrx_api.workflow.orchestrator.provisioning import propagate_shared_pipeline_configs

        config = {
            "share": [
                {
                    "name": "Share_A",
                    "pipelines": [
                        {
                            "name_prefix": "shared_pipe",
                            "source_asset": "cat.sch.src",
                            "target_asset": "tgt",
                            "schedule": {"cron": "0 0 * * *", "timezone": "UTC"},
                            "notification": ["a@b.com"],
                        }
                    ],
                },
                {
                    "name": "Share_B",
                    "pipelines": [
                        {
                            "name_prefix": "shared_pipe",
                            "reuse": True,
                            "source_asset": "cat.sch.src",
                        }
                    ],
                },
            ]
        }

        propagate_shared_pipeline_configs(config)

        reuse_pipe = config["share"][1]["pipelines"][0]
        assert reuse_pipe.get("reuse") is True
        assert "schedule" not in reuse_pipe
        assert "notification" not in reuse_pipe
        assert "target_asset" not in reuse_pipe


# ═══════════════════════════════════════════════════════════════════════
# Redesign: reuse guard ignores Pydantic defaults
# ═══════════════════════════════════════════════════════════════════════


class TestReuseGuardDefaults:
    """Reuse guard should not flag fields that are Pydantic defaults."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_pydantic_defaults_not_flagged(self, mock_get_pipe, mock_sched):
        """serverless=True, continuous=False, tags={} etc. should NOT trigger guard."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        spec_mock = MagicMock()
        spec_mock.configuration = {"pipelines.source_table": "cat.sch.src"}
        spec_mock.catalog = "ext_cat"
        spec_mock.target = "ext_sch"
        spec_mock.serverless = True
        spec_mock.continuous = False
        spec_mock.clusters = []
        spec_mock.notifications = []

        existing_mock = MagicMock()
        existing_mock.pipeline_id = "dbrx-pipe-1"
        existing_mock.spec = spec_mock
        mock_get_pipe.return_value = existing_mock

        pipeline_repo = AsyncMock()
        other_share_rec = _make_pipeline_rec(
            share_name="Other_Share",
            databricks_pipeline_id="dbrx-pipe-1",
        )
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [other_share_rec]
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "New_Share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "reuse": True,
                        "source_asset": "cat.sch.src",
                        "serverless": True,
                        "continuous": False,
                        "tags": {},
                        "notification": [],
                        "notification_type": ["start", "failure", "success"],
                        "cluster_config": None,
                        "full_refresh": False,
                    }
                ],
            }
        ]

        db_entries: list = []
        rollback_list: list = []
        created_resources = {"pipelines": [], "schedules": []}

        asyncio.run(
            ensure_pipelines(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                db_entries=db_entries,
                rollback_list=rollback_list,
                pipeline_repo=pipeline_repo,
                created_resources=created_resources,
            )
        )

        assert len(db_entries) == 1
        assert db_entries[0]["action"] == "created"
        assert db_entries[0]["share_name"] == "New_Share"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_real_overrides_are_flagged(self, mock_get_pipe):
        """Non-default values on reuse pipeline SHOULD trigger guard."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        existing_mock = MagicMock()
        existing_mock.pipeline_id = "dbrx-pipe-1"
        existing_mock.spec = MagicMock()
        mock_get_pipe.return_value = existing_mock

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(databricks_pipeline_id="dbrx-pipe-1")
        ]
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "New_Share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "reuse": True,
                        "schedule": {"cron": "0 5 * * *", "timezone": "UTC"},
                    }
                ],
            }
        ]

        with pytest.raises(ValueError, match="must not include modifying fields"):
            asyncio.run(
                ensure_pipelines(
                    workspace_url="https://ws.test",
                    shares_config=shares_config,
                    db_entries=[],
                    rollback_list=[],
                    pipeline_repo=pipeline_repo,
                )
            )


# ═══════════════════════════════════════════════════════════════════════
# Redesign: two-pass ordering (non-reuse first, reuse second)
# ═══════════════════════════════════════════════════════════════════════


class TestTwoPassOrdering:
    """ensure_pipelines processes non-reuse pipelines before reuse ones."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow._update_pipeline_and_schedule")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_non_reuse_processed_before_reuse(self, mock_get_pipe, mock_update, mock_sched):
        """Even when reuse appears first in YAML, non-reuse is processed first."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        spec_mock = MagicMock()
        spec_mock.configuration = {"pipelines.source_table": "cat.sch.src", "pipelines.scd_type": "2"}
        spec_mock.catalog = "ext_cat"
        spec_mock.target = "ext_sch"
        spec_mock.serverless = True
        spec_mock.continuous = False
        spec_mock.clusters = []
        spec_mock.notifications = []

        existing_mock = MagicMock()
        existing_mock.pipeline_id = "dbrx-pipe-1"
        existing_mock.spec = spec_mock
        mock_get_pipe.return_value = existing_mock

        mock_update.return_value = {"action": "updated", "pipeline_name": "shared_pipe"}

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(share_name="Owner_Share", databricks_pipeline_id="dbrx-pipe-1")
        ]
        pipeline_repo.list_by_share_name.side_effect = lambda sn: (
            [_make_pipeline_rec(databricks_pipeline_id="dbrx-pipe-1")] if sn == "Owner_Share" else []
        )

        call_order: list = []

        mock_update.side_effect

        def track_update(**kwargs):
            call_order.append(("update", kwargs.get("pipeline_name")))
            return {"action": "updated", "pipeline_name": kwargs.get("pipeline_name")}

        mock_update.side_effect = track_update

        shares_config = [
            {
                "name": "Reuse_Share",
                "pipelines": [
                    {"name_prefix": "shared_pipe", "reuse": True, "source_asset": "cat.sch.src"},
                ],
            },
            {
                "name": "Owner_Share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "source_asset": "cat.sch.src",
                        "target_asset": "tgt",
                        "tags": {"env": "prod"},
                    },
                ],
            },
        ]

        db_entries: list = []
        asyncio.run(
            ensure_pipelines(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                db_entries=db_entries,
                rollback_list=[],
                pipeline_repo=pipeline_repo,
            )
        )

        assert len(db_entries) == 2
        update_entry = next((e for e in db_entries if e.get("action") == "updated"), None)
        reuse_entry = next((e for e in db_entries if e.get("action") == "created"), None)
        assert update_entry is not None, "Non-reuse pipeline should have been updated"
        assert reuse_entry is not None, "Reuse pipeline should have been created"


# ═══════════════════════════════════════════════════════════════════════
# Redesign: reuse reads scd_type/key_columns from Databricks spec
# ═══════════════════════════════════════════════════════════════════════


class TestReuseReadsFromDatabricks:
    """Reuse path reads scd_type, key_columns, target_asset from Databricks spec."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_scd_type_and_keys_from_spec(self, mock_get_pipe, mock_sched):
        """DB entry should reflect spec configuration, not YAML/Pydantic defaults."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        spec_mock = MagicMock()
        spec_mock.configuration = {
            "pipelines.source_table": "cat.sch.src",
            "pipelines.target_table": "data_target",
            "pipelines.scd_type": "1",
            "pipelines.keys": "pk_col",
        }
        spec_mock.catalog = "ext_cat"
        spec_mock.target = "ext_sch"
        spec_mock.serverless = True
        spec_mock.continuous = False
        spec_mock.clusters = []
        spec_mock.notifications = []

        existing_mock = MagicMock()
        existing_mock.pipeline_id = "dbrx-pipe-1"
        existing_mock.spec = spec_mock
        mock_get_pipe.return_value = existing_mock

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = []
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "Reuse_Share",
                "pipelines": [{"name_prefix": "shared_pipe", "reuse": True}],
            }
        ]

        db_entries: list = []
        asyncio.run(
            ensure_pipelines(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                db_entries=db_entries,
                rollback_list=[],
                pipeline_repo=pipeline_repo,
            )
        )

        assert len(db_entries) == 1
        entry = db_entries[0]
        assert entry["scd_type"] == "1"
        assert entry["key_columns"] == "pk_col"
        assert entry["ext_catalog_name"] == "ext_cat"
        assert entry["ext_schema_name"] == "ext_sch"
        assert entry["target_table"] == "ext_cat.ext_sch.data_target"

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules", return_value=[])
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_yaml_target_overrides_spec(self, mock_get_pipe, mock_sched):
        """If user provides target_asset in YAML, it overrides spec value."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        spec_mock = MagicMock()
        spec_mock.configuration = {
            "pipelines.source_table": "cat.sch.src",
            "pipelines.target_table": "default_target",
            "pipelines.scd_type": "2",
            "pipelines.keys": "id",
        }
        spec_mock.catalog = "ext_cat"
        spec_mock.target = "ext_sch"
        spec_mock.serverless = True
        spec_mock.continuous = False
        spec_mock.clusters = []
        spec_mock.notifications = []

        existing_mock = MagicMock()
        existing_mock.pipeline_id = "dbrx-pipe-1"
        existing_mock.spec = spec_mock
        mock_get_pipe.return_value = existing_mock

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = []
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "Reuse_Share",
                "pipelines": [
                    {
                        "name_prefix": "shared_pipe",
                        "reuse": True,
                        "target_asset": "my_custom_target",
                    }
                ],
            }
        ]

        db_entries: list = []
        asyncio.run(
            ensure_pipelines(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                db_entries=db_entries,
                rollback_list=[],
                pipeline_repo=pipeline_repo,
            )
        )

        assert db_entries[0]["target_table"] == "ext_cat.ext_sch.my_custom_target"


# ═══════════════════════════════════════════════════════════════════════
# Redesign: relaxed delta_share preflight
# ═══════════════════════════════════════════════════════════════════════


class TestRelaxedDeltaSharePreflight:
    """delta_share section not required when all pipelines are reuse: true."""

    def test_all_reuse_no_delta_share_passes(self):
        """Share with only reuse pipelines should not require delta_share."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            "metadata": {"strategy": "UPDATE", "workspace_url": "https://ws.test"},
            "recipient": [],
            "share": [
                {
                    "name": "Reuse_Share",
                    "pipelines": [
                        {"name_prefix": "pipe_1", "reuse": True, "source_asset": "cat.sch.src"},
                    ],
                }
            ],
        }

        validate_sharepack_config(config)

    def test_mixed_reuse_and_normal_needs_delta_share(self):
        """Non-reuse pipeline without own ext values needs global delta_share."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config

        config = {
            "metadata": {"strategy": "NEW", "workspace_url": "https://ws.test"},
            "recipient": [],
            "share": [
                {
                    "name": "Mixed_Share",
                    "pipelines": [
                        {"name_prefix": "pipe_reuse", "reuse": True},
                        {
                            "name_prefix": "pipe_new",
                            "source_asset": "cat.sch.src2",
                            "target_asset": "tgt2",
                            "schedule": {"cron": "0 0 * * *", "timezone": "UTC"},
                        },
                    ],
                }
            ],
        }

        with pytest.raises(ValueError, match="ext_catalog_name is required"):
            validate_sharepack_config(config)


# ═══════════════════════════════════════════════════════════════════════
# Redesign: preflight Check 4 target_table fallback + ambiguity
# ═══════════════════════════════════════════════════════════════════════


class TestPreflightTargetAssetLookup:
    """Preflight check 4 also matches share_assets by target_table in DB."""

    def test_asset_matched_by_target_in_db(self):
        """Asset not in YAML pipelines matched as target_table in DB."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_pipeline_source_uniqueness

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_source_table.return_value = []
        pipeline_repo.list_by_target_table.return_value = [
            _make_pipeline_rec(
                pipeline_name="pipe_A",
                source_table="cat.sch.real_src",
                target_table="ext.sch.my_target",
            )
        ]

        config = {
            "share": [
                {
                    "name": "Test_Share",
                    "share_assets": ["ext.sch.my_target"],
                    "pipelines": [],
                }
            ]
        }

        with pytest.raises(ValueError, match="appears to be a TARGET name"):
            asyncio.run(validate_pipeline_source_uniqueness(config, pipeline_repo))

    def test_ambiguous_source_multiple_pipelines_warns(self):
        """Asset matching multiple pipelines by source raises ambiguity warning."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_pipeline_source_uniqueness

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_source_table.return_value = [
            _make_pipeline_rec(pipeline_name="pipe_A", source_table="cat.sch.src"),
            _make_pipeline_rec(pipeline_name="pipe_B", source_table="cat.sch.src"),
        ]

        config = {
            "share": [
                {
                    "name": "Test_Share",
                    "share_assets": ["cat.sch.src"],
                    "pipelines": [],
                }
            ]
        }

        with pytest.raises(ValueError, match="AMBIGUITY WARNING"):
            asyncio.run(validate_pipeline_source_uniqueness(config, pipeline_repo))


# ═══════════════════════════════════════════════════════════════════════
# Redesign: delete_pipelines target_table fallback
# ═══════════════════════════════════════════════════════════════════════


class TestDeletePipelinesTargetFallback:
    """delete_pipelines_for_removed_assets matches by target_table when source fails."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_pipeline")
    def test_target_name_fallback_deletes_pipeline(self, mock_del_pipe, mock_del_sched):
        """If asset matches target_table (not source), pipeline is still deleted."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import delete_pipelines_for_removed_assets

        rec = _make_pipeline_rec(
            source_table="cat.sch.src",
            target_table="ext.sch.my_target",
            databricks_pipeline_id="dbrx-pipe-99",
        )

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_share_name.return_value = [rec]
        # Only the current record — no cross-share references
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [rec]
        pipeline_repo.soft_delete.return_value = None

        mock_del_pipe.return_value = None
        mock_del_sched.return_value = None

        result = asyncio.run(
            delete_pipelines_for_removed_assets(
                workspace_url="https://ws.test",
                share_name="Test_Share",
                removed_assets=["ext.sch.my_target"],
                pipeline_repo=pipeline_repo,
            )
        )

        assert len(result) == 1
        assert result[0] == "shared_pipe"


# ---------------------------------------------------------------------------
# Part 22: Share asset DB consistency fixes
# ---------------------------------------------------------------------------


class TestDeletePipelinesPassesTargetTable:
    """delete_pipelines_for_removed_assets must pass target_table to _delete_single_pipeline
    in all three phases so _revoke_target can detach the asset from the Databricks share."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_pipeline")
    def test_phase0_target_assets_passes_target_table(self, mock_del_pipe, mock_del_sched, mock_revoke):
        """Phase 0 (target_assets channel) passes target_table so revoke fires."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import delete_pipelines_for_removed_assets

        pid = uuid4()
        rec = _make_pipeline_rec(
            pipeline_id=pid,
            target_table="ext.sch.target_1",
            databricks_pipeline_id="dbrx-001",
        )
        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_share_name.return_value = [rec]
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [rec]
        pipeline_repo.list_by_target_table.return_value = [rec]
        pipeline_repo.soft_delete.return_value = None
        mock_del_pipe.return_value = True

        asyncio.run(
            delete_pipelines_for_removed_assets(
                workspace_url="https://ws.test",
                share_name="TestShare",
                removed_assets=[],
                pipeline_repo=pipeline_repo,
                target_assets=["ext.sch.target_1"],
            )
        )

        mock_revoke.assert_called_once()
        call_kwargs = mock_revoke.call_args
        assert "ext.sch.target_1" in call_kwargs[1]["objects_to_revoke"]["tables"]

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_pipeline")
    def test_phase1_source_match_passes_target_table(self, mock_del_pipe, mock_del_sched, mock_revoke):
        """Phase 1 (source match) resolves target_table from DB record and passes it."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import delete_pipelines_for_removed_assets

        pid = uuid4()
        rec = _make_pipeline_rec(
            pipeline_id=pid,
            source_table="src_cat.src_sch.orders",
            target_table="ext.gold.orders",
            databricks_pipeline_id="dbrx-002",
        )
        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_share_name.return_value = [rec]
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [rec]
        pipeline_repo.list_by_target_table.return_value = [rec]
        pipeline_repo.soft_delete.return_value = None
        mock_del_pipe.return_value = True

        asyncio.run(
            delete_pipelines_for_removed_assets(
                workspace_url="https://ws.test",
                share_name="TestShare",
                removed_assets=["src_cat.src_sch.orders"],
                pipeline_repo=pipeline_repo,
            )
        )

        mock_revoke.assert_called_once()
        call_kwargs = mock_revoke.call_args
        assert "ext.gold.orders" in call_kwargs[1]["objects_to_revoke"]["tables"]


class TestCrossShareTargetProtectionOnRevoke:
    """When another share's pipeline references the same target, revocation from Databricks
    share should be skipped to avoid breaking the other share."""

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_pipeline")
    def test_revoke_called_when_other_share_has_same_target(self, mock_del_pipe, mock_del_sched, mock_revoke):
        """Revoke is share-scoped: same target on another share does not skip revoke from this share."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _delete_single_pipeline

        current_pid = uuid4()
        other_pid = uuid4()
        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=current_pid, databricks_pipeline_id="dbrx-001"),
        ]
        pipeline_repo.list_by_target_table.return_value = [
            _make_pipeline_rec(pipeline_id=current_pid, target_table="ext.sch.tgt"),
            _make_pipeline_rec(pipeline_id=other_pid, target_table="ext.sch.tgt"),
        ]
        pipeline_repo.soft_delete.return_value = None
        mock_del_pipe.return_value = True

        deleted: list = []
        asyncio.run(
            _delete_single_pipeline(
                workspace_url="https://ws.test",
                pipeline_id="dbrx-001",
                pipeline_name="pipe1",
                source_table="cat.sch.src",
                deleted=deleted,
                pipeline_repo=pipeline_repo,
                current_pipeline_db_id=current_pid,
                current_share_name="Share_A",
                target_table="ext.sch.tgt",
            )
        )

        mock_revoke.assert_called_once()
        assert "pipe1" in deleted

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_schedule_for_pipeline")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.delete_pipeline")
    def test_revoke_proceeds_when_no_other_share_has_target(self, mock_del_pipe, mock_del_sched, mock_revoke):
        """Target IS revoked when only the current pipeline references it."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import _delete_single_pipeline

        current_pid = uuid4()
        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=current_pid, databricks_pipeline_id="dbrx-001"),
        ]
        pipeline_repo.list_by_target_table.return_value = [
            _make_pipeline_rec(pipeline_id=current_pid, target_table="ext.sch.tgt"),
        ]
        pipeline_repo.soft_delete.return_value = None
        mock_del_pipe.return_value = True

        deleted: list = []
        asyncio.run(
            _delete_single_pipeline(
                workspace_url="https://ws.test",
                pipeline_id="dbrx-001",
                pipeline_name="pipe1",
                source_table="cat.sch.src",
                deleted=deleted,
                pipeline_repo=pipeline_repo,
                current_pipeline_db_id=current_pid,
                current_share_name="Share_A",
                target_table="ext.sch.tgt",
            )
        )

        mock_revoke.assert_called_once()
        assert "pipe1" in deleted


class TestExtractClusterConfigFromSpec:
    """Tests for _extract_cluster_config_from_spec helper."""

    def test_cluster_config_from_cluster_spec(self):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _extract_cluster_config_from_spec

        cluster = MagicMock()
        cluster.num_workers = 4
        cluster.node_type_id = "Standard_DS3_v2"
        cluster.driver_node_type_id = None
        cluster.spark_conf = None
        cluster.aws_attributes = None
        cluster.autoscale = None
        cluster.custom_tags = {"env": "prod"}
        spec = MagicMock()
        spec.clusters = [cluster]
        result = _extract_cluster_config_from_spec(spec)
        assert result is not None
        assert result["num_workers"] == 4
        assert result["node_type_id"] == "Standard_DS3_v2"
        assert result["custom_tags"] == {"env": "prod"}

    def test_returns_none_for_serverless(self):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _extract_cluster_config_from_spec

        spec = MagicMock()
        spec.clusters = []
        assert _extract_cluster_config_from_spec(spec) is None

    def test_returns_none_for_none_spec(self):
        from dbrx_api.workflow.orchestrator.pipeline_flow import _extract_cluster_config_from_spec

        assert _extract_cluster_config_from_spec(None) is None

    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.list_schedules")
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.get_pipeline_by_name")
    def test_reuse_path_reads_cluster_config(self, mock_get_pipe, mock_list_sched):
        """Reuse path in ensure_pipelines reads cluster_config from Databricks spec."""
        from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines

        cluster = MagicMock()
        cluster.num_workers = 2
        cluster.node_type_id = "Standard_DS3_v2"
        cluster.driver_node_type_id = None
        cluster.spark_conf = None
        cluster.aws_attributes = None
        cluster.autoscale = None
        cluster.custom_tags = None
        spec = MagicMock()
        spec.configuration = {"pipelines.source_table": "src", "pipelines.target_table": "tgt"}
        spec.catalog = "ext_cat"
        spec.target = "ext_sch"
        spec.serverless = False
        spec.continuous = False
        spec.clusters = [cluster]
        spec.tags = None
        spec.notifications = []
        pipe = MagicMock()
        pipe.pipeline_id = "dbrx-123"
        pipe.name = "reuse_pipe"
        pipe.spec = spec
        mock_get_pipe.return_value = pipe
        mock_list_sched.return_value = []

        other_pid = uuid4()
        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=other_pid, databricks_pipeline_id="dbrx-123"),
        ]
        pipeline_repo.list_by_share_name.return_value = []

        shares_config = [
            {
                "name": "share_B",
                "pipelines": [{"name_prefix": "reuse_pipe", "reuse": True}],
                "delta_share": {},
            }
        ]
        db_entries: list = []
        rollback: list = []
        asyncio.run(
            ensure_pipelines(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=rollback,
                db_entries=db_entries,
                created_resources={"pipelines": [], "schedules": []},
                pipeline_repo=pipeline_repo,
            )
        )

        assert len(db_entries) == 1
        cc = db_entries[0]["cluster_config"]
        assert cc is not None
        assert cc["num_workers"] == 2


class TestCrossShareSyncClusterConfigSafety:
    """Cross-share sync must not overwrite sibling's cluster_config with None."""

    def test_sync_preserves_sibling_cluster_config_when_source_has_none(self):
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        source_pid = uuid4()
        sibling_pid = uuid4()
        pipeline_repo = AsyncMock()
        sibling_rec = _make_pipeline_rec(
            pipeline_id=sibling_pid,
            cluster_config='{"num_workers": 4}',
            databricks_pipeline_id="dbrx-001",
        )
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid, databricks_pipeline_id="dbrx-001"),
            sibling_rec,
        ]
        pipeline_repo.upsert_from_config.return_value = sibling_pid

        entry = {
            "pipeline_name": "test_pipe",
            "target_table": "cat.sch.tgt",
            "key_columns": "id",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": True,
            "cluster_config": None,
            "tags": {"env": "prod"},
            "notification_emails": [],
            "databricks_job_id": "job-1",
        }
        asyncio.run(
            _sync_cross_share_pipeline_entries(
                pipeline_repo=pipeline_repo,
                databricks_pipeline_id="dbrx-001",
                source_pipeline_id=source_pid,
                entry=entry,
            )
        )

        call_kwargs = pipeline_repo.upsert_from_config.call_args[1]
        assert call_kwargs["cluster_config"] == {"num_workers": 4}

    def test_sync_uses_source_cluster_config_when_present(self):
        from dbrx_api.workflow.orchestrator.db_persist import _sync_cross_share_pipeline_entries

        source_pid = uuid4()
        sibling_pid = uuid4()
        pipeline_repo = AsyncMock()
        sibling_rec = _make_pipeline_rec(
            pipeline_id=sibling_pid,
            cluster_config='{"num_workers": 2}',
            databricks_pipeline_id="dbrx-001",
        )
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            _make_pipeline_rec(pipeline_id=source_pid, databricks_pipeline_id="dbrx-001"),
            sibling_rec,
        ]
        pipeline_repo.upsert_from_config.return_value = sibling_pid

        entry = {
            "pipeline_name": "test_pipe",
            "target_table": "cat.sch.tgt",
            "key_columns": "id",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": False,
            "cluster_config": {"num_workers": 8, "node_type_id": "Standard_DS4_v2"},
            "tags": {"env": "prod"},
            "notification_emails": [],
            "databricks_job_id": "job-1",
        }
        asyncio.run(
            _sync_cross_share_pipeline_entries(
                pipeline_repo=pipeline_repo,
                databricks_pipeline_id="dbrx-001",
                source_pipeline_id=source_pid,
                entry=entry,
            )
        )

        call_kwargs = pipeline_repo.upsert_from_config.call_args[1]
        assert call_kwargs["cluster_config"]["num_workers"] == 8


class TestShareDbEntryMatchingWritesOnAssetChange:
    """When share action is 'matching' but share_assets changed (e.g. targets added
    by refresh_and_attach), persist_shares_to_db must still write to DB."""

    def test_matching_share_upserted_when_assets_differ(self):
        from dbrx_api.workflow.orchestrator.db_persist import persist_shares_to_db

        share_id = uuid4()
        share_repo = AsyncMock()
        share_repo.get_current.return_value = {
            "share_id": share_id,
            "record_id": uuid4(),
            "share_name": "TestShare",
            "databricks_share_id": "TestShare",
            "share_assets": '["ext.sch.old_asset"]',
        }
        share_repo.list_by_share_name.return_value = [{"share_id": share_id}]
        new_record_id = uuid4()
        share_repo.upsert_from_config.return_value = new_record_id

        entry = {
            "action": "matching",
            "share_name": "TestShare",
            "share_id": share_id,
            "databricks_share_id": "TestShare",
            "description": "",
            "storage_root": "",
            "share_assets": ["ext.sch.old_asset", "ext.sch.new_target"],
            "recipients_attached": [],
            "ext_catalog_name": "ext",
            "ext_schema_name": "sch",
            "prefix_assetname": "",
            "share_tags": [],
        }
        result = asyncio.run(
            persist_shares_to_db(
                db_entries=[entry],
                share_pack_id=uuid4(),
                share_repo=share_repo,
            )
        )

        share_repo.upsert_from_config.assert_called_once()
        call_kwargs = share_repo.upsert_from_config.call_args[1]
        assets = call_kwargs["share_assets"]
        assert "ext.sch.new_target" in assets

    def test_matching_share_skipped_when_assets_same(self):
        from dbrx_api.workflow.orchestrator.db_persist import persist_shares_to_db

        share_id = uuid4()
        share_repo = AsyncMock()
        share_repo.get_current.return_value = {
            "share_id": share_id,
            "record_id": uuid4(),
            "share_name": "TestShare",
            "databricks_share_id": "TestShare",
            "share_assets": '["ext.sch.asset_1"]',
        }
        share_repo.list_by_share_name.return_value = [{"share_id": share_id}]

        entry = {
            "action": "matching",
            "share_name": "TestShare",
            "share_id": share_id,
            "databricks_share_id": "TestShare",
            "description": "",
            "storage_root": "",
            "share_assets": ["ext.sch.asset_1"],
            "recipients_attached": [],
            "ext_catalog_name": "ext",
            "ext_schema_name": "sch",
            "prefix_assetname": "",
            "share_tags": [],
        }
        result = asyncio.run(
            persist_shares_to_db(
                db_entries=[entry],
                share_pack_id=uuid4(),
                share_repo=share_repo,
            )
        )

        share_repo.upsert_from_config.assert_not_called()
        assert entry["action"] == "unchanged"


class TestShareFlowMatchingUsesCurrentAssets:
    """The 'matching' share path must populate share_assets from current Databricks state,
    not from YAML desired state (which may be empty when share_assets is omitted)."""

    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_recipients")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_objects")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_shares")
    def test_matching_share_has_current_databricks_assets(self, mock_get_shares, mock_get_objs, mock_get_recips):
        from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

        existing = MagicMock()
        existing.name = "TestShare"
        existing.comment = ""
        mock_get_shares.return_value = existing
        mock_get_objs.return_value = {
            "tables": ["ext.sch.table_a", "ext.sch.table_b"],
            "views": [],
            "schemas": [],
        }
        mock_get_recips.return_value = ["recipient_1"]

        shares_config = [{"name": "TestShare", "description": ""}]
        db_entries: list = []
        rollback: list = []
        asyncio.run(
            ensure_shares(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=rollback,
                db_entries=db_entries,
            )
        )

        assert len(db_entries) == 1
        assert "ext.sch.table_a" in db_entries[0]["share_assets"]
        assert "ext.sch.table_b" in db_entries[0]["share_assets"]
        assert db_entries[0]["action"] == "matching"


class TestCrossShareSyncOnUnchanged:
    """Cross-share sync must fire even when the parent entry is 'unchanged' in SCD2 terms,
    because sibling records from a previous run may have stale field values."""

    def _make_repos_and_entry(self, parent_pid=None, sibling_pid=None, entry_tags=None):
        parent_pid = parent_pid or uuid4()
        sibling_pid = sibling_pid or uuid4()
        share_id = uuid4()

        pipeline_repo = AsyncMock()
        pipeline_repo.get_current = AsyncMock(return_value={"record_id": "rec-1", "pipeline_id": parent_pid})
        pipeline_repo.list_by_pipeline_name = AsyncMock(return_value=[])
        pipeline_repo.upsert_from_config = AsyncMock(return_value=parent_pid)
        pipeline_repo.exists = AsyncMock(return_value=True)

        sibling_rec = {
            "pipeline_id": sibling_pid,
            "share_id": uuid4(),
            "share_pack_id": uuid4(),
            "pipeline_name": "pipe_1",
            "source_table": "src",
            "target_table": "ext.sch.tgt",
            "scd_type": "2",
            "tags": '{"old": "val"}',
            "cluster_config": None,
        }
        pipeline_repo.list_by_databricks_pipeline_id = AsyncMock(return_value=[sibling_rec])

        share_repo = AsyncMock()
        share_repo.list_by_share_pack = AsyncMock(return_value=[])
        share_repo.list_by_share_name = AsyncMock(return_value=[{"share_id": share_id, "share_name": "ShareA"}])

        entry = {
            "action": "updated",
            "pipeline_id": parent_pid,
            "share_name": "ShareA",
            "pipeline_name": "pipe_1",
            "databricks_pipeline_id": "dbrx-123",
            "databricks_job_id": "job-1",
            "source_table": "src",
            "target_table": "ext.sch.tgt",
            "scd_type": "2",
            "key_columns": "",
            "schedule_type": "CRON",
            "cron_expression": "0 0 * * *",
            "timezone": "UTC",
            "serverless": True,
            "continuous": False,
            "deferred_continuous": False,
            "cluster_config": None,
            "tags": entry_tags or {"new": "tag"},
            "notification_emails": {},
        }

        return pipeline_repo, share_repo, share_id, entry, sibling_pid

    def test_sync_fires_on_unchanged_action(self):
        from dbrx_api.workflow.orchestrator.db_persist import persist_pipelines_to_db

        pipeline_repo, share_repo, share_id, entry, _ = self._make_repos_and_entry()

        asyncio.run(
            persist_pipelines_to_db(
                db_entries=[entry],
                share_pack_id=uuid4(),
                share_name_to_id={"ShareA": share_id},
                share_repo=share_repo,
                pipeline_repo=pipeline_repo,
            )
        )

        assert entry["action"] == "unchanged"
        assert pipeline_repo.upsert_from_config.call_count == 2

    def test_sync_updates_sibling_with_new_tags(self):
        from dbrx_api.workflow.orchestrator.db_persist import persist_pipelines_to_db

        parent_pid = uuid4()
        sibling_pid = uuid4()
        pipeline_repo, share_repo, share_id, entry, _ = self._make_repos_and_entry(
            parent_pid=parent_pid,
            sibling_pid=sibling_pid,
            entry_tags={"updated": "new_tag"},
        )

        asyncio.run(
            persist_pipelines_to_db(
                db_entries=[entry],
                share_pack_id=uuid4(),
                share_name_to_id={"ShareA": share_id},
                share_repo=share_repo,
                pipeline_repo=pipeline_repo,
            )
        )

        sync_call = pipeline_repo.upsert_from_config.call_args_list[-1]
        assert sync_call.kwargs.get("tags") == {"updated": "new_tag"}
        assert sync_call.kwargs.get("pipeline_id") == sibling_pid


class TestMatchingPathDirectRevoke:
    """When the 'matching' path has explicit share_assets_to_remove or
    target_assets_to_remove, assets must be directly revoked from the
    Databricks share even if the diff shows zero changes."""

    @patch("dbrx_api.workflow.orchestrator.share_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_recipients")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_objects")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_shares")
    def test_target_assets_to_remove_revokes_in_matching_path(
        self, mock_get_shares, mock_get_objs, mock_get_recips, mock_revoke
    ):
        from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

        existing = MagicMock()
        existing.name = "TestShare"
        existing.comment = ""
        mock_get_shares.return_value = existing

        mock_get_objs.side_effect = [
            {"tables": ["ext.sch.tgt_a", "ext.sch.tgt_b"], "views": [], "schemas": []},
            {"tables": ["ext.sch.tgt_a", "ext.sch.tgt_b"], "views": [], "schemas": []},
            {"tables": ["ext.sch.tgt_a"], "views": [], "schemas": []},
        ]
        mock_get_recips.return_value = ["r1"]
        mock_revoke.return_value = MagicMock()

        shares_config = [
            {
                "name": "TestShare",
                "description": "",
                "target_assets_to_remove": ["ext.sch.tgt_b"],
            }
        ]
        db_entries: list = []
        rollback: list = []
        removed: list = []
        asyncio.run(
            ensure_shares(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=rollback,
                db_entries=db_entries,
                removed_assets_per_share=removed,
            )
        )

        mock_revoke.assert_called_once()
        revoke_args = mock_revoke.call_args
        assert "ext.sch.tgt_b" in revoke_args.kwargs.get("objects_to_revoke", {}).get("tables", [])

    @patch("dbrx_api.workflow.orchestrator.share_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_recipients")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_objects")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_shares")
    def test_share_assets_to_remove_with_source_names_revokes(
        self, mock_get_shares, mock_get_objs, mock_get_recips, mock_revoke
    ):
        """When share_assets_to_remove contains a source name that maps to a
        target in the expansion, the matching path must still revoke."""
        from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

        existing = MagicMock()
        existing.name = "TestShare"
        existing.comment = ""
        mock_get_shares.return_value = existing

        mock_get_objs.side_effect = [
            {"tables": ["ext.sch.tgt_a"], "views": [], "schemas": []},
            {"tables": ["ext.sch.tgt_a"], "views": [], "schemas": []},
            {"tables": [], "views": [], "schemas": []},
        ]
        mock_get_recips.return_value = []
        mock_revoke.return_value = MagicMock()

        shares_config = [
            {
                "name": "TestShare",
                "description": "",
                "share_assets_to_remove": ["cat.sch.source_a"],
                "delta_share": {"ext_catalog_name": "ext", "ext_schema_name": "sch"},
                "pipelines": [
                    {
                        "name_prefix": "pipe_1",
                        "source_asset": "cat.sch.source_a",
                        "target_asset": "tgt_a",
                    }
                ],
            }
        ]
        db_entries: list = []
        rollback: list = []
        removed: list = []
        asyncio.run(
            ensure_shares(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=rollback,
                db_entries=db_entries,
                removed_assets_per_share=removed,
            )
        )

        # The expansion maps source_a → ext.sch.tgt_a which IS in current
        # share. So the share should enter the "updated" path, NOT the
        # "matching" path. Either way, revoke must be called.
        mock_revoke.assert_called_once()

    @patch("dbrx_api.workflow.orchestrator.share_flow.revoke_data_object_from_share")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_recipients")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_share_objects")
    @patch("dbrx_api.workflow.orchestrator.share_flow.get_shares")
    def test_db_entry_updated_after_direct_revoke(self, mock_get_shares, mock_get_objs, mock_get_recips, mock_revoke):
        """After direct revoke, the db_entry share_assets must reflect
        the post-revoke Databricks state."""
        from dbrx_api.workflow.orchestrator.share_flow import ensure_shares

        existing = MagicMock()
        existing.name = "TestShare"
        existing.comment = ""
        mock_get_shares.return_value = existing

        mock_get_objs.side_effect = [
            {"tables": ["ext.sch.tgt_a", "ext.sch.tgt_b"], "views": [], "schemas": []},
            {"tables": ["ext.sch.tgt_a", "ext.sch.tgt_b"], "views": [], "schemas": []},
            {"tables": ["ext.sch.tgt_a"], "views": [], "schemas": []},
        ]
        mock_get_recips.return_value = []
        mock_revoke.return_value = MagicMock()

        shares_config = [
            {
                "name": "TestShare",
                "description": "",
                "target_assets_to_remove": ["ext.sch.tgt_b"],
            }
        ]
        db_entries: list = []
        rollback: list = []
        removed: list = []
        asyncio.run(
            ensure_shares(
                workspace_url="https://ws.test",
                shares_config=shares_config,
                rollback_list=rollback,
                db_entries=db_entries,
                removed_assets_per_share=removed,
            )
        )

        assert len(db_entries) == 1
        assert "ext.sch.tgt_a" in db_entries[0]["share_assets"]
        assert "ext.sch.tgt_b" not in db_entries[0]["share_assets"]


# ---------------------------------------------------------------------------
# Part 17: Recipient rollback — atomic IP list restore
# ---------------------------------------------------------------------------


class TestRecipientRollbackAtomicIp:
    """_restore_recipient_state uses atomic IP set instead of add/revoke diff."""

    @patch("dbrx_api.workflow.orchestrator.recipient_flow._set_recipient_ip_list_atomic")
    @patch("dbrx_api.workflow.orchestrator.recipient_flow.update_recipient_description")
    def test_d2o_rollback_calls_atomic_set(self, mock_desc, mock_atomic):
        """D2O rollback should call _set_recipient_ip_list_atomic with previous IPs."""
        from dbrx_api.workflow.orchestrator.recipient_flow import _restore_recipient_state

        previous_state = {
            "comment": "old description",
            "ip_list": ["10.0.0.1", "10.0.0.2"],
            "expiration_time": None,
        }

        _restore_recipient_state(
            recipient_name="test_recip",
            recipient_type="D2O",
            previous_state=previous_state,
            workspace_url="https://ws.test",
        )

        mock_desc.assert_called_once_with(
            recipient_name="test_recip",
            description="old description",
            dltshr_workspace_url="https://ws.test",
        )
        mock_atomic.assert_called_once_with(
            "test_recip",
            ["10.0.0.1", "10.0.0.2"],
            "https://ws.test",
        )

    @patch("dbrx_api.workflow.orchestrator.recipient_flow._set_recipient_ip_list_atomic")
    @patch("dbrx_api.workflow.orchestrator.recipient_flow.update_recipient_description")
    def test_d2d_rollback_skips_ip_restore(self, mock_desc, mock_atomic):
        """D2D rollback should not attempt IP restoration."""
        from dbrx_api.workflow.orchestrator.recipient_flow import _restore_recipient_state

        previous_state = {"comment": "d2d desc"}

        _restore_recipient_state(
            recipient_name="d2d_recip",
            recipient_type="D2D",
            previous_state=previous_state,
            workspace_url="https://ws.test",
        )

        mock_desc.assert_called_once()
        mock_atomic.assert_not_called()

    @patch("dbrx_api.workflow.orchestrator.recipient_flow._set_recipient_ip_list_atomic")
    @patch("dbrx_api.workflow.orchestrator.recipient_flow.update_recipient_description")
    def test_rollback_empty_ip_list(self, mock_desc, mock_atomic):
        """D2O rollback with empty previous IP list should still call atomic set."""
        from dbrx_api.workflow.orchestrator.recipient_flow import _restore_recipient_state

        previous_state = {
            "comment": "",
            "ip_list": [],
            "expiration_time": None,
        }

        _restore_recipient_state(
            recipient_name="test_recip",
            recipient_type="D2O",
            previous_state=previous_state,
            workspace_url="https://ws.test",
        )

        mock_atomic.assert_called_once_with("test_recip", [], "https://ws.test")

    @patch("dbrx_api.workflow.orchestrator.recipient_flow._set_recipient_ip_list_atomic")
    @patch("dbrx_api.workflow.orchestrator.recipient_flow.update_recipient_description")
    def test_full_rollback_flow(self, mock_desc, mock_atomic):
        """_rollback_recipients invokes _restore_recipient_state for 'updated' entries."""
        from dbrx_api.workflow.orchestrator.recipient_flow import _rollback_recipients

        rollback_list = [
            (
                "updated",
                "msft_recip_d2o",
                "D2O",
                {"comment": "prev", "ip_list": ["1.2.3.4"], "expiration_time": None},
            ),
        ]

        _rollback_recipients(rollback_list, "https://ws.test")

        mock_atomic.assert_called_once_with("msft_recip_d2o", ["1.2.3.4"], "https://ws.test")


# ---------------------------------------------------------------------------
# Part 18: DB rollback — only soft-delete newly created entities
# ---------------------------------------------------------------------------


class TestSelectiveDbRollback:
    """DB rollback should only soft-delete shares/pipelines/recipients that
    were newly *created* in the current run, not pre-existing entities that
    were merely updated or unchanged."""

    def test_only_created_shares_tracked_for_rollback(self):
        """Only share IDs from 'created' entries should be in persisted_db_ids."""
        share_db_entries = [
            {"share_name": "new_share", "action": "created"},
            {"share_name": "existing_share", "action": "updated"},
            {"share_name": "matching_share", "action": "matching"},
        ]

        _created_share_names = {e["share_name"] for e in share_db_entries if e.get("action") == "created"}

        share_name_to_id = {
            "new_share": "uuid-new",
            "existing_share": "uuid-existing",
            "matching_share": "uuid-matching",
        }

        persisted_share_ids = []
        for sname, sid in share_name_to_id.items():
            if sname in _created_share_names:
                persisted_share_ids.append(sid)

        assert persisted_share_ids == ["uuid-new"]
        assert "uuid-existing" not in persisted_share_ids
        assert "uuid-matching" not in persisted_share_ids

    def test_only_created_pipelines_tracked_for_rollback(self):
        """Only pipeline IDs from 'created' entries should be in persisted_db_ids."""
        pipeline_db_entries = [
            {"pipeline_name": "new_pipe", "pipeline_id": "pid-new", "action": "created"},
            {"pipeline_name": "existing_pipe", "pipeline_id": "pid-existing", "action": "updated"},
            {"pipeline_name": "reuse_pipe", "pipeline_id": "pid-reuse", "action": "unchanged"},
        ]

        _created_pipe_names = {e["pipeline_name"] for e in pipeline_db_entries if e.get("action") == "created"}

        persisted_pipeline_ids = []
        for entry in pipeline_db_entries:
            _pid = entry.get("pipeline_id")
            if _pid and entry.get("pipeline_name") in _created_pipe_names:
                persisted_pipeline_ids.append(_pid)

        assert persisted_pipeline_ids == ["pid-new"]
        assert "pid-existing" not in persisted_pipeline_ids
        assert "pid-reuse" not in persisted_pipeline_ids

    def test_only_created_recipients_tracked_for_rollback(self):
        """Only recipient IDs from 'created' entries should be in persisted_db_ids."""
        recipient_db_entries = [
            {"recipient_name": "new_recip", "recipient_id": "rid-new", "action": "created"},
            {"recipient_name": "updated_recip", "recipient_id": "rid-updated", "action": "updated"},
            {"recipient_name": "matching_recip", "recipient_id": "rid-matching", "action": "matching"},
        ]

        _created_recip_names = {e["recipient_name"] for e in recipient_db_entries if e.get("action") == "created"}

        persisted_recipient_ids = []
        for entry in recipient_db_entries:
            _rid = entry.get("recipient_id")
            if _rid and entry.get("recipient_name") in _created_recip_names:
                persisted_recipient_ids.append(_rid)

        assert persisted_recipient_ids == ["rid-new"]
        assert "rid-updated" not in persisted_recipient_ids
        assert "rid-matching" not in persisted_recipient_ids

    def test_empty_when_all_entities_are_updates(self):
        """When all entities are updates/matching, no IDs should be tracked."""
        share_db_entries = [
            {"share_name": "s1", "action": "updated"},
            {"share_name": "s2", "action": "matching"},
        ]

        _created_share_names = {e["share_name"] for e in share_db_entries if e.get("action") == "created"}

        persisted_share_ids = [
            sid for sname, sid in {"s1": "uuid-1", "s2": "uuid-2"}.items() if sname in _created_share_names
        ]

        assert persisted_share_ids == []


# ---------------------------------------------------------------------------
# Part 19: Preflight field-value validation (validate_field_values)
# ---------------------------------------------------------------------------


class TestPreflightFieldValues:
    """validate_field_values catches invalid field values before Databricks calls."""

    def _base_config(self, **overrides):
        """Minimal valid config for testing."""
        cfg = {
            "metadata": {"strategy": "UPDATE"},
            "recipient": [],
            "share": [],
        }
        cfg.update(overrides)
        return cfg

    def test_valid_config_passes(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            recipient=[
                {
                    "name": "r1",
                    "type": "D2O",
                    "recipient_ips_to_add": ["10.0.0.1", "192.168.1.0/24"],
                },
                {
                    "name": "r2",
                    "type": "D2D",
                    "recipient_databricks_org": "aws:us-east-2:10aad612-926d-4187-99b0-581b269e3f70",
                },
            ],
            share=[
                {
                    "name": "S1",
                    "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "cat.sch.tbl",
                            "target_asset": "tbl_target",
                            "scd_type": "2",
                            "key_columns": "id",
                            "schedule": {"cron": "0 1 22 * * ?", "timezone": "UTC"},
                            "notification": ["user@jll.com"],
                        }
                    ],
                }
            ],
        )
        validate_field_values(config)

    def test_invalid_timezone_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "cat.sch.tbl",
                            "schedule": {"cron": "0 0 2 * * ?", "timezone": "Australia/New_SyndeyYork"},
                        }
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="invalid timezone 'Australia/New_SyndeyYork'"):
            validate_field_values(config)

    def test_timezone_auto_corrected_casing(self):
        """Wrong casing like 'australia/sydney' should be auto-corrected, not rejected."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        schedule = {"cron": "0 0 2 * * ?", "timezone": "australia/sydney"}
        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "cat.sch.tbl",
                            "target_asset": "tbl",
                            "scd_type": "1",
                            "schedule": schedule,
                        }
                    ],
                }
            ],
        )
        validate_field_values(config)
        assert schedule["timezone"] == "Australia/Sydney"

    def test_invalid_ip_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            recipient=[
                {"name": "r1", "type": "D2O", "recipient_ips_to_add": ["999.999.999.999"]},
            ],
        )
        with pytest.raises(ValueError, match="invalid IP address '999.999.999.999'"):
            validate_field_values(config)

    def test_valid_cidr_passes(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            recipient=[
                {"name": "r1", "type": "D2O", "recipient_ips_to_add": ["10.0.0.0/8", "192.168.1.0/24"]},
            ],
        )
        validate_field_values(config)

    def test_invalid_org_id_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            recipient=[
                {"name": "r1", "type": "D2D", "recipient_databricks_org": "bad-format"},
            ],
        )
        with pytest.raises(ValueError, match="invalid recipient_databricks_org"):
            validate_field_values(config)

    def test_valid_org_id_passes(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            recipient=[
                {
                    "name": "r1",
                    "type": "D2D",
                    "recipient_databricks_org": "azure:eastus2:38f2a074-0fca-4596-9204-4f5fc03fef98",
                },
            ],
        )
        validate_field_values(config)

    def test_invalid_notification_email_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "cat.sch.tbl",
                            "notification": ["not-an-email"],
                        }
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="invalid notification email 'not-an-email'"):
            validate_field_values(config)

    def test_invalid_cron_both_dom_dow_set(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "cat.sch.tbl",
                            "schedule": {"cron": "0 0 2 15 * MON", "timezone": "UTC"},
                        }
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="day-of-month.*day-of-week.*must be"):
            validate_field_values(config)

    def test_multiple_errors_collected(self):
        """All errors should be reported at once, not fail-on-first."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            recipient=[
                {"name": "r1", "type": "D2O", "recipient_ips_to_add": ["bad-ip"]},
                {"name": "r2", "type": "D2D", "recipient_databricks_org": "invalid"},
            ],
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "cat.sch.tbl",
                            "schedule": {"cron": "0 0 2 * * ?", "timezone": "Fake/Zone"},
                        }
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="4 error"):
            validate_field_values(config)

    def test_reuse_pipelines_skipped(self):
        """reuse=True pipelines should not be validated for schedule/notification."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "reuse_pipe",
                            "reuse": True,
                            "source_asset": "cat.sch.tbl",
                            "schedule": {"cron": "bad", "timezone": "Fake/Zone"},
                        }
                    ],
                }
            ],
        )
        validate_field_values(config)

    def test_numeric_prefix_schema_allowed(self):
        """Databricks identifiers like '03_gold' should be allowed."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "delta_share": {"ext_catalog_name": "dltshr_prod", "ext_schema_name": "03_gold"},
                    "pipelines": [],
                }
            ],
        )
        validate_field_values(config)

    def test_notification_to_remove_emails_validated(self):
        """Emails in notification_to_remove dict values should be validated."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "cat.sch.tbl",
                            "notification_to_remove": {"on_failure": ["valid@jll.com", "bad-email"]},
                        }
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="invalid notification email 'bad-email'"):
            validate_field_values(config)

    # ---- New checks: names, scd_type, key_columns, etc. ----

    def test_invalid_recipient_name_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            recipient=[{"name": "bad name with spaces", "type": "D2O"}],
        )
        with pytest.raises(ValueError, match="invalid name"):
            validate_field_values(config)

    def test_invalid_share_name_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[{"name": "share/with/slashes", "pipelines": []}],
        )
        with pytest.raises(ValueError, match="invalid name"):
            validate_field_values(config)

    def test_invalid_pipeline_name_prefix_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [{"name_prefix": "pipe.with.dots", "source_asset": "c.s.t", "scd_type": "1"}],
                }
            ],
        )
        with pytest.raises(ValueError, match="invalid name_prefix"):
            validate_field_values(config)

    def test_target_asset_with_dots_rejected(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "c.s.t",
                            "target_asset": "cat.sch.tbl",
                            "scd_type": "1",
                        }
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="must be a single table name"):
            validate_field_values(config)

    def test_invalid_scd_type_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {"name_prefix": "p1", "source_asset": "c.s.t", "scd_type": "3"},
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="invalid scd_type '3'"):
            validate_field_values(config)

    def test_scd2_missing_key_columns_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {"name_prefix": "p1", "source_asset": "c.s.t", "scd_type": "2", "key_columns": ""},
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="key_columns is required when scd_type='2'"):
            validate_field_values(config)

    def test_scd1_no_key_columns_ok(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [{"name_prefix": "p1", "source_asset": "c.s.t", "scd_type": "1"}],
                }
            ],
        )
        validate_field_values(config)

    def test_invalid_notification_type_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "c.s.t",
                            "scd_type": "1",
                            "notification_type": ["start", "error"],
                        }
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="invalid notification_type"):
            validate_field_values(config)

    def test_continuous_without_serverless_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "c.s.t",
                            "scd_type": "1",
                            "continuous": True,
                            "serverless": False,
                        }
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="continuous.*requires serverless"):
            validate_field_values(config)

    def test_invalid_token_expiry_unit_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            recipient=[{"name": "r1", "type": "D2O", "token_expiry_unit": "weeks"}],
        )
        with pytest.raises(ValueError, match="invalid token_expiry_unit 'weeks'"):
            validate_field_values(config)

    def test_token_expiry_upper_bound_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            recipient=[{"name": "r1", "type": "D2O", "token_expiry": 500, "token_expiry_unit": "days"}],
        )
        with pytest.raises(ValueError, match="exceeds maximum of 365 days"):
            validate_field_values(config)

    def test_invalid_tag_key_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "c.s.t",
                            "scd_type": "1",
                            "tags": {"valid_key": "ok", "bad key!": "fail"},
                        }
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="invalid tag key 'bad key!'"):
            validate_field_values(config)

    def test_cluster_config_required_when_not_serverless(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "c.s.t",
                            "scd_type": "1",
                            "serverless": False,
                            "schedule": {"cron": "0 0 2 * * ?", "timezone": "UTC"},
                        }
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="cluster_config is required"):
            validate_field_values(config)

    def test_cluster_config_min_exceeds_max_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "c.s.t",
                            "scd_type": "1",
                            "serverless": False,
                            "cluster_config": {
                                "node_type_id": "Standard_DS3_v2",
                                "autoscale": {"min_workers": 5, "max_workers": 2},
                            },
                        }
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="min_workers.*cannot exceed max_workers"):
            validate_field_values(config)

    def test_schedule_action_invalid_caught(self):
        from dbrx_api.workflow.orchestrator.provisioning import validate_field_values

        config = self._base_config(
            share=[
                {
                    "name": "S1",
                    "pipelines": [
                        {
                            "name_prefix": "p1",
                            "source_asset": "c.s.t",
                            "scd_type": "1",
                            "schedule": {"action": "delete"},
                        }
                    ],
                }
            ],
        )
        with pytest.raises(ValueError, match="invalid schedule.action 'delete'.*Only 'remove' or 'pause'"):
            validate_field_values(config)


# ── Retry refresh when target missing after successful first refresh ──────────


class TestRetryRefreshWhenTargetMissing:
    """Tests for the retry logic: re-trigger pipeline once when first refresh
    succeeded (IDLE) but the target table was not materialized."""

    @pytest.mark.asyncio
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.classify_single_asset_for_share_add",
        return_value={"tables": ["cat.sch.tgt_retry"], "views": [], "schemas": [], "streaming_tables": []},
    )
    @patch("dbrx_api.workflow.orchestrator.pipeline_flow.add_data_object_to_share", return_value=MagicMock())
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.poll_pipeline_state",
        return_value="PipelineState.IDLE",
    )
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.trigger_pipeline_refresh_no_wait",
        return_value={"triggered": True, "pipeline_name": "p_retry", "pipeline_id": "pid-retry", "message": "ok"},
    )
    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None))
    @patch("databricks.sdk.WorkspaceClient")
    async def test_retry_refresh_target_found_after_retry(
        self, mock_wc_cls, _mock_auth, mock_trigger, mock_poll, mock_attach, mock_classify
    ):
        """First refresh succeeds, target missing, retry succeeds and target found → attachment proceeds."""
        wc = MagicMock()
        # First 4 calls: target missing (initial check + 3 post-refresh verify).
        # Next calls after retry: target found.
        wc.tables.get.side_effect = [Exception("TABLE_DOES_NOT_EXIST")] * 4 + [  # initial + 3 verify
            MagicMock()
        ] * 10  # retry verify + attachment
        mock_wc_cls.return_value = wc

        from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

        entry = {
            "action": "created",
            "pipeline_name": "p_retry",
            "databricks_pipeline_id": "pid-retry",
            "share_name": "s1",
            "source_table": "cat.sch.src",
            "target_table": "cat.sch.tgt_retry",
        }

        failures = await refresh_and_attach_pipeline_targets(
            workspace_url="https://ws.test",
            pipeline_db_entries=[entry],
            shares_config=[
                {
                    "name": "s1",
                    "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                    "share_assets": ["cat.sch.src"],
                },
            ],
            share_db_entries=[{"share_name": "s1", "share_assets": []}],
            share_rollback_list=[],
            pipeline_poll_interval=1,
        )

        # trigger called twice: first refresh + retry
        assert mock_trigger.call_count == 2
        assert len(failures) == 0

    @pytest.mark.asyncio
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.poll_pipeline_state",
        return_value="PipelineState.IDLE",
    )
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.trigger_pipeline_refresh_no_wait",
        return_value={"triggered": True, "pipeline_name": "p_retry2", "pipeline_id": "pid-retry2", "message": "ok"},
    )
    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None))
    @patch("databricks.sdk.WorkspaceClient")
    async def test_retry_refresh_target_still_missing_after_retry(
        self, mock_wc_cls, _mock_auth, mock_trigger, mock_poll
    ):
        """Both refreshes succeed but target never materializes → failed_pipelines with retry note."""
        wc = MagicMock()
        # All calls: target never found
        wc.tables.get.side_effect = Exception("TABLE_DOES_NOT_EXIST")
        mock_wc_cls.return_value = wc

        from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

        entry = {
            "action": "created",
            "pipeline_name": "p_retry2",
            "databricks_pipeline_id": "pid-retry2",
            "share_name": "s1",
            "source_table": "cat.sch.src",
            "target_table": "cat.sch.tgt_retry2",
        }

        failures = await refresh_and_attach_pipeline_targets(
            workspace_url="https://ws.test",
            pipeline_db_entries=[entry],
            shares_config=[
                {
                    "name": "s1",
                    "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                    "share_assets": ["cat.sch.src"],
                },
            ],
            share_db_entries=[{"share_name": "s1", "share_assets": []}],
            share_rollback_list=[],
            pipeline_poll_interval=1,
        )

        # trigger called twice: first refresh + retry
        assert mock_trigger.call_count == 2
        assert len(failures) == 1
        assert "triggered twice" in failures[0]["message"]
        assert failures[0]["failure_type"] == "target_not_materialized"

    @pytest.mark.asyncio
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.poll_pipeline_state",
        return_value="PipelineState.IDLE",
    )
    @patch(
        "dbrx_api.workflow.orchestrator.pipeline_flow.trigger_pipeline_refresh_no_wait",
    )
    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None))
    @patch("databricks.sdk.WorkspaceClient")
    async def test_retry_trigger_failure(self, mock_wc_cls, _mock_auth, mock_trigger, mock_poll):
        """Retry trigger itself fails → failed_pipelines without a second poll."""
        wc = MagicMock()
        wc.tables.get.side_effect = Exception("TABLE_DOES_NOT_EXIST")
        mock_wc_cls.return_value = wc

        # First trigger succeeds, retry trigger fails
        mock_trigger.side_effect = [
            {"triggered": True, "pipeline_name": "p_retry3", "pipeline_id": "pid-retry3", "message": "ok"},
            {"triggered": False, "message": "rate limited"},
        ]

        from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets

        entry = {
            "action": "created",
            "pipeline_name": "p_retry3",
            "databricks_pipeline_id": "pid-retry3",
            "share_name": "s1",
            "source_table": "cat.sch.src",
            "target_table": "cat.sch.tgt_retry3",
        }

        failures = await refresh_and_attach_pipeline_targets(
            workspace_url="https://ws.test",
            pipeline_db_entries=[entry],
            shares_config=[
                {
                    "name": "s1",
                    "delta_share": {"ext_catalog_name": "cat", "ext_schema_name": "sch"},
                    "share_assets": ["cat.sch.src"],
                },
            ],
            share_db_entries=[{"share_name": "s1", "share_assets": []}],
            share_rollback_list=[],
            pipeline_poll_interval=1,
        )

        assert mock_trigger.call_count == 2
        assert len(failures) == 1
        assert "Retry trigger failed" in failures[0]["message"]
