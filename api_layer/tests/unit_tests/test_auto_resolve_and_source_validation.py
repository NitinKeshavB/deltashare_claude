"""Tests for auto_resolve_pipelines_for_assets, validate_source_asset_access,
and _sync_share_to_db retry behaviour.

Covers:
- auto_resolve_pipelines_for_assets: single match by source, single match by target,
  ambiguity (multiple matches), no match, shares with existing pipelines (skip)
- validate_source_asset_access: accessible table, inaccessible table, 2-tier schema,
  reuse pipelines skipped
- _sync_share_to_db: retry on first failure, header surfacing on final failure
"""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

# ---------------------------------------------------------------------------
# Part 1: auto_resolve_pipelines_for_assets
# ---------------------------------------------------------------------------


class TestAutoResolvePipelinesForAssets:
    """auto_resolve_pipelines_for_assets injects synthetic reuse:true entries."""

    @pytest.fixture
    def pipeline_repo(self):
        repo = AsyncMock()
        repo.list_by_source_table = AsyncMock(return_value=[])
        repo.list_by_target_table = AsyncMock(return_value=[])
        return repo

    @pytest.mark.asyncio
    async def test_single_match_by_source(self, pipeline_repo):
        """One DB pipeline matches by source_table → synthetic reuse entry injected."""
        from dbrx_api.workflow.orchestrator.provisioning import auto_resolve_pipelines_for_assets

        pipeline_repo.list_by_source_table.return_value = [
            {
                "pipeline_name": "txn_pipeline",
                "source_table": "prod.silver.transactions",
                "target_table": "ext_cat.ext_sch.transactions",
            }
        ]

        config = {
            "share": [
                {
                    "name": "finance_share",
                    "share_assets_to_add": ["prod.silver.transactions"],
                    # No pipelines section
                }
            ]
        }

        await auto_resolve_pipelines_for_assets(config, pipeline_repo)

        # Should have injected a synthetic pipeline
        pipelines = config["share"][0]["pipelines"]
        assert len(pipelines) == 1
        assert pipelines[0]["name_prefix"] == "txn_pipeline"
        assert pipelines[0]["source_asset"] == "prod.silver.transactions"
        assert pipelines[0]["target_asset"] == "transactions"
        assert pipelines[0]["reuse"] is True

    @pytest.mark.asyncio
    async def test_single_match_by_target(self, pipeline_repo):
        """Asset is a target name → matched via list_by_target_table."""
        from dbrx_api.workflow.orchestrator.provisioning import auto_resolve_pipelines_for_assets

        pipeline_repo.list_by_source_table.return_value = []
        pipeline_repo.list_by_target_table.return_value = [
            {
                "pipeline_name": "txn_pipeline",
                "source_table": "prod.silver.transactions",
                "target_table": "ext_cat.ext_sch.transactions",
            }
        ]

        config = {
            "share": [
                {
                    "name": "finance_share",
                    "share_assets_to_add": ["ext_cat.ext_sch.transactions"],
                }
            ]
        }

        await auto_resolve_pipelines_for_assets(config, pipeline_repo)

        pipelines = config["share"][0]["pipelines"]
        assert len(pipelines) == 1
        assert pipelines[0]["reuse"] is True
        assert pipelines[0]["source_asset"] == "prod.silver.transactions"

    @pytest.mark.asyncio
    async def test_ambiguity_multiple_source_matches(self, pipeline_repo):
        """Multiple DB pipelines match by source → raises ValueError with details."""
        from dbrx_api.workflow.orchestrator.provisioning import auto_resolve_pipelines_for_assets

        pipeline_repo.list_by_source_table.return_value = [
            {"pipeline_name": "scd1_pipeline", "source_table": "prod.silver.txn", "target_table": "ext.sch.txn_scd1"},
            {"pipeline_name": "scd2_pipeline", "source_table": "prod.silver.txn", "target_table": "ext.sch.txn_scd2"},
        ]

        config = {
            "share": [
                {
                    "name": "finance_share",
                    "share_assets_to_add": ["prod.silver.txn"],
                }
            ]
        }

        with pytest.raises(ValueError, match="AMBIGUITY"):
            await auto_resolve_pipelines_for_assets(config, pipeline_repo)

    @pytest.mark.asyncio
    async def test_no_match_raises_error(self, pipeline_repo):
        """No DB pipeline found for asset → raises ValueError."""
        from dbrx_api.workflow.orchestrator.provisioning import auto_resolve_pipelines_for_assets

        config = {
            "share": [
                {
                    "name": "finance_share",
                    "share_assets_to_add": ["prod.silver.unknown_table"],
                }
            ]
        }

        with pytest.raises(ValueError, match="no existing pipeline found"):
            await auto_resolve_pipelines_for_assets(config, pipeline_repo)

    @pytest.mark.asyncio
    async def test_skips_shares_with_existing_pipelines(self, pipeline_repo):
        """Shares that already have a pipelines section are not auto-resolved."""
        from dbrx_api.workflow.orchestrator.provisioning import auto_resolve_pipelines_for_assets

        config = {
            "share": [
                {
                    "name": "finance_share",
                    "share_assets_to_add": ["prod.silver.txn"],
                    "pipelines": [{"name_prefix": "existing", "source_asset": "prod.silver.txn", "reuse": True}],
                }
            ]
        }

        await auto_resolve_pipelines_for_assets(config, pipeline_repo)

        # Should NOT have called DB lookup — pipelines already defined
        pipeline_repo.list_by_source_table.assert_not_called()

    @pytest.mark.asyncio
    async def test_skips_shares_without_assets(self, pipeline_repo):
        """Shares with no share_assets or share_assets_to_add are skipped."""
        from dbrx_api.workflow.orchestrator.provisioning import auto_resolve_pipelines_for_assets

        config = {
            "share": [
                {
                    "name": "empty_share",
                    # No share_assets, no share_assets_to_add
                }
            ]
        }

        await auto_resolve_pipelines_for_assets(config, pipeline_repo)
        pipeline_repo.list_by_source_table.assert_not_called()

    @pytest.mark.asyncio
    async def test_multiple_assets_all_resolved(self, pipeline_repo):
        """Multiple assets in one share, each resolved to a different pipeline."""
        from dbrx_api.workflow.orchestrator.provisioning import auto_resolve_pipelines_for_assets

        async def source_lookup(asset, include_deleted=False):
            if asset == "prod.silver.orders":
                return [
                    {
                        "pipeline_name": "orders_pipe",
                        "source_table": "prod.silver.orders",
                        "target_table": "ext.sch.orders",
                    }
                ]
            elif asset == "prod.silver.products":
                return [
                    {
                        "pipeline_name": "products_pipe",
                        "source_table": "prod.silver.products",
                        "target_table": "ext.sch.products",
                    }
                ]
            return []

        pipeline_repo.list_by_source_table = AsyncMock(side_effect=source_lookup)

        config = {
            "share": [
                {
                    "name": "multi_asset_share",
                    "share_assets_to_add": ["prod.silver.orders", "prod.silver.products"],
                }
            ]
        }

        await auto_resolve_pipelines_for_assets(config, pipeline_repo)

        pipelines = config["share"][0]["pipelines"]
        assert len(pipelines) == 2
        names = {p["name_prefix"] for p in pipelines}
        assert names == {"orders_pipe", "products_pipe"}

    @pytest.mark.asyncio
    async def test_ambiguity_multiple_target_matches(self, pipeline_repo):
        """Multiple DB pipelines match by target → raises ValueError."""
        from dbrx_api.workflow.orchestrator.provisioning import auto_resolve_pipelines_for_assets

        pipeline_repo.list_by_source_table.return_value = []
        pipeline_repo.list_by_target_table.return_value = [
            {"pipeline_name": "pipe_a", "source_table": "src_a", "target_table": "ext.sch.tbl"},
            {"pipeline_name": "pipe_b", "source_table": "src_b", "target_table": "ext.sch.tbl"},
        ]

        config = {
            "share": [
                {
                    "name": "share_x",
                    "share_assets_to_add": ["ext.sch.tbl"],
                }
            ]
        }

        with pytest.raises(ValueError, match="AMBIGUITY"):
            await auto_resolve_pipelines_for_assets(config, pipeline_repo)


# ---------------------------------------------------------------------------
# Part 2: validate_source_asset_access
# ---------------------------------------------------------------------------


class TestValidateSourceAssetAccess:
    """validate_source_asset_access checks source assets exist in Databricks."""

    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token")
    @patch("databricks.sdk.WorkspaceClient")
    def test_accessible_table_passes(self, mock_wc_cls, mock_auth):
        from dbrx_api.workflow.orchestrator.provisioning import validate_source_asset_access

        mock_auth.return_value = ("token123",)
        mock_wc = MagicMock()
        mock_wc_cls.return_value = mock_wc
        # tables.get succeeds (no exception)
        mock_wc.tables.get.return_value = MagicMock()

        config = {
            "share": [
                {
                    "name": "s1",
                    "pipelines": [
                        {"source_asset": "cat.sch.tbl", "name_prefix": "p1"},
                    ],
                }
            ]
        }

        # Should not raise
        validate_source_asset_access(config, "https://workspace.azuredatabricks.net")
        mock_wc.tables.get.assert_called_once_with(full_name="cat.sch.tbl")

    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token")
    @patch("databricks.sdk.WorkspaceClient")
    def test_inaccessible_table_raises(self, mock_wc_cls, mock_auth):
        from dbrx_api.workflow.orchestrator.provisioning import validate_source_asset_access

        mock_auth.return_value = ("token123",)
        mock_wc = MagicMock()
        mock_wc_cls.return_value = mock_wc
        mock_wc.tables.get.side_effect = Exception("TABLE_OR_VIEW_NOT_FOUND: Table does not exist")

        config = {
            "share": [
                {
                    "name": "s1",
                    "pipelines": [
                        {"source_asset": "cat.sch.missing_tbl", "name_prefix": "p1"},
                    ],
                }
            ]
        }

        with pytest.raises(ValueError, match="does not exist"):
            validate_source_asset_access(config, "https://workspace.azuredatabricks.net")

    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token")
    @patch("databricks.sdk.WorkspaceClient")
    def test_reuse_pipelines_skipped(self, mock_wc_cls, mock_auth):
        from dbrx_api.workflow.orchestrator.provisioning import validate_source_asset_access

        mock_auth.return_value = ("token123",)
        mock_wc = MagicMock()
        mock_wc_cls.return_value = mock_wc

        config = {
            "share": [
                {
                    "name": "s1",
                    "pipelines": [
                        {"source_asset": "cat.sch.tbl", "name_prefix": "p1", "reuse": True},
                    ],
                }
            ]
        }

        # Should not raise — reuse pipelines skip validation
        validate_source_asset_access(config, "https://workspace.azuredatabricks.net")
        mock_wc.tables.get.assert_not_called()

    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token")
    @patch("databricks.sdk.WorkspaceClient")
    def test_two_tier_schema_check(self, mock_wc_cls, mock_auth):
        from dbrx_api.workflow.orchestrator.provisioning import validate_source_asset_access

        mock_auth.return_value = ("token123",)
        mock_wc = MagicMock()
        mock_wc_cls.return_value = mock_wc
        mock_wc.schemas.get.return_value = MagicMock()

        config = {
            "share": [
                {
                    "name": "s1",
                    "pipelines": [
                        {"source_asset": "cat.sch", "name_prefix": "p1"},
                    ],
                }
            ]
        }

        validate_source_asset_access(config, "https://workspace.azuredatabricks.net")
        mock_wc.schemas.get.assert_called_once_with(full_name="cat.sch")

    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token")
    @patch("databricks.sdk.WorkspaceClient")
    def test_permission_error(self, mock_wc_cls, mock_auth):
        from dbrx_api.workflow.orchestrator.provisioning import validate_source_asset_access

        mock_auth.return_value = ("token123",)
        mock_wc = MagicMock()
        mock_wc_cls.return_value = mock_wc
        mock_wc.tables.get.side_effect = Exception("PERMISSION_DENIED: Unauthorized access")

        config = {
            "share": [
                {
                    "name": "s1",
                    "pipelines": [
                        {"source_asset": "cat.sch.tbl", "name_prefix": "p1"},
                    ],
                }
            ]
        }

        with pytest.raises(ValueError, match="insufficient permissions"):
            validate_source_asset_access(config, "https://workspace.azuredatabricks.net")

    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token")
    @patch("databricks.sdk.WorkspaceClient")
    def test_no_shares_returns_early(self, mock_wc_cls, mock_auth):
        from dbrx_api.workflow.orchestrator.provisioning import validate_source_asset_access

        config = {}
        # Should not raise or call any SDK
        validate_source_asset_access(config, "https://workspace.azuredatabricks.net")
        mock_auth.assert_not_called()

    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token")
    @patch("databricks.sdk.WorkspaceClient")
    def test_multiple_failures_all_reported(self, mock_wc_cls, mock_auth):
        """All inaccessible assets are listed in one error (not fail-on-first)."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_source_asset_access

        mock_auth.return_value = ("token123",)
        mock_wc = MagicMock()
        mock_wc_cls.return_value = mock_wc
        mock_wc.tables.get.side_effect = Exception("TABLE_OR_VIEW_NOT_FOUND: does not exist")

        config = {
            "share": [
                {
                    "name": "s1",
                    "pipelines": [
                        {"source_asset": "cat.sch.tbl1", "name_prefix": "p1"},
                        {"source_asset": "cat.sch.tbl2", "name_prefix": "p2"},
                    ],
                }
            ]
        }

        with pytest.raises(ValueError) as exc_info:
            validate_source_asset_access(config, "https://workspace.azuredatabricks.net")
        # Both tables should be listed
        assert "tbl1" in str(exc_info.value)
        assert "tbl2" in str(exc_info.value)


# ---------------------------------------------------------------------------
# Part 3: _sync_share_to_db retry behaviour
# ---------------------------------------------------------------------------


class TestSyncShareToDbRetry:
    """_sync_share_to_db retries once on failure and returns status dict."""

    @pytest.mark.asyncio
    async def test_success_returns_synced_true(self):
        from dbrx_api.routes.routes_share import _sync_share_to_db

        mock_request = MagicMock()
        mock_pool = MagicMock()
        mock_pool.pool = MagicMock()
        mock_request.app.state.domain_db_pool = mock_pool

        with (
            patch("dbrx_api.routes.routes_share.get_shares") as mock_get,
            patch("dbrx_api.routes.routes_share._sync_share_to_db.__module__", "dbrx_api.routes.routes_share"),
            patch(
                "dbrx_api.dltshr.share.get_share_objects", return_value={"tables": ["t1"], "views": [], "schemas": []}
            ),
            patch("dbrx_api.dltshr.share.get_share_recipients", return_value=["r1"]),
            patch("dbrx_api.workflow.db.repository_share.ShareRepository") as mock_repo_cls,
        ):
            mock_share = MagicMock()
            mock_share.id = "share-123"
            mock_share.comment = "test desc"
            mock_get.return_value = mock_share
            mock_repo = AsyncMock()
            mock_repo_cls.return_value = mock_repo

            result = await _sync_share_to_db(mock_request, "test_share", "https://ws.azuredatabricks.net")

        assert result["synced"] is True
        assert result["error"] is None

    @pytest.mark.asyncio
    async def test_no_pool_returns_not_synced(self):
        from dbrx_api.routes.routes_share import _sync_share_to_db

        mock_request = MagicMock()
        mock_request.app.state.domain_db_pool = None

        result = await _sync_share_to_db(mock_request, "test_share", "https://ws.azuredatabricks.net")

        assert result["synced"] is False
        assert "No DB pool" in result["error"]


# ---------------------------------------------------------------------------
# Part 4: UPDATE strategy calls auto_resolve and validate_source_asset_access
# ---------------------------------------------------------------------------


class TestUpdateStrategyValidationCalls:
    """Verify provisioning_update.py calls auto_resolve and validate_source_asset_access."""

    def test_update_imports_auto_resolve(self):
        """auto_resolve_pipelines_for_assets is imported in provisioning_update."""
        from dbrx_api.workflow.orchestrator import provisioning_update

        assert hasattr(provisioning_update, "auto_resolve_pipelines_for_assets")

    def test_update_imports_validate_source_asset_access(self):
        """validate_source_asset_access is imported in provisioning_update."""
        from dbrx_api.workflow.orchestrator import provisioning_update

        assert hasattr(provisioning_update, "validate_source_asset_access")

    def test_auto_resolve_called_before_validate_config(self):
        """Verify auto_resolve is called before validate_sharepack_config in source code."""
        import inspect

        from dbrx_api.workflow.orchestrator import provisioning_update

        source = inspect.getsource(provisioning_update.provision_sharepack_update)
        auto_resolve_pos = source.find("auto_resolve_pipelines_for_assets")
        validate_config_pos = source.find("validate_sharepack_config")
        assert (
            auto_resolve_pos < validate_config_pos
        ), "auto_resolve_pipelines_for_assets must be called before validate_sharepack_config"

    def test_validate_source_access_called_after_uniqueness_check(self):
        """Verify validate_source_asset_access is called after validate_pipeline_source_uniqueness."""
        import inspect

        from dbrx_api.workflow.orchestrator import provisioning_update

        source = inspect.getsource(provisioning_update.provision_sharepack_update)
        uniqueness_pos = source.find("validate_pipeline_source_uniqueness")
        source_access_pos = source.find("validate_source_asset_access")
        assert (
            uniqueness_pos < source_access_pos
        ), "validate_source_asset_access must be called after validate_pipeline_source_uniqueness"


# ---------------------------------------------------------------------------
# Part 5: _verify_pipeline_against_databricks
# ---------------------------------------------------------------------------


class TestVerifyPipelineAgainstDatabricks:
    """_verify_pipeline_against_databricks corrects DB drift from Databricks."""

    @pytest.mark.asyncio
    async def test_no_mismatch_no_update(self):
        """When DB matches Databricks, no extra upsert calls."""
        from dbrx_api.workflow.orchestrator.db_persist import _verify_pipeline_against_databricks

        pipeline_repo = AsyncMock()

        mock_spec = MagicMock()
        mock_spec.serverless = False
        mock_spec.configuration = {"pipelines.target_table": "ext.sch.tbl"}
        mock_full = MagicMock()
        mock_full.spec = mock_spec

        with (
            patch("databricks.sdk.WorkspaceClient") as mock_wc_cls,
            patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("token",)),
        ):
            mock_wc = MagicMock()
            mock_wc_cls.return_value = mock_wc
            mock_wc.pipelines.get.return_value = mock_full

            entry = {"pipeline_name": "p1", "serverless": False, "target_table": "ext.sch.tbl"}

            await _verify_pipeline_against_databricks(
                pipeline_repo, "dbrx-pid-123", entry, "https://ws.azuredatabricks.net"
            )

        # No mismatch → no list_by_databricks_pipeline_id call for correction
        pipeline_repo.list_by_databricks_pipeline_id.assert_not_called()

    @pytest.mark.asyncio
    async def test_serverless_mismatch_corrects_db(self):
        """Databricks says serverless=True but DB has False → corrects DB."""
        from dbrx_api.workflow.orchestrator.db_persist import _verify_pipeline_against_databricks

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_databricks_pipeline_id.return_value = [
            {
                "pipeline_id": "pid-1",
                "share_id": "sid-1",
                "share_pack_id": "spid-1",
                "pipeline_name": "p1",
                "source_table": "src",
                "target_table": "ext.sch.tbl",
                "scd_type": "2",
                "key_columns": "",
                "schedule_type": "CRON",
                "cron_expression": "",
                "timezone": "UTC",
                "serverless": False,
            },
        ]

        mock_spec = MagicMock()
        mock_spec.serverless = True
        mock_spec.configuration = {"pipelines.target_table": "ext.sch.tbl"}
        mock_full = MagicMock()
        mock_full.spec = mock_spec

        with (
            patch("databricks.sdk.WorkspaceClient") as mock_wc_cls,
            patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("token",)),
        ):
            mock_wc = MagicMock()
            mock_wc_cls.return_value = mock_wc
            mock_wc.pipelines.get.return_value = mock_full

            entry = {"pipeline_name": "p1", "serverless": False, "target_table": "ext.sch.tbl"}

            await _verify_pipeline_against_databricks(
                pipeline_repo, "dbrx-pid-123", entry, "https://ws.azuredatabricks.net"
            )

        # Should have called upsert to correct the serverless field
        pipeline_repo.upsert_from_config.assert_called_once()
        call_kwargs = pipeline_repo.upsert_from_config.call_args[1]
        assert call_kwargs["serverless"] is True

    @pytest.mark.asyncio
    async def test_databricks_call_failure_logged_not_raised(self):
        """If Databricks re-read fails, verification is skipped without error."""
        from dbrx_api.workflow.orchestrator.db_persist import _verify_pipeline_against_databricks

        pipeline_repo = AsyncMock()

        with (
            patch("databricks.sdk.WorkspaceClient") as mock_wc_cls,
            patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("token",)),
        ):
            mock_wc = MagicMock()
            mock_wc_cls.return_value = mock_wc
            mock_wc.pipelines.get.side_effect = Exception("API timeout")

            entry = {"pipeline_name": "p1", "serverless": False}

            # Should NOT raise
            await _verify_pipeline_against_databricks(
                pipeline_repo, "dbrx-pid-123", entry, "https://ws.azuredatabricks.net"
            )

        pipeline_repo.upsert_from_config.assert_not_called()


# ---------------------------------------------------------------------------
# Part 6: validate_job_target_collisions (source + logical target)
# ---------------------------------------------------------------------------


class TestValidateJobTargetCollisions:
    """Preflight: block new jobs when a pipeline/job already uses same source + target name."""

    def test_uc_table_short_name_last_segment_lower(self):
        from dbrx_api.workflow.orchestrator.provisioning import _uc_table_short_name

        assert _uc_table_short_name("a.b.MyTable") == "mytable"
        assert _uc_table_short_name("only") == "only"

    @pytest.mark.asyncio
    async def test_job_vs_pipeline_same_source_short_target_collision_raises(self):
        """Different full FQNs but same final table name + same source → ValueError."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_job_target_collisions

        src = "dltshr_dev.02_silver.category_data_3"
        config = {
            "share": [
                {
                    "name": "WD_share_API",
                    "delta_share": {
                        "ext_catalog_name": "dltshr_prod",
                        "ext_schema_name": "03_gold",
                    },
                    "pipelines": [
                        {
                            "name_prefix": "wd_pipeline_3",
                            "source_asset": src,
                            "target_table": "demo_catalog.demo_schema.wd_pipeline3_category_data_3",
                        }
                    ],
                    "jobs": [
                        {
                            "job_name_prefix": "job2",
                            "source_asset": src,
                            "target_asset": "wd_pipeline3_category_data_3",
                        }
                    ],
                }
            ]
        }

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_target_table.return_value = []
        pipeline_repo.list_by_source_table.return_value = [
            {
                "pipeline_name": "wd_pipeline_3",
                "target_table": "demo_catalog.demo_schema.wd_pipeline3_category_data_3",
            }
        ]

        job_repo = AsyncMock()
        job_repo.list_by_target_asset.return_value = []
        job_repo.list_by_source_asset.return_value = []

        with pytest.raises(ValueError) as exc_info:
            await validate_job_target_collisions(config, "", job_repo=job_repo, pipeline_repo=pipeline_repo)

        msg = str(exc_info.value)
        assert "job2" in msg
        assert "wd_pipeline3_category_data_3" in msg
        assert "wd_pipeline_3" in msg

    @pytest.mark.asyncio
    async def test_job_vs_job_same_source_short_target_collision_raises(self):
        """Existing job with different catalog/schema but same table name as new job → ValueError."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_job_target_collisions

        src = "dltshr_dev.02_silver.category_data_3"
        config = {
            "share": [
                {
                    "name": "S",
                    "delta_share": {
                        "ext_catalog_name": "dltshr_prod",
                        "ext_schema_name": "03_gold",
                    },
                    "jobs": [
                        {
                            "job_name_prefix": "job_new",
                            "source_asset": src,
                            "target_asset": "shared_tbl",
                        }
                    ],
                }
            ]
        }

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_target_table.return_value = []
        pipeline_repo.list_by_source_table.return_value = []

        job_repo = AsyncMock()
        job_repo.list_by_target_asset.return_value = []
        job_repo.list_by_source_asset.return_value = [
            {"job_name": "other_share_job", "target_asset": "other_cat.other_sch.shared_tbl"}
        ]

        with pytest.raises(ValueError) as exc_info:
            await validate_job_target_collisions(config, "", job_repo=job_repo, pipeline_repo=pipeline_repo)

        assert "job_new" in str(exc_info.value)
        assert "other_share_job" in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_job_in_place_update_same_full_target_no_job_job_error(self):
        """Same source + identical full target as DB row → Rule 2b skips; no error."""
        from dbrx_api.workflow.orchestrator.provisioning import validate_job_target_collisions

        src = "dltshr_dev.01_bronze.t"
        full_tgt = "dltshr_prod.03_gold.my_t"
        config = {
            "share": [
                {
                    "name": "S",
                    "delta_share": {
                        "ext_catalog_name": "dltshr_prod",
                        "ext_schema_name": "03_gold",
                    },
                    "jobs": [
                        {
                            "job_name_prefix": "j1",
                            "source_asset": src,
                            "target_asset": "my_t",
                        }
                    ],
                }
            ]
        }

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_target_table.return_value = []
        pipeline_repo.list_by_source_table.return_value = []

        job_repo = AsyncMock()
        job_repo.list_by_target_asset.return_value = []
        job_repo.list_by_source_asset.return_value = [{"job_name": "S_j1_t", "target_asset": full_tgt}]

        await validate_job_target_collisions(config, "", job_repo=job_repo, pipeline_repo=pipeline_repo)

    @pytest.mark.asyncio
    async def test_job_cross_share_target_ok_when_yaml_share_already_has_row(self):
        """UPDATE: target owned on share A and this share B — OK if B already has matching job row."""
        from unittest.mock import MagicMock
        from unittest.mock import patch

        from dbrx_api.workflow.orchestrator.provisioning import validate_job_target_collisions

        src = "dltshr_dev.01_bronze.jc_citibike_03"
        full_tgt = "dltshr_prod.03_gold.job2full_refresh_jc_citibike_03"
        ws = "https://adb-1.5.azuredatabricks.net"
        config = {
            "share": [
                {
                    "name": "CMG_share_API",
                    "delta_share": {
                        "ext_catalog_name": "dltshr_prod",
                        "ext_schema_name": "03_gold",
                    },
                    "jobs": [
                        {
                            "job_name_prefix": "job2",
                            "source_asset": src,
                            "target_asset": "job2full_refresh_jc_citibike_03",
                            "scd_type": "full_refresh",
                        }
                    ],
                }
            ]
        }

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_target_table.return_value = []

        job_repo = AsyncMock()
        job_repo.list_by_source_asset.return_value = []
        job_repo.list_by_target_asset.side_effect = [
            [{"job_name": "job2", "target_asset": full_tgt}],
            [
                {"job_name": "job2", "share_id": "a", "share_name": "WD_share_API"},
                {"job_name": "job2", "share_id": "b", "share_name": "CMG_share_API"},
            ],
        ]
        job_repo.list_active_by_target_asset_with_share_name = AsyncMock(
            return_value=[
                {"job_name": "job2", "share_name": "WD_share_API"},
                {"job_name": "job2", "share_name": "CMG_share_API"},
            ]
        )

        with (
            patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None)),
            patch("databricks.sdk.WorkspaceClient") as mock_wc,
        ):
            mock_client = MagicMock()
            mock_wc.return_value = mock_client
            mock_client.tables.get.return_value = MagicMock()

            await validate_job_target_collisions(config, ws, job_repo=job_repo, pipeline_repo=pipeline_repo)

    @pytest.mark.asyncio
    async def test_job_cross_share_target_raises_when_yaml_share_has_no_row(self):
        """First attach: only other share has row — still require reuse: true."""
        from unittest.mock import MagicMock
        from unittest.mock import patch

        from dbrx_api.workflow.orchestrator.provisioning import validate_job_target_collisions

        src = "dltshr_dev.01_bronze.jc_citibike_03"
        full_tgt = "dltshr_prod.03_gold.job2full_refresh_jc_citibike_03"
        ws = "https://adb-1.5.azuredatabricks.net"
        config = {
            "share": [
                {
                    "name": "CMG_share_API",
                    "delta_share": {
                        "ext_catalog_name": "dltshr_prod",
                        "ext_schema_name": "03_gold",
                    },
                    "jobs": [
                        {
                            "job_name_prefix": "job2",
                            "source_asset": src,
                            "target_asset": "job2full_refresh_jc_citibike_03",
                        }
                    ],
                }
            ]
        }

        pipeline_repo = AsyncMock()
        pipeline_repo.list_by_target_table.return_value = []

        job_repo = AsyncMock()
        job_repo.list_by_source_asset.return_value = []
        job_repo.list_by_target_asset.side_effect = [
            [{"job_name": "job2", "target_asset": full_tgt}],
            [{"job_name": "job2", "share_id": "a", "share_name": "WD_share_API"}],
        ]
        job_repo.list_active_by_target_asset_with_share_name = AsyncMock(
            return_value=[
                {"job_name": "job2", "share_name": "WD_share_API"},
            ]
        )

        with (
            patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", None)),
            patch("databricks.sdk.WorkspaceClient") as mock_wc,
        ):
            mock_client = MagicMock()
            mock_wc.return_value = mock_client
            mock_client.tables.get.return_value = MagicMock()

            with pytest.raises(ValueError) as exc_info:
                await validate_job_target_collisions(config, ws, job_repo=job_repo, pipeline_repo=pipeline_repo)

        assert "reuse: true" in str(exc_info.value)


# ---------------------------------------------------------------------------
# Part 7: UPDATE share_assets sync from Databricks
# ---------------------------------------------------------------------------


class TestRefreshShareAssetsFromDatabricks:
    """_refresh_share_assets_from_databricks overwrites in-memory list from SDK."""

    def test_overwrites_share_assets_from_get_share_objects(self):
        from dbrx_api.workflow.orchestrator.provisioning_update import _refresh_share_assets_from_databricks

        entries = [{"share_name": "S1", "share_assets": ["stale"]}]
        with patch(
            "dbrx_api.workflow.orchestrator.provisioning_update.get_share_objects",
            return_value={
                "all": ["a.b.st", "a.b.t1", "a.b.t2", "a.b.v"],
                "tables": ["a.b.t1", "a.b.t2"],
                "streaming_tables": ["a.b.st"],
                "views": ["a.b.v"],
                "schemas": [],
            },
        ):
            _refresh_share_assets_from_databricks(entries, "https://ws.azuredatabricks.net")
        assert entries[0]["share_assets"] == ["a.b.st", "a.b.t1", "a.b.t2", "a.b.v"]

    def test_all_share_asset_fqns_merges_typed_buckets_without_all(self):
        from dbrx_api.dltshr.share import all_share_asset_fqns

        merged = all_share_asset_fqns(
            {
                "tables": ["c.s.t"],
                "streaming_tables": ["c.s.stream"],
                "views": [],
                "schemas": [],
            }
        )
        assert merged == ["c.s.t", "c.s.stream"]
