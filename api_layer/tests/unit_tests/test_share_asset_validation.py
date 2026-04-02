"""Tests for share asset format validation and Databricks type resolution.

Covers:
- Pydantic field validator: 2-tier and 3-tier format acceptance/rejection
- ``validate_sharepack_config``: all three asset lists validated
- ``resolve_share_asset_types``: TABLE vs VIEW vs SCHEMA classification
- ``_assets_to_objects_dict``: heuristic fallback (unchanged, regression)
"""

from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from dbrx_api.workflow.models.share_pack import ShareConfig
from dbrx_api.workflow.orchestrator.share_flow import _assets_to_objects_dict
from dbrx_api.workflow.orchestrator.share_flow import resolve_share_asset_types

# ---------------------------------------------------------------------------
# Pydantic field validator tests
# ---------------------------------------------------------------------------


class TestShareConfigAssetValidation:
    """Tests for ShareConfig.validate_asset_qualified_names."""

    def test_3_tier_asset_accepted(self):
        cfg = ShareConfig(name="s1", share_assets=["cat.sch.tbl"])
        assert cfg.share_assets == ["cat.sch.tbl"]

    def test_2_tier_asset_accepted(self):
        cfg = ShareConfig(name="s1", share_assets=["cat.sch"])
        assert cfg.share_assets == ["cat.sch"]

    def test_mixed_tiers_accepted(self):
        cfg = ShareConfig(
            name="s1",
            share_assets=["cat.sch", "cat.sch.tbl"],
        )
        assert len(cfg.share_assets) == 2

    def test_1_tier_rejected(self):
        with pytest.raises(ValueError, match="1 part"):
            ShareConfig(name="s1", share_assets=["catalog_only"])

    def test_4_tier_rejected(self):
        with pytest.raises(ValueError, match="4 part"):
            ShareConfig(name="s1", share_assets=["a.b.c.d"])

    def test_empty_segment_rejected(self):
        with pytest.raises(ValueError, match="empty segment"):
            ShareConfig(name="s1", share_assets=["cat..tbl"])

    def test_empty_string_rejected(self):
        with pytest.raises(ValueError, match="must not be empty"):
            ShareConfig(name="s1", share_assets=[""])

    def test_share_assets_to_add_validated(self):
        cfg = ShareConfig(name="s1", share_assets_to_add=["cat.sch.tbl"])
        assert cfg.share_assets_to_add == ["cat.sch.tbl"]

    def test_share_assets_to_add_rejects_1_tier(self):
        with pytest.raises(ValueError, match="1 part"):
            ShareConfig(name="s1", share_assets_to_add=["bad"])

    def test_share_assets_to_remove_validated(self):
        cfg = ShareConfig(name="s1", share_assets_to_remove=["cat.sch"])
        assert cfg.share_assets_to_remove == ["cat.sch"]

    def test_share_assets_to_remove_rejects_4_tier(self):
        with pytest.raises(ValueError, match="4 part"):
            ShareConfig(name="s1", share_assets_to_remove=["a.b.c.d"])


class TestShareConfigRecipientListValidation:
    """recipients + recipients_to_remove is rejected; use recipients_to_add for explicit removes."""

    def test_recipients_and_recipients_to_remove_disjoint_names_raises(self):
        with pytest.raises(ValueError, match="Cannot use 'recipients' together with 'recipients_to_remove'"):
            ShareConfig(
                name="CMG_share_API",
                recipients=["wd_recipient_d2o", "wd_recipient_msft_d2d"],
                recipients_to_remove=["wd_recipient_yh_d2d"],
            )

    def test_recipients_and_recipients_to_remove_same_name_raises(self):
        with pytest.raises(ValueError, match="Cannot use 'recipients' together with 'recipients_to_remove'"):
            ShareConfig(
                name="s1",
                recipients=["r_a"],
                recipients_to_remove=["r_a"],
            )

    def test_error_message_mentions_recipients_to_add(self):
        with pytest.raises(ValueError, match="recipients_to_add"):
            ShareConfig(
                name="s1",
                recipients=["r_a"],
                recipients_to_remove=["r_b"],
            )

    def test_recipients_only_ok(self):
        cfg = ShareConfig(name="s1", recipients=["r_a", "r_b"])
        assert cfg.recipients == ["r_a", "r_b"]
        assert cfg.recipients_to_remove == []

    def test_recipients_to_remove_only_ok(self):
        cfg = ShareConfig(name="s1", recipients_to_remove=["old_r"])
        assert cfg.recipients == []
        assert cfg.recipients_to_remove == ["old_r"]

    def test_recipients_to_add_and_recipients_to_remove_ok(self):
        cfg = ShareConfig(
            name="s1",
            recipients_to_add=["r_a"],
            recipients_to_remove=["r_b"],
        )
        assert cfg.recipients_to_add == ["r_a"]
        assert cfg.recipients_to_remove == ["r_b"]


# ---------------------------------------------------------------------------
# _assets_to_objects_dict (heuristic — no Databricks call)
# ---------------------------------------------------------------------------


class TestAssetsToObjectsDict:
    """Regression tests for the heuristic helper (used by pipeline_flow)."""

    def test_3_tier_goes_to_tables(self):
        result = _assets_to_objects_dict(["cat.sch.tbl"])
        assert result == {"tables": ["cat.sch.tbl"], "views": [], "schemas": []}

    def test_2_tier_goes_to_schemas(self):
        result = _assets_to_objects_dict(["cat.sch"])
        assert result == {"tables": [], "views": [], "schemas": ["cat.sch"]}

    def test_mixed(self):
        result = _assets_to_objects_dict(["cat.sch.tbl", "cat.sch"])
        assert result["tables"] == ["cat.sch.tbl"]
        assert result["schemas"] == ["cat.sch"]
        assert result["views"] == []

    def test_empty_list(self):
        result = _assets_to_objects_dict([])
        assert result == {"tables": [], "views": [], "schemas": []}


# ---------------------------------------------------------------------------
# resolve_share_asset_types (Databricks lookup)
# ---------------------------------------------------------------------------

_SHARE_FLOW = "dbrx_api.workflow.orchestrator.share_flow"


class TestResolveShareAssetTypes:
    """Tests for the Databricks-based asset type resolver."""

    def _mock_ws_client(
        self,
        *,
        table_type: str = "MANAGED",
        table_raises: bool = False,
        schema_raises: bool = False,
    ) -> MagicMock:
        client = MagicMock()
        if table_raises:
            client.tables.get.side_effect = Exception("does not exist")
        else:
            tbl = MagicMock()
            tbl.table_type = table_type
            client.tables.get.return_value = tbl

        if schema_raises:
            client.schemas.get.side_effect = Exception("does not exist")
        else:
            client.schemas.get.return_value = MagicMock()

        return client

    def _patch_auth_and_client(self, ws_client):
        """Return context managers that patch auth + WorkspaceClient."""
        return (
            patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", 3600)),
            patch("databricks.sdk.WorkspaceClient", return_value=ws_client),
        )

    def test_3_tier_managed_table(self):
        ws = self._mock_ws_client(table_type="MANAGED")
        p1, p2 = self._patch_auth_and_client(ws)
        with p1, p2:
            result = resolve_share_asset_types(["cat.sch.tbl"], "https://ws")
        assert result["tables"] == ["cat.sch.tbl"]
        assert result["views"] == []
        assert result["schemas"] == []

    def test_3_tier_external_table(self):
        ws = self._mock_ws_client(table_type="EXTERNAL")
        p1, p2 = self._patch_auth_and_client(ws)
        with p1, p2:
            result = resolve_share_asset_types(["cat.sch.ext"], "https://ws")
        assert result["tables"] == ["cat.sch.ext"]

    def test_3_tier_streaming_table(self):
        ws = self._mock_ws_client(table_type="STREAMING_TABLE")
        p1, p2 = self._patch_auth_and_client(ws)
        with p1, p2:
            result = resolve_share_asset_types(["cat.sch.st"], "https://ws")
        assert result["tables"] == ["cat.sch.st"]

    def test_3_tier_view(self):
        ws = self._mock_ws_client(table_type="VIEW")
        p1, p2 = self._patch_auth_and_client(ws)
        with p1, p2:
            result = resolve_share_asset_types(["cat.sch.v"], "https://ws")
        assert result["views"] == ["cat.sch.v"]
        assert result["tables"] == []

    def test_3_tier_materialized_view(self):
        ws = self._mock_ws_client(table_type="MATERIALIZED_VIEW")
        p1, p2 = self._patch_auth_and_client(ws)
        with p1, p2:
            result = resolve_share_asset_types(["cat.sch.mv"], "https://ws")
        assert result["views"] == ["cat.sch.mv"]

    def test_2_tier_schema(self):
        ws = self._mock_ws_client()
        p1, p2 = self._patch_auth_and_client(ws)
        with p1, p2:
            result = resolve_share_asset_types(["cat.sch"], "https://ws")
        assert result["schemas"] == ["cat.sch"]
        assert result["tables"] == []
        assert result["views"] == []
        ws.schemas.get.assert_called_once_with(full_name="cat.sch")

    def test_3_tier_not_found_raises(self):
        ws = self._mock_ws_client(table_raises=True)
        p1, p2 = self._patch_auth_and_client(ws)
        with p1, p2:
            with pytest.raises(ValueError, match="does not exist in Databricks"):
                resolve_share_asset_types(["cat.sch.missing"], "https://ws")

    def test_2_tier_not_found_raises(self):
        ws = self._mock_ws_client(schema_raises=True)
        p1, p2 = self._patch_auth_and_client(ws)
        with p1, p2:
            with pytest.raises(ValueError, match="does not exist in Databricks"):
                resolve_share_asset_types(["cat.missing_sch"], "https://ws")

    def test_1_tier_raises_immediately(self):
        ws = self._mock_ws_client()
        p1, p2 = self._patch_auth_and_client(ws)
        with p1, p2:
            with pytest.raises(ValueError, match="1 part"):
                resolve_share_asset_types(["bad"], "https://ws")

    def test_empty_list_returns_empty(self):
        result = resolve_share_asset_types([], "https://ws")
        assert result == {"tables": [], "views": [], "schemas": []}

    def test_mixed_assets(self):
        ws = MagicMock()

        tbl = MagicMock()
        tbl.table_type = "MANAGED"
        view = MagicMock()
        view.table_type = "VIEW"

        def table_side_effect(full_name):
            if "view" in full_name:
                return view
            return tbl

        ws.tables.get.side_effect = table_side_effect
        ws.schemas.get.return_value = MagicMock()

        p1 = patch("dbrx_api.dbrx_auth.token_gen.get_auth_token", return_value=("tok", 3600))
        p2 = patch("databricks.sdk.WorkspaceClient", return_value=ws)
        with p1, p2:
            result = resolve_share_asset_types(
                ["cat.sch.tbl", "cat.sch.my_view", "cat.sch"],
                "https://ws",
            )

        assert result["tables"] == ["cat.sch.tbl"]
        assert result["views"] == ["cat.sch.my_view"]
        assert result["schemas"] == ["cat.sch"]
