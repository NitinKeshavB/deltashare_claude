"""Tests for delta_share catalog/schema validation and tag application.

Covers:
- ``ensure_catalog_and_schema``: catalog/schema existence check, creation,
  and ALL_PRIVILEGES grant.
- ``apply_share_tags``: tag idempotency for catalog and schema.
"""

from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from dbrx_api.jobs.dbrx_catalog import _grant_all_privileges
from dbrx_api.jobs.dbrx_catalog import _has_all_privileges
from dbrx_api.jobs.dbrx_catalog import ensure_catalog_and_schema
from dbrx_api.workflow.orchestrator.share_flow import apply_share_tags

# ---------------------------------------------------------------------------
# Helper: build a mock WorkspaceClient
# ---------------------------------------------------------------------------


def _make_w_client() -> MagicMock:
    """Create a MagicMock that quacks like ``WorkspaceClient``."""
    wc = MagicMock()
    wc.catalogs = MagicMock()
    wc.schemas = MagicMock()
    wc.grants = MagicMock()
    wc.entity_tag_assignments = MagicMock()
    return wc


# ═══════════════════════════════════════════════════════════════════════════
# _has_all_privileges
# ═══════════════════════════════════════════════════════════════════════════


class TestHasAllPrivileges:
    """Unit tests for the _has_all_privileges helper."""

    def test_returns_true_when_principal_has_all_privileges(self):
        wc = _make_w_client()
        priv_obj = MagicMock()
        priv_obj.privilege = MagicMock()
        priv_obj.privilege.value = "ALL_PRIVILEGES"
        assignment = MagicMock()
        assignment.principal = "sp-123"
        assignment.privileges = [priv_obj]
        resp = MagicMock()
        resp.privilege_assignments = [assignment]
        wc.grants.get_effective.return_value = resp

        assert _has_all_privileges(wc, "catalog", "my_cat", "sp-123") is True

    def test_returns_false_when_no_all_privileges(self):
        wc = _make_w_client()
        priv_obj = MagicMock()
        priv_obj.privilege = MagicMock()
        priv_obj.privilege.value = "SELECT"
        assignment = MagicMock()
        assignment.principal = "sp-123"
        assignment.privileges = [priv_obj]
        resp = MagicMock()
        resp.privilege_assignments = [assignment]
        wc.grants.get_effective.return_value = resp

        assert _has_all_privileges(wc, "catalog", "my_cat", "sp-123") is False

    def test_returns_false_on_api_error(self):
        wc = _make_w_client()
        wc.grants.get_effective.side_effect = RuntimeError("API error")

        assert _has_all_privileges(wc, "catalog", "my_cat", "sp-123") is False


# ═══════════════════════════════════════════════════════════════════════════
# _grant_all_privileges
# ═══════════════════════════════════════════════════════════════════════════


class TestGrantAllPrivileges:
    """Unit tests for the _grant_all_privileges helper."""

    def test_calls_grants_update_with_correct_args(self):
        wc = _make_w_client()
        _grant_all_privileges(wc, "catalog", "my_cat", "sp-123")

        wc.grants.update.assert_called_once()
        call_kwargs = wc.grants.update.call_args
        assert call_kwargs.kwargs["securable_type"] == "catalog"
        assert call_kwargs.kwargs["full_name"] == "my_cat"
        changes = call_kwargs.kwargs["changes"]
        assert len(changes) == 1
        assert changes[0].principal == "sp-123"


# ═══════════════════════════════════════════════════════════════════════════
# ensure_catalog_and_schema
# ═══════════════════════════════════════════════════════════════════════════


class TestEnsureCatalogAndSchema:
    """Unit tests for ensure_catalog_and_schema."""

    def _run_ensure(self, wc_setup_fn, **kwargs):
        """Helper: patch auth, WorkspaceClient, Settings and run ensure_catalog_and_schema."""
        with (
            patch("dbrx_api.jobs.dbrx_catalog.get_auth_token", return_value=("token", None)),
            patch("dbrx_api.jobs.dbrx_catalog.WorkspaceClient") as mock_wc_cls,
            patch("dbrx_api.jobs.dbrx_catalog._has_all_privileges") as mock_has_priv,
            patch("dbrx_api.jobs.dbrx_catalog._grant_all_privileges") as mock_grant,
        ):
            wc = _make_w_client()
            mock_wc_cls.return_value = wc

            with patch("dbrx_api.settings.Settings") as mock_settings_cls:
                mock_settings_cls.return_value = MagicMock(client_id="sp-123")
                wc_setup_fn(wc, mock_has_priv, mock_grant)
                result = ensure_catalog_and_schema(
                    kwargs.get("url", "https://ws.test"),
                    kwargs.get("catalog", "my_cat"),
                    kwargs.get("schema", "my_sch"),
                )
        return result, wc, mock_has_priv, mock_grant

    def test_catalog_and_schema_already_exist_no_grant_needed(self):
        def setup(wc, has_priv, grant):
            has_priv.return_value = True

        result, wc, _, mock_grant = self._run_ensure(setup)

        assert result["catalog_created"] is False
        assert result["schema_created"] is False
        assert result["catalog_granted"] is False
        assert result["schema_granted"] is False
        wc.catalogs.create.assert_not_called()
        wc.schemas.create.assert_not_called()
        mock_grant.assert_not_called()

    def test_catalog_does_not_exist_creates_it(self):
        def setup(wc, has_priv, grant):
            wc.catalogs.get.side_effect = Exception("Catalog does not exist")
            has_priv.return_value = True

        result, wc, _, _ = self._run_ensure(setup, catalog="new_cat")
        assert result["catalog_created"] is True
        wc.catalogs.create.assert_called_once()

    def test_schema_does_not_exist_creates_it(self):
        def setup(wc, has_priv, grant):
            wc.schemas.get.side_effect = Exception("Schema not found")
            has_priv.return_value = True

        result, wc, _, _ = self._run_ensure(setup, schema="new_sch")
        assert result["schema_created"] is True
        wc.schemas.create.assert_called_once()

    def test_grants_all_privileges_when_missing(self):
        def setup(wc, has_priv, grant):
            has_priv.return_value = False

        result, _, _, mock_grant = self._run_ensure(setup)
        assert result["catalog_granted"] is True
        assert result["schema_granted"] is True
        assert mock_grant.call_count == 2

    def test_catalog_create_failure_raises_runtime_error(self):
        def setup(wc, has_priv, grant):
            wc.catalogs.get.side_effect = Exception("Catalog does not exist")
            wc.catalogs.create.side_effect = RuntimeError("Permission denied")

        with pytest.raises(RuntimeError, match="Failed to create catalog"):
            self._run_ensure(setup)

    def test_grant_failure_raises_runtime_error(self):
        def setup(wc, has_priv, grant):
            has_priv.return_value = False
            grant.side_effect = RuntimeError("Forbidden")

        with pytest.raises(RuntimeError, match="Failed to grant ALL_PRIVILEGES on catalog"):
            self._run_ensure(setup)

    def test_both_created_and_granted(self):
        def setup(wc, has_priv, grant):
            wc.catalogs.get.side_effect = Exception("does not exist")
            wc.schemas.get.side_effect = Exception("not found")
            has_priv.return_value = False

        result, _, _, mock_grant = self._run_ensure(setup)
        assert result["catalog_created"] is True
        assert result["schema_created"] is True
        assert result["catalog_granted"] is True
        assert result["schema_granted"] is True
        assert "created" in result["message"]
        assert mock_grant.call_count == 2

    def test_sdk_unavailable_raises(self):
        with patch("dbrx_api.jobs.dbrx_catalog.DATABRICKS_SDK_AVAILABLE", False):
            with pytest.raises(RuntimeError, match="SDK is not available"):
                ensure_catalog_and_schema("https://ws.test", "cat", "sch")


# ═══════════════════════════════════════════════════════════════════════════
# apply_share_tags
# ═══════════════════════════════════════════════════════════════════════════


class TestApplyShareTags:
    """Unit tests for apply_share_tags."""

    def test_empty_tags_returns_empty(self):
        result = apply_share_tags("https://ws.test", "cat", "sch", [])
        assert result["catalog_tags_applied"] == []
        assert result["schema_tags_applied"] == []

    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token")
    @patch("databricks.sdk.WorkspaceClient")
    def test_applies_new_tags(self, mock_wc_cls, mock_auth):
        mock_auth.return_value = ("token", None)
        wc = _make_w_client()
        mock_wc_cls.return_value = wc

        wc.entity_tag_assignments.list.return_value = []

        result = apply_share_tags("https://ws.test", "cat", "sch", ["production", "gold"])

        assert len(result["catalog_tags_applied"]) == 2
        assert len(result["schema_tags_applied"]) == 2
        assert wc.entity_tag_assignments.create.call_count == 4

    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token")
    @patch("databricks.sdk.WorkspaceClient")
    def test_skips_existing_tags(self, mock_wc_cls, mock_auth):
        mock_auth.return_value = ("token", None)
        wc = _make_w_client()
        mock_wc_cls.return_value = wc

        existing_tag = MagicMock()
        existing_tag.tag_key = "production"
        wc.entity_tag_assignments.list.return_value = [existing_tag]

        result = apply_share_tags("https://ws.test", "cat", "sch", ["production", "new_tag"])

        assert "production" not in result["catalog_tags_applied"]
        assert "new_tag" in result["catalog_tags_applied"]

    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token")
    @patch("databricks.sdk.WorkspaceClient")
    def test_all_tags_already_exist(self, mock_wc_cls, mock_auth):
        mock_auth.return_value = ("token", None)
        wc = _make_w_client()
        mock_wc_cls.return_value = wc

        existing_tag = MagicMock()
        existing_tag.tag_key = "production"
        wc.entity_tag_assignments.list.return_value = [existing_tag]

        result = apply_share_tags("https://ws.test", "cat", "sch", ["production"])

        assert result["catalog_tags_applied"] == []
        assert result["schema_tags_applied"] == []
        wc.entity_tag_assignments.create.assert_not_called()

    @patch("dbrx_api.dbrx_auth.token_gen.get_auth_token")
    @patch("databricks.sdk.WorkspaceClient")
    def test_create_failure_is_non_fatal(self, mock_wc_cls, mock_auth):
        mock_auth.return_value = ("token", None)
        wc = _make_w_client()
        mock_wc_cls.return_value = wc

        wc.entity_tag_assignments.list.return_value = []
        wc.entity_tag_assignments.create.side_effect = RuntimeError("tag error")

        result = apply_share_tags("https://ws.test", "cat", "sch", ["prod"])

        assert result["catalog_tags_applied"] == []
        assert result["schema_tags_applied"] == []
