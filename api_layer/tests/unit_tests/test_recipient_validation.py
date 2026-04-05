"""Tests for 3-tier recipient validation in share provisioning.

Validates that recipients referenced in shares (via ``recipients`` or
``recipients_to_add``) are resolved through:

  1. YAML ``recipient`` section
  2. Database (``RecipientRepository.list_by_recipient_name``)
  3. Databricks (``get_recipients`` SDK call)
"""

import json
from contextlib import ExitStack
from typing import Any
from typing import Dict
from typing import List
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid4

import pytest
from dbrx_api.workflow.orchestrator.provisioning import _build_per_share_recipient_context

_P = "dbrx_api.workflow.orchestrator.provisioning"


# ---------------------------------------------------------------------------
# Helper to build a minimal share_pack dict consumed by the orchestrators
# ---------------------------------------------------------------------------


def _make_share_pack(
    *,
    recipients_in_yaml: List[Dict[str, Any]] | None = None,
    shares: List[Dict[str, Any]] | None = None,
) -> Dict[str, Any]:
    """Build a share_pack dict suitable for ``provision_sharepack_new``."""
    config: Dict[str, Any] = {
        "metadata": {
            "version": "1.0",
            "requestor": "test@test.com",
            "project_name": "test_project",
            "business_line": "test_bl",
            "strategy": "NEW",
            "workspace_url": "https://test.azuredatabricks.net/",
            "configurator": "tester",
            "servicenow": "INC000000",
        },
        "recipient": recipients_in_yaml or [],
        "share": shares or [],
    }
    return {
        "share_pack_id": uuid4(),
        "config": json.dumps(config),
    }


def _patch_orchestrator(
    stack: ExitStack,
    *,
    recipient_repo: MagicMock | None = None,
) -> MagicMock:
    """Apply all patches needed to reach Step 3 in ``provision_sharepack_new``.

    Returns the mock recipient_repo so callers can configure DB lookup behaviour.
    """
    repo = recipient_repo or MagicMock()
    if not hasattr(repo, "list_by_recipient_name") or not isinstance(repo.list_by_recipient_name, AsyncMock):
        repo.list_by_recipient_name = AsyncMock(return_value=[])

    tracker_instance = MagicMock(
        update=AsyncMock(),
        complete=AsyncMock(),
        complete_with_warnings=AsyncMock(),
        fail=AsyncMock(),
    )

    stack.enter_context(patch(f"{_P}.validate_metadata", AsyncMock()))
    stack.enter_context(patch(f"{_P}.resolve_metadata_from_db", AsyncMock()))
    stack.enter_context(patch(f"{_P}.auto_resolve_pipelines_for_assets", AsyncMock()))
    stack.enter_context(patch(f"{_P}.validate_job_target_collisions", AsyncMock()))
    stack.enter_context(patch(f"{_P}.validate_sharepack_config", MagicMock()))
    stack.enter_context(patch(f"{_P}.validate_pipeline_source_uniqueness", AsyncMock()))
    stack.enter_context(patch(f"{_P}.propagate_shared_pipeline_configs", MagicMock()))
    stack.enter_context(patch(f"{_P}.StatusTracker", MagicMock(return_value=tracker_instance)))
    stack.enter_context(patch(f"{_P}.RecipientRepository", return_value=repo))
    stack.enter_context(patch(f"{_P}.RecipientActivationTokenRepository", return_value=MagicMock()))
    stack.enter_context(patch(f"{_P}.ShareRepository", return_value=MagicMock()))
    stack.enter_context(patch(f"{_P}.PipelineRepository", return_value=MagicMock()))
    stack.enter_context(patch(f"{_P}.ensure_recipients", AsyncMock(return_value=([], []))))
    stack.enter_context(patch(f"{_P}.ensure_shares", AsyncMock()))
    stack.enter_context(patch(f"{_P}.ensure_pipelines", AsyncMock()))
    stack.enter_context(patch(f"{_P}.refresh_and_attach_pipeline_targets", AsyncMock(return_value=[])))
    stack.enter_context(patch(f"{_P}.apply_deferred_token_operations", MagicMock(return_value=[])))
    stack.enter_context(patch(f"{_P}.persist_recipients_to_db", AsyncMock()))
    stack.enter_context(patch(f"{_P}.persist_activation_tokens_to_db", AsyncMock()))
    stack.enter_context(patch(f"{_P}.persist_shares_to_db", AsyncMock(return_value={})))
    stack.enter_context(patch(f"{_P}.persist_pipelines_to_db", AsyncMock()))
    stack.enter_context(patch(f"{_P}.propagate_share_ids_to_pipelines", AsyncMock()))
    stack.enter_context(patch(f"{_P}.delete_pipelines_for_removed_assets", AsyncMock(return_value=[])))

    return repo


# ---------------------------------------------------------------------------
# _build_per_share_recipient_context (pure function)
# ---------------------------------------------------------------------------


class TestBuildPerShareRecipientContext:
    """Tests for the helper that builds YAML-like error snippets."""

    def test_single_share_with_missing_recipients(self):
        shares = [{"name": "my_share", "recipients": ["a", "b", "c"]}]
        result = _build_per_share_recipient_context(shares, {"a", "c"})
        assert "my_share" in result
        assert "- a" in result
        assert "- c" in result
        assert "- b" not in result

    def test_recipients_to_add_included(self):
        shares = [{"name": "s1", "recipients_to_add": ["x", "y"]}]
        result = _build_per_share_recipient_context(shares, {"y"})
        assert "s1" in result
        assert "- y" in result
        assert "- x" not in result

    def test_no_overlap_returns_empty(self):
        shares = [{"name": "s1", "recipients": ["a"]}]
        result = _build_per_share_recipient_context(shares, {"z"})
        assert result == ""

    def test_multiple_shares(self):
        shares = [
            {"name": "s1", "recipients": ["a", "b"]},
            {"name": "s2", "recipients_to_add": ["b", "c"]},
        ]
        result = _build_per_share_recipient_context(shares, {"b", "c"})
        assert "s1" in result
        assert "s2" in result


# ---------------------------------------------------------------------------
# Provision NEW — Step 3 3-tier validation
# ---------------------------------------------------------------------------


class TestRecipientValidationNew:
    """Test the 3-tier recipient validation inside ``provision_sharepack_new``."""

    @pytest.mark.asyncio
    async def test_recipients_in_yaml_pass_without_db_or_dbrx_call(self):
        """Recipients defined in YAML recipient section need no DB/Databricks check."""
        share_pack = _make_share_pack(
            recipients_in_yaml=[
                {
                    "name": "r1",
                    "type": "D2D",
                    "recipient_databricks_org": "aws:us-east-2:10aad612-926d-4187-99b0-581b269e3f70",
                },
            ],
            shares=[{"name": "s1", "recipients": ["r1"]}],
        )

        with ExitStack() as stack:
            mock_repo = _patch_orchestrator(stack)

            from dbrx_api.workflow.orchestrator.provisioning import provision_sharepack_new

            await provision_sharepack_new(MagicMock(), share_pack)

        mock_repo.list_by_recipient_name.assert_not_called()

    @pytest.mark.asyncio
    async def test_unknown_recipient_found_in_db_passes(self):
        """Recipient not in YAML but present in DB should pass validation."""
        share_pack = _make_share_pack(
            recipients_in_yaml=[],
            shares=[{"name": "s1", "recipients": ["db_recip"]}],
        )

        mock_repo = MagicMock()
        mock_repo.list_by_recipient_name = AsyncMock(
            return_value=[{"recipient_name": "db_recip", "recipient_id": str(uuid4())}],
        )

        with ExitStack() as stack:
            _patch_orchestrator(stack, recipient_repo=mock_repo)

            from dbrx_api.workflow.orchestrator.provisioning import provision_sharepack_new

            await provision_sharepack_new(MagicMock(), share_pack)

        mock_repo.list_by_recipient_name.assert_called_once_with("db_recip")

    @pytest.mark.asyncio
    async def test_unknown_recipient_found_in_databricks_passes(self):
        """Recipient not in YAML or DB but present in Databricks should pass."""
        share_pack = _make_share_pack(
            recipients_in_yaml=[],
            shares=[{"name": "s1", "recipients": ["dbrx_recip"]}],
        )

        mock_repo = MagicMock()
        mock_repo.list_by_recipient_name = AsyncMock(return_value=[])

        dbrx_recipient = MagicMock()
        dbrx_recipient.name = "dbrx_recip"

        with ExitStack() as stack:
            _patch_orchestrator(stack, recipient_repo=mock_repo)
            stack.enter_context(
                patch(
                    "dbrx_api.dltshr.recipient.get_recipients",
                    return_value=dbrx_recipient,
                )
            )

            from dbrx_api.workflow.orchestrator.provisioning import provision_sharepack_new

            await provision_sharepack_new(MagicMock(), share_pack)

    @pytest.mark.asyncio
    async def test_missing_recipient_raises_value_error(self):
        """Recipient not found anywhere should raise ValueError."""
        share_pack = _make_share_pack(
            recipients_in_yaml=[],
            shares=[{"name": "s1", "recipients": ["ghost_recip"]}],
        )

        mock_repo = MagicMock()
        mock_repo.list_by_recipient_name = AsyncMock(return_value=[])

        with ExitStack() as stack:
            _patch_orchestrator(stack, recipient_repo=mock_repo)
            stack.enter_context(patch("dbrx_api.dltshr.recipient.get_recipients", return_value=None))

            from dbrx_api.workflow.orchestrator.provisioning import provision_sharepack_new

            with pytest.raises(ValueError, match="ghost_recip"):
                await provision_sharepack_new(MagicMock(), share_pack)

    @pytest.mark.asyncio
    async def test_recipients_to_add_are_also_validated(self):
        """Recipients listed under ``recipients_to_add`` must also be validated."""
        share_pack = _make_share_pack(
            recipients_in_yaml=[],
            shares=[{"name": "s1", "recipients_to_add": ["add_recip"]}],
        )

        mock_repo = MagicMock()
        mock_repo.list_by_recipient_name = AsyncMock(return_value=[])

        with ExitStack() as stack:
            _patch_orchestrator(stack, recipient_repo=mock_repo)
            stack.enter_context(patch("dbrx_api.dltshr.recipient.get_recipients", return_value=None))

            from dbrx_api.workflow.orchestrator.provisioning import provision_sharepack_new

            with pytest.raises(ValueError, match="add_recip"):
                await provision_sharepack_new(MagicMock(), share_pack)

    @pytest.mark.asyncio
    async def test_mixed_scenario_some_in_db_some_missing(self):
        """When some recipients resolve via DB and others don't, only the missing ones fail."""
        share_pack = _make_share_pack(
            recipients_in_yaml=[],
            shares=[{"name": "s1", "recipients": ["db_ok", "nowhere"]}],
        )

        async def _db_lookup(name):
            if name == "db_ok":
                return [{"recipient_name": "db_ok"}]
            return []

        mock_repo = MagicMock()
        mock_repo.list_by_recipient_name = AsyncMock(side_effect=_db_lookup)

        with ExitStack() as stack:
            _patch_orchestrator(stack, recipient_repo=mock_repo)
            stack.enter_context(patch("dbrx_api.dltshr.recipient.get_recipients", return_value=None))

            from dbrx_api.workflow.orchestrator.provisioning import provision_sharepack_new

            with pytest.raises(ValueError, match="nowhere") as exc_info:
                await provision_sharepack_new(MagicMock(), share_pack)

            assert "db_ok" not in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_error_message_contains_remediation_instructions(self):
        """The ValueError message should guide the user to define the recipient in YAML."""
        share_pack = _make_share_pack(
            recipients_in_yaml=[],
            shares=[{"name": "WD_share", "recipients": ["wd_r1"]}],
        )

        mock_repo = MagicMock()
        mock_repo.list_by_recipient_name = AsyncMock(return_value=[])

        with ExitStack() as stack:
            _patch_orchestrator(stack, recipient_repo=mock_repo)
            stack.enter_context(patch("dbrx_api.dltshr.recipient.get_recipients", return_value=None))

            from dbrx_api.workflow.orchestrator.provisioning import provision_sharepack_new

            with pytest.raises(ValueError) as exc_info:
                await provision_sharepack_new(MagicMock(), share_pack)

            msg = str(exc_info.value)
            assert "NOT found in the database" in msg
            assert "NOT found in Databricks" in msg
            assert "NOT declared in the 'recipient' section" in msg
            assert "recipient:" in msg
            assert "name: wd_r1" in msg
            assert "No shares were created or modified" in msg
