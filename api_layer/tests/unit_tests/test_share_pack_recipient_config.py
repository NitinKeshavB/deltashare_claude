"""Tests for share pack ``RecipientConfig`` edge cases."""

import pytest
from dbrx_api.workflow.models.share_pack import RecipientConfig


class TestRecipientConfigOptionalEmail:
    """D2O recipients may omit ``recipient``; validator must accept None/blank."""

    def test__d2o_omitted_recipient_ok(self) -> None:
        """No ``recipient`` key should not raise (D2O with IPs only)."""
        r = RecipientConfig(
            name="d2o_only",
            type="D2O",
            recipient_ips_to_add=["203.0.113.1"],
        )
        assert r.recipient is None

    def test__d2o_empty_recipient_string_ok(self) -> None:
        """Explicit empty or whitespace ``recipient`` normalizes to None."""
        r = RecipientConfig(
            name="d2o_blank",
            type="D2O",
            recipient="   ",
            recipient_ips_to_add=["203.0.113.2"],
        )
        assert r.recipient is None

    def test__d2o_valid_recipient_preserved(self) -> None:
        """Non-empty valid email is kept (stripped)."""
        r = RecipientConfig(
            name="d2o_email",
            type="D2O",
            recipient="  ops@example.com ",
            recipient_ips_to_add=["203.0.113.3"],
        )
        assert r.recipient == "ops@example.com"

    def test__d2o_invalid_recipient_rejected(self) -> None:
        """Non-empty string without @ is invalid."""
        with pytest.raises(ValueError, match="Invalid recipient email"):
            RecipientConfig(
                name="d2o_bad",
                type="D2O",
                recipient="not-an-email",
                recipient_ips_to_add=["203.0.113.4"],
            )
