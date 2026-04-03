"""Tests for D2O activation email HTML builder (SendGrid body)."""

from __future__ import annotations

import pytest

from dbrx_api.workflow.email.email_service import _resolve_d2o_event_style
from dbrx_api.workflow.email.email_service import build_d2o_activation_email


_LABELS = {
    "NEW": ("New Recipient Created", "&#127381; NEW", "#16a34a", "#f0fdf4", "#bbf7d0"),
    "ROTATED": ("Token Rotated", "&#128260; ROTATED", "#d97706", "#fffbeb", "#fde68a"),
    "EXTENDED": ("Token Expiry Extended", "&#9200; EXTENDED", "#2563eb", "#eff6ff", "#bfdbfe"),
    "UPDATED": ("Recipient Updated", "&#128295; UPDATED", "#7c3aed", "#f5f3ff", "#ddd6fe"),
}


def test_build_d2o_activation_email__new_event() -> None:
    """NEW maps to new-recipient styling and includes activation URL in HTML."""
    subj, html = build_d2o_activation_email(
        recipient_name="r1",
        activation_url="https://example.com/activate/token",
        token_expiry="April 15, 2026 at 14:00 UTC",
        shares=[],
        share_assets=[],
        requestor="u@jll.com",
        event_type="NEW",
    )
    assert "New Recipient Created" in subj
    assert "r1" in subj
    assert "https://example.com/activate/token" in html


@pytest.mark.parametrize(
    "event_type,fragment",
    [
        ("ROTATED", "Token Rotated"),
        ("EXTENDED", "Token Expiry Extended"),
        ("UPDATED", "Recipient Updated"),
    ],
)
def test_build_d2o_activation_email__known_events(event_type: str, fragment: str) -> None:
    """ROTATED / EXTENDED / UPDATED appear in subject line."""
    subj, html = build_d2o_activation_email(
        recipient_name="r2",
        activation_url="https://example.com/x",
        token_expiry=None,
        shares=["S1"],
        share_assets=["c.s.t"],
        requestor="req@jll.com",
        event_type=event_type,
    )
    assert fragment in subj
    assert "S1" in html
    assert "c.s.t" in html


def test_build_d2o_activation_email__normalizes_whitespace() -> None:
    """Leading/trailing space and case do not break lookup."""
    subj, _ = build_d2o_activation_email(
        recipient_name="r",
        activation_url="https://example.com/",
        token_expiry=None,
        shares=[],
        share_assets=[],
        requestor="",
        event_type="  new  ",
    )
    assert "New Recipient Created" in subj


def test_build_d2o_activation_email__unknown_event_falls_back_to_updated() -> None:
    """Unknown event_type uses UPDATED styling (no crash)."""
    subj, html = build_d2o_activation_email(
        recipient_name="r3",
        activation_url="https://example.com/y",
        token_expiry=None,
        shares=[],
        share_assets=[],
        requestor="",
        event_type="D2O_ACTIVATION_BOGUS",
    )
    assert "Recipient Updated" in subj
    assert "https://example.com/y" in html


def test_build_d2o_activation_email__fallback_when_body_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """If the rich template fails, a minimal HTML body is still returned."""
    from dbrx_api.workflow.email import email_service as es

    def _boom(**kwargs: object) -> tuple[str, str]:
        raise RuntimeError("template failure")

    monkeypatch.setattr(es, "_build_d2o_activation_email_body", _boom)
    subj, html = build_d2o_activation_email(
        recipient_name="bad&lt;",
        activation_url="https://host/?a=1&b=2",
        token_expiry=None,
        shares=[],
        share_assets=[],
        requestor="",
        event_type="NEW",
    )
    assert "bad&lt;" in subj or "bad" in subj
    assert "template failure" not in html
    assert "&amp;" in html or "https://host/" in html


def test_resolve_d2o_event_style__bad_tuple_in_dict_fallback() -> None:
    """Malformed dict value is ignored in favor of UPDATED tuple."""
    broken = dict(_LABELS)
    broken["NEW"] = ("only", "three", "items")  # type: ignore[assignment]
    desc, badge, color, bg, border = _resolve_d2o_event_style("NEW", broken)
    assert desc == "Recipient Updated"
    assert badge == "&#128295; UPDATED"
    assert len({color, bg, border}) == 3
