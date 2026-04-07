"""Guardrails for tenant onboarding email settings binding (regression for NameError confusion)."""

import inspect

from dbrx_api.workflow.orchestrator.tenant_onboarding import _execute_tenant_onboarding


def test_execute_tenant_onboarding_accepts_keyword_only_app_settings() -> None:
    """Merged app settings must be keyword-only so positional drift cannot break the email path."""
    sig = inspect.signature(_execute_tenant_onboarding)
    params = sig.parameters
    assert "app_settings" in params
    p = params["app_settings"]
    assert p.kind == inspect.Parameter.KEYWORD_ONLY
    assert p.default is None or p.default is inspect.Parameter.empty  # optional with default None
