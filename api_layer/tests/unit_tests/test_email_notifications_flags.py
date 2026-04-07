"""Tests for notification flag resolution (merged Settings)."""

import os
from unittest.mock import MagicMock
from unittest.mock import patch

from dbrx_api.workflow.email.email_service import notifications_runtime_flags


def test_notifications_runtime_flags_when_settings_passed_ignores_raw_env_for_effective() -> None:
    """Effective enable flag follows Settings only when instance is passed."""
    settings = MagicMock()
    settings.enable_notifications = True
    settings.sendgrid_api_key = "sg"
    settings.notification_from_email = "noreply@example.com"

    with patch.dict(
        os.environ,
        {"ENABLE_NOTIFICATIONS": "false", "enable_notifications": "false"},
        clear=False,
    ):
        flags = notifications_runtime_flags(settings)

    assert flags["enable_notifications_effective"] is True
    assert flags["enable_notifications_settings"] is True


def test_notifications_runtime_flags_when_settings_false_despite_env_true() -> None:
    """Explicit merged Settings=false wins over truthy process env for effective flag."""
    settings = MagicMock()
    settings.enable_notifications = False
    settings.sendgrid_api_key = None
    settings.notification_from_email = "x@y.com"

    with patch.dict(
        os.environ,
        {"ENABLE_NOTIFICATIONS": "true"},
        clear=False,
    ):
        flags = notifications_runtime_flags(settings)

    assert flags["enable_notifications_effective"] is False
