"""Tests for workflow DB notification email recovery."""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from dbrx_api.workflow.db.pipeline_notification_recovery import recover_notification_emails_from_db


@pytest.mark.asyncio
async def test_recover_notification_emails_from_structured_notification_list() -> None:
    """Parse JSONB-style notification_list dict into flat emails."""
    repo = MagicMock()
    repo.list_by_pipeline_name = AsyncMock(
        return_value=[
            {
                "notification_list": {
                    "on_failure": ["a@example.com"],
                    "on_success": ["b@example.com"],
                }
            }
        ]
    )

    emails = await recover_notification_emails_from_db("my-pipe", repo)

    assert set(emails) == {"a@example.com", "b@example.com"}
