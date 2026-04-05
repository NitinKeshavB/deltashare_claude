"""Tests for share pack completion email reliability."""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid4

import pytest

from dbrx_api.workflow.email.sharepack_notifier import _dedupe_emails_preserve_order
from dbrx_api.workflow.email.sharepack_notifier import notify_sharepack_result
from dbrx_api.workflow.queue.queue_consumer import fail_share_pack_unknown_strategy


def test_dedupe_emails_preserve_order_case_insensitive() -> None:
    """Deduplication keeps first spelling and drops invalid entries."""
    raw = ["a@b.com", "A@b.com", "bad", "", "c@d.com", "c@d.com"]
    assert _dedupe_emails_preserve_order(raw) == ["a@b.com", "c@d.com"]


@pytest.mark.asyncio
async def test_notify_sharepack_uses_contact_email_when_requestor_missing() -> None:
    """Notifier includes contact_email when requestor is absent."""
    sp_id = uuid4()
    share_pack = {
        "share_pack_id": str(sp_id),
        "share_pack_name": "PackOne",
        "config": {
            "metadata": {
                "contact_email": "contact@example.com",
                "business_line": "T1",
            }
        },
    }
    pool = MagicMock()

    mock_tenant = MagicMock()
    mock_tenant.get_by_name = AsyncMock(return_value=None)

    send_mock = AsyncMock(return_value=True)

    with patch("dbrx_api.workflow.db.repository_tenant.TenantRepository", return_value=mock_tenant):
        with patch(
            "dbrx_api.workflow.email.email_service.send_email",
            send_mock,
        ):
            with patch(
                "dbrx_api.workflow.email.email_service.build_sharepack_email",
                return_value=("subj", "<html/>"),
            ):
                ok = await notify_sharepack_result(
                    pool,
                    share_pack,
                    "COMPLETED",
                    "NEW",
                    [],
                )

    assert ok is True
    send_mock.assert_awaited_once()
    call_kw = send_mock.await_args
    assert call_kw is not None
    to_list = call_kw[0][0]
    assert "contact@example.com" in to_list


@pytest.mark.asyncio
async def test_notify_sharepack_skips_send_when_no_valid_recipients(caplog: pytest.LogCaptureFixture) -> None:
    """With no valid addresses, send_email is not called and a warning is logged."""
    sp_id = uuid4()
    share_pack = {
        "share_pack_id": str(sp_id),
        "share_pack_name": "PackEmpty",
        "config": {"metadata": {"requestor": "not-an-email"}},
    }
    pool = MagicMock()
    mock_tenant = MagicMock()
    mock_tenant.get_by_name = AsyncMock(return_value=None)
    send_mock = AsyncMock()

    with patch("dbrx_api.workflow.db.repository_tenant.TenantRepository", return_value=mock_tenant):
        with patch("dbrx_api.workflow.email.email_service.send_email", send_mock):
            ok = await notify_sharepack_result(
                pool,
                share_pack,
                "FAILED",
                "NEW",
                [],
                error_message="x",
            )

    assert ok is False
    send_mock.assert_not_awaited()
    assert "No valid email recipients" in caplog.text


@pytest.mark.asyncio
async def test_notify_sharepack_logs_when_send_email_returns_false(caplog: pytest.LogCaptureFixture) -> None:
    """When SendGrid path returns False, notifier logs and returns False."""
    sp_id = uuid4()
    share_pack = {
        "share_pack_id": str(sp_id),
        "share_pack_name": "PackTwo",
        "config": {"metadata": {"requestor": "r@example.com"}},
    }
    pool = MagicMock()
    mock_tenant = MagicMock()
    mock_tenant.get_by_name = AsyncMock(return_value=None)
    send_mock = AsyncMock(return_value=False)

    with patch("dbrx_api.workflow.db.repository_tenant.TenantRepository", return_value=mock_tenant):
        with patch("dbrx_api.workflow.email.email_service.send_email", send_mock):
            with patch(
                "dbrx_api.workflow.email.email_service.build_sharepack_email",
                return_value=("My Subject", "<html/>"),
            ):
                ok = await notify_sharepack_result(pool, share_pack, "COMPLETED", "NEW", [])

    assert ok is False
    assert "Share pack email was not sent" in caplog.text


@pytest.mark.asyncio
async def test_fail_share_pack_unknown_strategy_calls_notifier() -> None:
    """Queue helper marks FAILED and invokes share pack notifier."""
    sp_id = uuid4()
    row = {
        "share_pack_id": str(sp_id),
        "share_pack_name": "P",
        "config": {"metadata": {"requestor": "u@example.com"}},
        "strategy": "WEIRD",
    }
    repo = MagicMock()
    repo.update_status = AsyncMock()
    repo.get_current = AsyncMock(return_value=row)
    db_pool = MagicMock()

    notify_mock = AsyncMock(return_value=True)

    with patch(
        "dbrx_api.workflow.email.sharepack_notifier.notify_sharepack_result",
        notify_mock,
    ):
        await fail_share_pack_unknown_strategy(db_pool, repo, sp_id, "WEIRD")

    repo.update_status.assert_awaited_once()
    repo.get_current.assert_awaited_once_with(sp_id)
    notify_mock.assert_awaited_once()
    n_args = notify_mock.await_args[0]
    assert n_args[0] is db_pool
    assert n_args[1] is row
    assert n_args[2] == "FAILED"
    assert n_args[3] == "WEIRD"
    assert n_args[4] == []
    assert notify_mock.await_args.kwargs["error_message"] == ("Strategy must be NEW, UPDATE, or DELETE, got: WEIRD")
