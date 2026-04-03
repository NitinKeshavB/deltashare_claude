"""Request ID (jll-request-id) context for structured logs.
"""

from __future__ import annotations

from contextvars import ContextVar

_request_id_ctx: ContextVar[str] = ContextVar("jll_request_id", default="-")


def set_request_id(request_id: str) -> None:
    """Set request ID (jll-request-id) for the current async/task context."""

    _request_id_ctx.set(request_id)


def get_request_id() -> str:
    """Get request ID (jll-request-id) for the current async/task context."""

    return _request_id_ctx.get()
