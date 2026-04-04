"""Datadog APM (tracing) via ddtrace. Call enable_datadog_apm() once at application startup.

Deployment environment for trace tagging is ``ENVIRONMENT`` only (e.g. ``dev`` / ``prod``).
When non-empty, it is copied into ``DD_ENV`` so ddtrace and the agent see the standard variable.
Do not use ``DD_ENV`` as a separate source of truth for this application.
"""

from __future__ import annotations

import logging
import os

logger = logging.getLogger(__name__)


def enable_datadog_apm(
    *,
    dd_service: str | None = None,
    dd_trace_enabled: bool | None = None,
    dd_api_key: str | None = None,
) -> bool:
    """Enable Datadog APM (ddtrace.patch_all()). Call once at app startup.

    Returns True if ddtrace was patched, False if ddtrace is not installed or service name is unset.
    """
    service = dd_service if dd_service is not None else os.getenv("DD_SERVICE", "")
    env = os.getenv("ENVIRONMENT", "").strip()
    trace_enabled = (
        dd_trace_enabled
        if dd_trace_enabled is not None
        else os.getenv("DD_TRACE_ENABLED", "true").lower() in ("true", "1", "yes")
    )
    api_key = dd_api_key if dd_api_key is not None else os.getenv("DD_API_KEY", "")

    if service:
        os.environ["DD_SERVICE"] = service
    if env:
        os.environ["DD_ENV"] = env
    if api_key:
        os.environ["DD_API_KEY"] = api_key

    if not service:
        logger.warning("DD_SERVICE not set; Datadog APM not enabled")
        return False
    try:
        import ddtrace

        if not trace_enabled:
            logger.warning(
                "DD_TRACE_ENABLED disables tracing; ddtrace.patch_all was not called (set DD_TRACE_ENABLED=true)"
            )
            return False
        if not api_key:
            logger.warning(
                "DD_API_KEY is not set. APM may not export traces unless a Datadog Agent/extension is configured."
            )
        ddtrace.patch_all()
        logger.info("Datadog APM enabled (ddtrace.patch_all)")
        return True
    except ImportError:
        logger.warning(
            "ddtrace is not installed; Datadog APM disabled. "
            "Install the [datadog] optional dependency (ddtrace) in the container image."
        )
        return False
