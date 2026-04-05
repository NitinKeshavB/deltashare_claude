"""Forward structured JSON logs to Splunk HEC."""

from __future__ import annotations

import json
import logging
import traceback
from typing import Any

from dbrx_api.monitoring.structured_log import StructuredFormatter

logger = logging.getLogger(__name__)
_formatter = StructuredFormatter()
_SPLUNK_EXCLUDED_LOGGERS = {
    "uvicorn.access",
}
_SPLUNK_ALLOWED_LOGGER_PREFIXES = (
    "dbrx_api",
)
_SPLUNK_SKIP_PREFIXES = (
    "dbrx_api.monitoring.splunk",
    "dbrx_api.monitoring.forwarding",
)


def get_traceback_str(exc: BaseException) -> str:
    return "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))


def _to_structured_payload(record: logging.LogRecord) -> dict[str, Any] | None:
    try:
        return json.loads(_formatter.format(record))
    except Exception:
        return None


class SplunkForwardingHandler(logging.Handler):
    """Forwards structured records to Splunk (INFO+)."""

    def emit(self, record: logging.LogRecord) -> None:
        if record.levelno < logging.INFO:
            return
        if not any(record.name.startswith(prefix) for prefix in _SPLUNK_ALLOWED_LOGGER_PREFIXES):
            return
        if record.name in _SPLUNK_EXCLUDED_LOGGERS:
            return
        if any(record.name.startswith(p) for p in _SPLUNK_SKIP_PREFIXES):
            return
        payload = _to_structured_payload(record)
        if payload is None:
            return

        try:
            from dbrx_api.monitoring.splunk import get_splunk_logger

            splunk_logger = get_splunk_logger()
        except RuntimeError:
            return

        try:
            splunk_logger.enqueue_event(payload)
        except Exception:
            logger.debug("Failed forwarding log to Splunk queue", exc_info=True)


def install_splunk_forwarder() -> None:
    handler = SplunkForwardingHandler()

    root = logging.getLogger()
    if not any(isinstance(h, SplunkForwardingHandler) for h in root.handlers):
        root.addHandler(handler)

    for logger_name in ("uvicorn.error",):
        target = logging.getLogger(logger_name)
        if target.propagate:
            continue
        if any(isinstance(h, SplunkForwardingHandler) for h in target.handlers):
            continue
        target.addHandler(handler)


def log_structured_event(log_dict: dict[str, Any], level: str = "info") -> None:
    log_level = getattr(logging, str(level).upper(), logging.INFO)
    msg = str(log_dict.get("message") or log_dict.get("Type") or "event")
    extra = {k: v for k, v in log_dict.items() if k != "message"}
    logger.log(log_level, msg, extra=extra)
