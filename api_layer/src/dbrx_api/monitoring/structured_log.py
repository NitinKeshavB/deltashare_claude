"""Structured logging (key-value JSON) for Splunk / observability stacks.

Schema: ``api_layer/documentation/logging-structure.md``.
"""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime
from datetime import timezone
from typing import Any

from dbrx_api.monitoring.request_id_context import get_request_id


def _timestamp_utc_from_record_created(created: float) -> str:
    """UTC ISO timestamp from ``LogRecord.created`` (seconds since epoch)."""
    dt = datetime.fromtimestamp(created, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


# Canonical order per documentation/logging-structure.md (Requests section)
_REQUEST_LOG_KEYS = (
    "timestamp",
    "host",
    "url",
    "request",
    "http_status",
    "jll-request-id",
    "elapsed_time",
    "app_id",
    "app_name",
    "client_info",
)

# Canonical order per docs (Application tracing section); Stacktrace appended when present
_APPLICATION_TRACE_KEYS = (
    "timestamp",
    "thread",
    "severity",
    "logger",
    "method",
    "jll-request-id",
    "message",
    "Stacktrace",
)

_STD_ATTRS = frozenset(
    {
        "name",
        "msg",
        "args",
        "created",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "module",
        "msecs",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "exc_info",
        "exc_text",
        "thread",
        "message",
        "threadName",
        "taskName",
        "asctime",
        "_structured_payload_json",
        "request_log_schema_only",
    }
)

# LogRecord internals / routing keys — never emit as extra top-level JSON fields
_SKIP_EXTRA_TOP_LEVEL = _STD_ATTRS | frozenset({"request_log_schema_only"})


class StructuredFormatter(logging.Formatter):
    """Format log records as a single-line JSON object (Splunk / JSON parsers)."""

    def format(self, record: logging.LogRecord) -> str:
        cached = record.__dict__.get("_structured_payload_json")
        if isinstance(cached, str):
            return cached

        if getattr(record, "request_log_schema_only", None):
            payload: dict[str, Any] = {}
            for k in _REQUEST_LOG_KEYS:
                v = getattr(record, k, None)
                if v is not None:
                    payload[k] = v
            if "timestamp" not in payload:
                payload["timestamp"] = _timestamp_utc_from_record_created(record.created)
            ordered_req = {k: payload[k] for k in _REQUEST_LOG_KEYS if k in payload}
            out = json.dumps(ordered_req)
            record.__dict__["_structured_payload_json"] = out
            return out

        rid = getattr(record, "jll-request-id", None) or get_request_id()
        ts = _timestamp_utc_from_record_created(record.created)
        payload_trace: dict[str, Any] = {
            "timestamp": ts,
            "severity": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.threadName:
            payload_trace["thread"] = record.threadName
        record_method = getattr(record, "method", None) or getattr(record, "Method", None) or record.funcName
        if record_method:
            payload_trace["method"] = record_method
        if rid and rid != "-":
            payload_trace["jll-request-id"] = rid
        if record.exc_info:
            payload_trace["Stacktrace"] = self.formatException(record.exc_info)

        canonical_keys = frozenset(payload_trace.keys())
        additional: dict[str, Any] = {}
        for k, v in record.__dict__.items():
            if k in _SKIP_EXTRA_TOP_LEVEL or v is None:
                continue
            if k in canonical_keys:
                continue
            additional[k] = v

        ordered: dict[str, Any] = {k: payload_trace[k] for k in _APPLICATION_TRACE_KEYS if k in payload_trace}
        for k in sorted(additional.keys()):
            ordered[k] = additional[k]
        out = json.dumps(ordered)
        record.__dict__["_structured_payload_json"] = out
        return out


_setup_done = False


def setup_logging(
    level: int = logging.INFO,
    stream: Any = None,
) -> None:
    """Configure root logger with structured JSON format. Idempotent."""

    global _setup_done
    if _setup_done:
        return
    if stream is None:
        stream = sys.stderr
    root = logging.getLogger()
    if not root.handlers:
        handler = logging.StreamHandler(stream)
        handler.setFormatter(StructuredFormatter())
        root.addHandler(handler)
    root.setLevel(level)
    _setup_done = True


def get_logger(name: str) -> logging.Logger:
    """Return a stdlib logger; use after setup_logging() for JSON lines."""
    return logging.getLogger(name)


def get_logger_for_class(module_name: str, class_name: str) -> logging.Logger:
    """Logger named ``{module_name}.{class_name}``."""
    return logging.getLogger(f"{module_name}.{class_name}")


def log_with_method(
    log: logging.Logger, level: int, message: str, method: str | None = None, **kwargs: Any
) -> None:
    """Log with optional ``method`` in extras."""
    extra = {"method": method} if method else {}
    if kwargs:
        extra.update(kwargs)
    log.log(level, message, extra=extra)
