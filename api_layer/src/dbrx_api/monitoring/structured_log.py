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

# LogRecord reserved attribute names — cannot be passed in ``Logger.log(..., extra=)`` unchanged.
_LOGRECORD_RESERVED_EXTRA = frozenset(
    logging.LogRecord(
        name="",
        level=0,
        pathname="",
        lineno=0,
        msg="",
        args=(),
        exc_info=None,
    ).__dict__.keys()
) | frozenset({"message"})


def _sanitize_extra_for_logrecord(extra: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in (extra or {}).items():
        if k in _LOGRECORD_RESERVED_EXTRA:
            out[f"extra_{k}"] = v
        else:
            out[k] = v
    return out


def _request_context_logging_extra() -> dict[str, Any]:
    """Mirror Loguru ``contextualize`` fields for stdlib class loggers (middleware contextvars)."""
    try:
        from dbrx_api.monitoring.request_context import get_request_context

        ctx = get_request_context()
        out: dict[str, Any] = {}
        if ctx.get("client_ip"):
            out["client_ip"] = ctx["client_ip"]
        if ctx.get("user_identity"):
            out["user_identity"] = ctx["user_identity"]
        if ctx.get("user_agent"):
            out["user_agent"] = ctx["user_agent"]
        if ctx.get("request_path"):
            out["request_path"] = ctx["request_path"]
        rid = ctx.get("request_id") or get_request_id()
        if rid and rid != "-":
            out.setdefault("request_id", rid)
            out.setdefault("jll-request-id", rid)
        return out
    except Exception:
        return {}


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
    """Return a stdlib logger named ``{module_name}.{class_name}`` (EDP SDK style).

    For Loguru-like keyword arguments on log calls, use :func:`get_class_logger` instead.
    """
    return logging.getLogger(f"{module_name}.{class_name}")


class ClassLoggerAdapter(logging.LoggerAdapter):
    """Stdlib adapter: ``info("msg", key=value)`` maps values into ``extra`` for :class:`StructuredFormatter`.

    Merges request context from middleware (same idea as Loguru ``contextualize``). Uses ``stacklevel``
    so ``method`` in JSON reflects the caller, not the adapter.
    """

    merge_request_context: bool

    def __init__(
        self,
        logger: logging.Logger,
        extra: dict[str, Any] | None = None,
        *,
        merge_request_context: bool = True,
    ) -> None:
        super().__init__(logger, extra or {})
        self.merge_request_context = merge_request_context

    def _merged_extra(self, kwargs: dict[str, Any]) -> dict[str, Any]:
        inner = kwargs.pop("extra", None)
        if inner is not None and not isinstance(inner, dict):
            inner = None
        merged: dict[str, Any] = {}
        if self.merge_request_context:
            merged.update(_request_context_logging_extra())
        if self.extra:
            merged.update(self.extra)
        if inner:
            merged.update(inner)
        merged.update(kwargs)
        return _sanitize_extra_for_logrecord(merged)

    @staticmethod
    def _maybe_format_loguru_message(msg: object, args: tuple[Any, ...]) -> tuple[object, tuple[Any, ...]]:
        """Support Loguru-style ``logger.info(\"a {} b\", x)`` (``str.format``), not only %-formatting."""
        if not args or not isinstance(msg, str):
            return msg, args
        if "{" not in msg or "%s" in msg or "%(" in msg:
            return msg, args
        try:
            return msg.format(*args), ()
        except (IndexError, KeyError, ValueError):
            return msg, args

    def log(self, level: int, msg: object, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        if not self.logger.isEnabledFor(level):
            return
        exc_info = kwargs.pop("exc_info", None)
        stack_info = kwargs.pop("stack_info", None)
        stacklevel = kwargs.pop("stacklevel", 1)
        extra = self._merged_extra(kwargs)
        msg, fmt_args = self._maybe_format_loguru_message(msg, args)
        self.logger.log(
            level,
            msg,
            *fmt_args,
            exc_info=exc_info,
            stack_info=stack_info,
            stacklevel=stacklevel + 1,
            extra=extra,
        )

    def success(self, msg: object, *args: Any, **kwargs: Any) -> None:
        """Loguru compatibility: ``success`` is treated as INFO."""
        self.info(msg, *args, **kwargs)

    def opt(self, **options: Any) -> "_ClassLoggerOpt":
        """Minimal Loguru compatibility: ``opt(exception=True).error(...)``."""
        return _ClassLoggerOpt(self, **options)


class _ClassLoggerOpt:
    def __init__(self, base: ClassLoggerAdapter, **options: Any) -> None:
        self._base = base
        self._options = options

    def _exc_kwargs(self, kwargs: dict[str, Any]) -> dict[str, Any]:
        if self._options.get("exception"):
            kwargs.setdefault("exc_info", True)
        return kwargs

    def error(self, msg: object, *args: Any, **kwargs: Any) -> None:
        self._base.error(msg, *args, **self._exc_kwargs(kwargs))

    def warning(self, msg: object, *args: Any, **kwargs: Any) -> None:
        self._base.warning(msg, *args, **self._exc_kwargs(kwargs))

    def info(self, msg: object, *args: Any, **kwargs: Any) -> None:
        self._base.info(msg, *args, **self._exc_kwargs(kwargs))

    def debug(self, msg: object, *args: Any, **kwargs: Any) -> None:
        self._base.debug(msg, *args, **self._exc_kwargs(kwargs))


def get_module_logger(module_name: str, **adapter_kw: Any) -> ClassLoggerAdapter:
    """Module-level adapter (functions, FastAPI handlers); JSON ``logger`` is ``module_name`` (use ``__name__``).

    Same kwargs→``extra`` behavior as :func:`get_class_logger`, without appending a class segment.
    """
    return ClassLoggerAdapter(logging.getLogger(module_name), **adapter_kw)


def get_class_logger(module_name: str, class_name: str, **adapter_kw: Any) -> ClassLoggerAdapter:
    """Per-class logger (EDP SDK pattern). Use as a class attribute::

        class FooService:
            logger = get_class_logger(__name__, \"FooService\")

            def run(self) -> None:
                self.logger.info(\"started\", batch_id=1)
    """
    return ClassLoggerAdapter(get_logger_for_class(module_name, class_name), **adapter_kw)


def log_with_method(
    log: logging.Logger, level: int, message: str, method: str | None = None, **kwargs: Any
) -> None:
    """Log with optional ``method`` in extras."""
    extra = {"method": method} if method else {}
    if kwargs:
        extra.update(kwargs)
    log.log(level, message, extra=extra)
