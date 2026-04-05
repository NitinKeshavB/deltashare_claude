import json
import logging
import os
import sys
import traceback
from typing import Any
from typing import Optional

import loguru
from dbrx_api.monitoring.request_id_context import get_request_id
from dbrx_api.monitoring.structured_log import StructuredFormatter
from fastapi import Request
from fastapi import Response
from loguru import logger

try:
    from dbrx_api.monitoring.azure_blob_handler import AzureBlobLogHandler
except ImportError:
    AzureBlobLogHandler = None

try:
    from dbrx_api.monitoring.postgresql_handler import PostgreSQLLogHandler
except ImportError:
    PostgreSQLLogHandler = None

_azure_blob_handler: Optional[Any] = None
_postgresql_handler: Optional[Any] = None

# LogRecord reserved names — cannot be passed in logging.Logger.log(..., extra=).
_LOGRECORD_RESERVED = frozenset(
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


class _FlushingStreamHandler(logging.StreamHandler):
    def emit(self, record: logging.LogRecord) -> None:
        super().emit(record)
        self.flush()


def _sanitize_stdlib_extra(extra: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in (extra or {}).items():
        if k in _LOGRECORD_RESERVED:
            out[f"extra_{k}"] = v
        else:
            out[k] = v
    return out


def _loguru_level_to_logging(levelno: int) -> int:
    if levelno >= 50:
        return logging.CRITICAL
    if levelno >= 40:
        return logging.ERROR
    if levelno >= 30:
        return logging.WARNING
    if levelno >= 20:
        return logging.INFO
    return logging.DEBUG


def _stdlib_sink(message: Any) -> None:
    """Forward Loguru records to stdlib so StructuredFormatter emits EDP JSON on stdout."""
    record = message.record
    log = logging.getLogger(record["name"])
    lvl = _loguru_level_to_logging(record["level"].no)
    extra = _sanitize_stdlib_extra(dict(record["extra"]))
    # Stdlib LogRecord.funcName would be ``_stdlib_sink``; preserve the real call site from Loguru.
    if "method" not in extra:
        caller_fn = record.get("function")
        if caller_fn:
            extra["method"] = caller_fn
    rid = get_request_id()
    if rid and rid != "-":
        extra.setdefault("jll-request-id", rid)
    exc = record["exception"]
    msg = str(record["message"])
    try:
        if exc:
            log.log(lvl, msg, extra=extra, exc_info=exc)
        else:
            log.log(lvl, msg, extra=extra)
    except (TypeError, ValueError, KeyError):
        log.log(lvl, msg)


def _parse_log_level(name: str) -> int:
    level = logging.getLevelNamesMapping().get(name.upper())
    if level is not None:
        return level
    return logging.INFO


def _ensure_structured_stdout(log_level: int) -> None:
    root = logging.getLogger()
    has_structured = any(isinstance(getattr(h, "formatter", None), StructuredFormatter) for h in root.handlers)
    if not has_structured:
        handler = _FlushingStreamHandler(sys.stdout)
        handler.setFormatter(StructuredFormatter())
        root.addHandler(handler)
    root.setLevel(log_level)


def _format_loguru_blob_line(record: "loguru.Record") -> str:
    extra = record["extra"]
    extra_s = json.dumps(extra, default=str) if extra else "{}"
    base = (
        f"{record['time'].strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]} | "
        f"{record['level'].name:<8} | {record['name']}:{record['function']}:{record['line']} | "
        f"{record['message']} | {extra_s}"
    )
    if record["exception"]:
        st = get_formatted_stacktrace(record["exception"], replace_newline_character_with_carriage_return=False)
        return base + "\n" + st
    return base + "\n"


def configure_logger(
    dd_service: str,
    enable_blob_logging: bool = False,
    azure_storage_url: Optional[str] = None,
    azure_storage_sas_url: Optional[str] = None,
    azure_storage_connection_string: Optional[str] = None,
    blob_container: str = "logging",
    enable_postgresql_logging: bool = False,
    postgresql_connection_string: Optional[str] = None,
    postgresql_table: str = "application_logs",
    postgresql_min_level: str = "WARNING",
    dd_env: Optional[str] = None,
    log_level: str = "INFO",
    splunk_hec_token: Optional[str] = None,
    splunk_host: str = "https://http-inputs-jll.splunkcloud.com",
    splunk_source: Optional[str] = None,
    splunk_sourcetype: str = "edp-api-sdk",
    splunk_ssl_verify: bool = False,
) -> None:
    """Wire Loguru to stdlib JSON stdout, optional Splunk HEC, Azure/PostgreSQL sinks.

    When ``splunk_hec_token`` is set and ``splunk_source`` is unset, HEC source defaults to
    ``{dd_service}-{ENVIRONMENT}`` (see ``splunk.resolve_splunk_hec_source``).
    """
    global _azure_blob_handler, _postgresql_handler

    logging.getLogger("azure").setLevel(logging.WARNING)
    logging.getLogger("azure.identity").setLevel(logging.ERROR)
    logging.getLogger("azure.core").setLevel(logging.ERROR)
    logging.getLogger("azure.core.pipeline.policies").setLevel(logging.ERROR)

    level_int = _parse_log_level(log_level)
    _ensure_structured_stdout(level_int)

    splunk_log = logging.getLogger(__name__)
    token_ok = bool(splunk_hec_token and splunk_hec_token.strip())
    if token_ok:
        try:
            from dbrx_api.monitoring.forwarding import install_splunk_forwarder
            from dbrx_api.monitoring.splunk import initialize_splunk_logger
            from dbrx_api.monitoring.splunk import resolve_splunk_hec_source

            _hec_source = resolve_splunk_hec_source(
                splunk_source,
                hec_token=splunk_hec_token,
                dd_service=dd_service,
                environment=os.getenv("ENVIRONMENT", ""),
            )
            initialize_splunk_logger(
                hec_token=splunk_hec_token.strip(),
                host=splunk_host,
                source=_hec_source or "",
                sourcetype=splunk_sourcetype,
                ssl_verify=splunk_ssl_verify,
            )
            install_splunk_forwarder()
            splunk_log.info(
                "Splunk HEC forwarding initialized (host=%s, source=%s, sourcetype=%s)",
                splunk_host,
                (_hec_source or "").strip(),
                splunk_sourcetype,
            )
        except ValueError as e:
            splunk_log.warning("Splunk HEC not started (app continues): %s", e)
        except Exception as e:
            splunk_log.warning("Splunk HEC not started (app continues): %s", e, exc_info=True)
    else:
        splunk_log.info("Splunk HEC forwarding disabled (no splunk_hec_token)")

    logger.remove()

    logger.add(
        sink=_stdlib_sink,
        diagnose=False,
        level=log_level,
    )

    has_blob_auth = azure_storage_sas_url or azure_storage_connection_string or azure_storage_url
    if enable_blob_logging and has_blob_auth:
        try:
            if AzureBlobLogHandler is None:
                logger.warning("AzureBlobLogHandler not available - blob logging disabled")
            else:
                _azure_blob_handler = AzureBlobLogHandler(
                    storage_account_url=azure_storage_url,
                    container_name=blob_container,
                    sas_url=azure_storage_sas_url,
                    connection_string=azure_storage_connection_string,
                )
                logger.add(
                    sink=_azure_blob_handler.sink,
                    format=_format_loguru_blob_line,
                    level="INFO",
                )
                logger.info(
                    "Azure Blob Storage logging enabled",
                    container=blob_container,
                    storage_account=azure_storage_url,
                )
        except Exception as e:
            logger.warning(f"Failed to initialize Azure Blob Storage logging: {e}")
    elif enable_blob_logging:
        logger.warning(
            "Azure Blob Storage logging disabled: missing storage_url, sas_url, or connection_string",
            storage_url_provided=bool(azure_storage_url),
            sas_url_provided=bool(azure_storage_sas_url),
            connection_string_provided=bool(azure_storage_connection_string),
        )

    if enable_postgresql_logging and postgresql_connection_string:
        try:
            if PostgreSQLLogHandler is None:
                logger.warning("PostgreSQLLogHandler not available - PostgreSQL logging disabled")
            else:
                _postgresql_handler = PostgreSQLLogHandler(
                    connection_string=postgresql_connection_string,
                    table_name=postgresql_table,
                    min_level=postgresql_min_level,
                )

                logger.add(
                    sink=_postgresql_handler.sink,
                    format=_format_loguru_blob_line,
                    level=postgresql_min_level,
                )
                logger.info(
                    "PostgreSQL logging enabled (pool will initialize on first log)",
                    table=postgresql_table,
                    min_level=postgresql_min_level,
                )
        except Exception as e:
            logger.warning(f"Failed to initialize PostgreSQL logging: {e}")


def get_formatted_stacktrace(loguru_record_exception, replace_newline_character_with_carriage_return: bool) -> str:
    exc_type, exc_value, exc_traceback = loguru_record_exception
    stacktrace_: list[str] = traceback.format_exception(exc_type, exc_value, exc_traceback)
    stacktrace: str = "".join(stacktrace_)
    if replace_newline_character_with_carriage_return:
        stacktrace = stacktrace.replace("\n", "\r")
    return stacktrace


def log_request_info(request: Request):
    request_info = {
        "method": request.method,
        "path": request.url.path,
        "query_params": dict(request.query_params.items()),
        "path_params": dict(request.path_params.items()),
        "headers": dict(request.headers.items()),
        "base_url": str(request.base_url),
        "url": str(request.url),
        "client": str(request.client),
        "server": str(request.scope.get("server", "unknown")),
        "cookies": dict(request.cookies.items()),
    }
    logger.debug("Request received", http_request=request_info)


def log_response_info(response: Response):
    response_info = {
        "status_code": response.status_code,
        "headers": dict(response.headers.items()),
    }
    logger.debug("Response sent", http_response=response_info)
