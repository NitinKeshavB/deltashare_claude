"""Splunk HEC (HTTP Event Collector) logging."""

from __future__ import annotations

import asyncio
import json
import logging
import ssl
import threading
import time
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_HEC_TIMEOUT = 10
MAX_HEC_RETRIES = 4
RETRYABLE_HEC_STATUSES = {408, 429, 500, 502, 503, 504}
DEFAULT_QUEUE_MAX_SIZE = 5000
DEFAULT_BATCH_SIZE = 50
DEFAULT_BATCH_INTERVAL_MS = 500


class SplunkLogger:
    """Splunk HEC logger. Singleton; initialize via initialize_splunk_logger()."""

    _instance: SplunkLogger | None = None

    def __init__(
        self,
        hec_token: str,
        host: str,
        source: str = "deltashare-api",
        sourcetype: str = "edp-api-sdk",
        ssl_verify: bool = True,
        timeout: float = DEFAULT_HEC_TIMEOUT,
    ) -> None:
        if SplunkLogger._instance is not None:
            raise RuntimeError("SplunkLogger is a singleton; use get_splunk_logger()")
        self.hec_token = hec_token
        self.host = host.rstrip("/")
        self.source = source
        self.sourcetype = sourcetype
        self.ssl_verify = ssl_verify
        self.timeout = timeout
        self._session: Any = None
        self._session_lock = asyncio.Lock()
        self._closing = False
        self.queue_max_size = int(DEFAULT_QUEUE_MAX_SIZE)
        self.batch_size = int(DEFAULT_BATCH_SIZE)
        self.batch_interval_s = DEFAULT_BATCH_INTERVAL_MS / 1000.0
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=self.queue_max_size)
        self._worker_task: asyncio.Task | None = None
        self._stats_lock = threading.Lock()
        self._stats: dict[str, Any] = {
            "enqueued_total": 0,
            "sent_total": 0,
            "failed_total": 0,
            "dropped_total": 0,
            "accepted_total": 0,
            "last_success_ts": None,
            "last_error": None,
        }
        self._loop: asyncio.AbstractEventLoop | None = None
        try:
            self._loop = asyncio.get_running_loop()
        except RuntimeError:
            self._loop = None
        if self._loop is not None and self._loop.is_running():
            self._ensure_worker_started(self._loop)
        SplunkLogger._instance = self

    @property
    def _server_uri(self) -> str:
        return f"{self.host}/services/collector/event"

    @property
    def _params(self) -> dict[str, str]:
        return {"sourcetype": self.sourcetype, "source": self.source, "host": self.host}

    def _get_ssl_context(self):
        if self.ssl_verify:
            return True
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return ctx

    async def _get_session(self):
        if self._session is not None and not self._session.closed:
            return self._session
        async with self._session_lock:
            if self._session is not None and not self._session.closed:
                return self._session
            try:
                import aiohttp

                connector = aiohttp.TCPConnector(ssl=self._get_ssl_context())
                self._session = aiohttp.ClientSession(connector=connector)
                return self._session
            except ImportError:
                return None

    def _update_stat(self, key: str, value: int = 1) -> None:
        with self._stats_lock:
            self._stats[key] = int(self._stats.get(key, 0)) + value

    def _set_stat(self, key: str, value: Any) -> None:
        with self._stats_lock:
            self._stats[key] = value

    def _ensure_worker_started(self, loop: asyncio.AbstractEventLoop) -> None:
        if self._worker_task is not None and not self._worker_task.done():
            return
        self._worker_task = loop.create_task(self._worker_loop(), name="splunk-log-worker")

    def _enqueue_on_loop(self, log_dict: dict[str, Any]) -> None:
        if self._closing:
            self._update_stat("dropped_total")
            return
        try:
            self._queue.put_nowait(log_dict)
            self._update_stat("enqueued_total")
        except asyncio.QueueFull:
            self._update_stat("dropped_total")

    def enqueue_event(self, log_dict: dict[str, Any]) -> None:
        if self._closing:
            self._update_stat("dropped_total")
            return
        loop = self.get_loop()
        if loop is None:
            self._update_stat("dropped_total")
            self._set_stat("last_error", "no_event_loop")
            return
        self._ensure_worker_started(loop)
        try:
            loop.call_soon_threadsafe(self._enqueue_on_loop, log_dict)
        except RuntimeError:
            self._update_stat("dropped_total")
            self._set_stat("last_error", "loop_not_running")

    async def _post_batch(
        self, session, batch: list[dict[str, Any]], timeout, headers
    ) -> tuple[bool, str | None]:
        payload = "\n".join(json.dumps({"event": event}) for event in batch)
        async with session.post(
            self._server_uri,
            data=payload,
            headers=headers,
            params=self._params,
            timeout=timeout,
        ) as response:
            text = await response.text()
            if response.status not in (200, 201):
                return False, f"status={response.status} body={text[:200]}"
            try:
                body = json.loads(text) if text else {}
            except Exception:
                body = {}
            code = body.get("code")
            if code not in (None, 0):
                return False, f"status={response.status} hec_code={code} body={text[:200]}"
            return True, None

    async def _send_batch(self, batch: list[dict[str, Any]]) -> bool:
        if self._closing and not batch:
            return True
        try:
            import aiohttp
        except ImportError:
            self._set_stat("last_error", "aiohttp_not_installed")
            logger.warning("aiohttp not installed; Splunk log skipped.")
            return False

        session = await self._get_session()
        if session is None:
            self._set_stat("last_error", "session_not_available")
            return False

        headers = {
            "Authorization": f"Splunk {self.hec_token}",
            "Content-Type": "application/json",
        }
        timeout = aiohttp.ClientTimeout(total=self.timeout)

        for attempt in range(1, MAX_HEC_RETRIES + 1):
            try:
                ok, error_msg = await self._post_batch(session, batch, timeout, headers)
                if ok:
                    self._update_stat("accepted_total", len(batch))
                    self._set_stat("last_success_ts", int(time.time()))
                    return True
                if error_msg and (
                    "status=429" in error_msg
                    or any(f"status={s}" in error_msg for s in RETRYABLE_HEC_STATUSES)
                ):
                    if attempt < MAX_HEC_RETRIES:
                        await asyncio.sleep(0.1 * (2 ** (attempt - 1)))
                        continue
                self._set_stat("last_error", error_msg or "hec_post_failed")
                logger.warning("Splunk HEC returned %s", error_msg or "unknown_error")
                return False
            except Exception as e:
                if attempt < MAX_HEC_RETRIES:
                    if self._session is not None and not self._session.closed:
                        await self._session.close()
                    self._session = None
                    session = await self._get_session()
                    if session is None:
                        self._set_stat("last_error", "session_recreate_failed")
                        return False
                    await asyncio.sleep(0.1 * (2 ** (attempt - 1)))
                    continue
                self._set_stat("last_error", str(e))
                logger.warning("Failed to send log batch to Splunk: %s", e, exc_info=True)
                return False
        return False

    async def _worker_loop(self) -> None:
        while True:
            if self._closing and self._queue.empty():
                return
            try:
                first = await asyncio.wait_for(self._queue.get(), timeout=0.5)
            except TimeoutError:
                continue

            batch = [first]
            start = time.monotonic()
            while len(batch) < self.batch_size:
                remaining = self.batch_interval_s - (time.monotonic() - start)
                if remaining <= 0:
                    break
                try:
                    item = await asyncio.wait_for(self._queue.get(), timeout=remaining)
                    batch.append(item)
                except TimeoutError:
                    break

            sent_ok = await self._send_batch(batch)
            if sent_ok:
                self._update_stat("sent_total", len(batch))
            else:
                self._update_stat("failed_total", len(batch))

            for _ in batch:
                self._queue.task_done()

    def get_loop(self) -> asyncio.AbstractEventLoop | None:
        if self._loop is not None and self._loop.is_running():
            self._ensure_worker_started(self._loop)
            return self._loop
        try:
            loop = asyncio.get_running_loop()
            self._loop = loop
            self._ensure_worker_started(loop)
            return loop
        except RuntimeError:
            return None

    def get_stats(self) -> dict[str, Any]:
        with self._stats_lock:
            stats = dict(self._stats)
        stats["queue_depth"] = self._queue.qsize()
        stats["queue_max_size"] = self.queue_max_size
        stats["worker_running"] = bool(self._worker_task and not self._worker_task.done())
        stats["batch_size"] = self.batch_size
        stats["batch_interval_ms"] = int(self.batch_interval_s * 1000)
        return stats


async def close_splunk_logger() -> None:
    if SplunkLogger._instance is None:
        return
    logger_instance = SplunkLogger._instance
    logger_instance._closing = True
    try:
        await asyncio.wait_for(logger_instance._queue.join(), timeout=5.0)
    except TimeoutError:
        logger.warning("Timed out waiting for pending Splunk queue to drain during shutdown.")
    if logger_instance._worker_task is not None:
        try:
            await asyncio.wait_for(logger_instance._worker_task, timeout=2.0)
        except TimeoutError:
            logger.warning("Timed out waiting for Splunk worker task to stop.")
    if logger_instance._session is not None and not logger_instance._session.closed:
        await logger_instance._session.close()
        logger_instance._session = None


def resolve_splunk_hec_source(
    explicit_source: str | None,
    *,
    hec_token: str | None,
    dd_service: str,
    environment: str,
) -> str | None:
    """Splunk HEC ``source``: use ``SPLUNK_SOURCE`` when set; else ``{dd_service}-{ENVIRONMENT}`` if HEC is on.

    When ``splunk_hec_token`` is unset, returns the explicit source only (typically unused).
    ``ENVIRONMENT`` falls back to ``local`` when empty so local dev still gets a stable source name.
    """
    explicit = (explicit_source or "").strip()
    if explicit:
        return explicit
    if not (hec_token or "").strip():
        return None
    env_label = (environment or "").strip() or "local"
    svc = (dd_service or "").strip() or "deltashare-api"
    return f"{svc}-{env_label}"


def initialize_splunk_logger(
    hec_token: str,
    host: str,
    source: str,
    sourcetype: str = "edp-api-sdk",
    ssl_verify: bool = False,
    timeout: float = DEFAULT_HEC_TIMEOUT,
) -> SplunkLogger:
    src = (source or "").strip()
    if not src:
        raise ValueError(
            "Splunk HEC requires a non-empty source; set SPLUNK_SOURCE or ENVIRONMENT + dd_service "
            "(default source is {dd_service}-{ENVIRONMENT})."
        )
    if SplunkLogger._instance is not None:
        return SplunkLogger._instance
    return SplunkLogger(
        hec_token=hec_token,
        host=host,
        source=src,
        sourcetype=sourcetype,
        ssl_verify=ssl_verify,
        timeout=timeout,
    )


def get_splunk_logger() -> SplunkLogger:
    if SplunkLogger._instance is None:
        raise RuntimeError("SplunkLogger not initialized; call initialize_splunk_logger() first")
    return SplunkLogger._instance


def get_splunk_stats() -> dict[str, Any]:
    if SplunkLogger._instance is None:
        return {"initialized": False}
    stats = SplunkLogger._instance.get_stats()
    stats["initialized"] = True
    return stats


def reset_splunk_logger() -> None:
    """Reset singleton state. For tests only."""
    SplunkLogger._instance = None
