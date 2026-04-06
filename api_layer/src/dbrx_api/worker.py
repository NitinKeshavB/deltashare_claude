"""Standalone queue consumer worker process.

Launched alongside uvicorn from startup.sh. Never runs HTTP — only drains
the Azure Storage Queue and provisions share packs / tenant packs.

If this process exits for ANY reason, startup.sh detects it via ``wait -n``
and exits the entire container (both uvicorn and worker die), forcing Azure
to restart the instance. This prevents silent queue starvation.

Usage:
    python -m dbrx_api.worker
"""

import asyncio
import os
import signal
import sys

from loguru import logger


async def main():
    """Initialize settings, logging, DB pool, queue client, and run consumer."""
    # 1. Load settings (same env vars / .env as create_app)
    from dbrx_api.settings import Settings

    settings = Settings()

    # 2. Configure logger — same sinks as API but with distinct dd_service
    from dbrx_api.monitoring.logger import configure_logger

    configure_logger(
        dd_service="deltashare-worker",
        enable_blob_logging=settings.enable_blob_logging,
        azure_storage_url=settings.azure_storage_account_url,
        azure_storage_sas_url=settings.azure_storage_sas_url,
        azure_storage_connection_string=settings.azure_storage_connection_string,
        blob_container=settings.azure_storage_logs_container,
        enable_postgresql_logging=settings.enable_postgresql_logging,
        postgresql_connection_string=settings.postgresql_connection_string,
        postgresql_table=settings.postgresql_log_table,
        postgresql_min_level=settings.postgresql_min_log_level,
        dd_env=os.getenv("ENVIRONMENT", "").strip() or None,
        log_level=os.getenv("LOG_LEVEL", "INFO"),
        splunk_hec_token=settings.splunk_hec_token,
        splunk_host=settings.splunk_host,
        splunk_source=settings.splunk_source,
        splunk_sourcetype=settings.splunk_sourcetype,
        splunk_ssl_verify=settings.splunk_ssl_verify,
    )

    logger.info("Queue worker starting", pid=os.getpid())

    # 3. Validate required settings
    if not settings.enable_workflow or not settings.domain_db_connection_string:
        logger.critical(
            "Workflow not enabled (enable_workflow=false or domain_db_connection_string not set) — exiting worker",
            enable_workflow=settings.enable_workflow,
            domain_db_configured=bool(settings.domain_db_connection_string),
        )
        sys.exit(1)

    if not settings.azure_queue_connection_string:
        logger.critical(
            "Azure queue not configured (azure_queue_connection_string not set) — exiting worker",
        )
        sys.exit(1)

    from dbrx_api.workflow.email.email_service import notifications_runtime_flags

    _nf = notifications_runtime_flags(settings)
    logger.info(
        "Worker notification and workflow config snapshot",
        enable_workflow=settings.enable_workflow,
        domain_db_configured=bool(settings.domain_db_connection_string),
        azure_queue_configured=bool(settings.azure_queue_connection_string),
        enable_notifications_effective=_nf["enable_notifications_effective"],
        enable_notifications_settings=_nf["enable_notifications_settings"],
        enable_notifications_env_raw=_nf["enable_notifications_env_raw"],
        enable_notifications_env_appsetting_set=_nf["enable_notifications_env_appsetting_set"],
        sendgrid_configured_effective=_nf["sendgrid_configured_effective"],
        sendgrid_key_settings_configured=_nf["sendgrid_key_settings_configured"],
        settings_load_error=_nf["settings_load_error"],
        notification_from_email=_nf["notification_from_email_resolved"],
    )

    # 4. Initialize DB pool
    from dbrx_api.workflow.db.pool import DomainDBPool

    db_pool = DomainDBPool(settings.domain_db_connection_string)
    await db_pool.initialize()
    logger.success("Worker DB pool initialized")

    # 5. Initialize queue client
    from dbrx_api.workflow.queue.queue_client import SharePackQueueClient

    queue_client = SharePackQueueClient(
        settings.azure_queue_connection_string,
        settings.azure_queue_name,
    )
    logger.info("Worker queue client initialized", queue_name=settings.azure_queue_name)

    # Resolve orchestrator imports before dequeuing (avoids first-message import races).
    import dbrx_api.workflow.orchestrator.provisioning as _provisioning_warmup  # noqa: F401
    import dbrx_api.workflow.orchestrator.provisioning_update as _provisioning_update_warmup  # noqa: F401

    logger.info(
        "Preloaded orchestrator modules for queue worker",
        modules=f"{_provisioning_warmup.__name__}, {_provisioning_update_warmup.__name__}",
    )

    # 6. Shutdown event — SIGTERM/SIGINT sets this, poll loop checks it
    shutdown_event = asyncio.Event()

    def _handle_signal(sig, _frame):
        logger.warning(f"Worker received signal {sig}, shutting down gracefully...")
        shutdown_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    # 7. Run consumer (blocks until shutdown or crash)
    try:
        from dbrx_api.workflow.queue.queue_consumer import start_queue_consumer

        await start_queue_consumer(
            queue_client,
            db_pool,
            shutdown_event=shutdown_event,
            settings=settings,
        )
    finally:
        await db_pool.close()
        logger.info("Worker shut down cleanly")


if __name__ == "__main__":
    asyncio.run(main())
