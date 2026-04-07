"""
Queue Consumer for Share Pack Processing

Background task that polls the queue and triggers provisioning.
"""

import asyncio
import json
from typing import TYPE_CHECKING
from typing import Any
from typing import Optional
from uuid import UUID

from dbrx_api.monitoring.structured_log import get_module_logger

if TYPE_CHECKING:
    from dbrx_api.settings import Settings

logger = get_module_logger(__name__)


def is_retryable_error(error: Exception) -> bool:
    """
    Determine if an error is transient and should be retried.

    Retryable errors (transient failures):
    - Timeout errors (ReadTimeout, ConnectionTimeout, TimeoutError)
    - Network errors (ConnectionError, ConnectionResetError)
    - HTTP 503 Service Unavailable
    - HTTP 504 Gateway Timeout
    - Database connection errors

    Non-retryable errors (permanent failures):
    - ValueError (validation errors, immutable field changes)
    - RuntimeError (pipeline/share/recipient failures)
    - PermissionError, KeyError
    - HTTP 4xx errors (except 429, 503, 504)

    Args:
        error: The exception to check

    Returns:
        True if error should be retried, False otherwise
    """
    error_str = str(error).lower()
    error_type = type(error).__name__

    # Check for timeout-related errors
    if "timeout" in error_type.lower() or "timeout" in error_str:
        return True

    # Check for connection-related errors
    if "connection" in error_type.lower() or "connection" in error_str:
        return True

    # Check for network errors
    if error_type in ["ConnectionError", "ConnectionResetError", "BrokenPipeError"]:
        return True

    # Check for HTTP 503/504 errors
    if (
        "503" in error_str
        or "504" in error_str
        or "service unavailable" in error_str
        or "gateway timeout" in error_str
    ):
        return True

    # Check for rate limiting (429)
    if "429" in error_str or "rate limit" in error_str or "too many requests" in error_str:
        return True

    # Check for database connection errors
    if "database" in error_str and ("connection" in error_str or "timeout" in error_str):
        return True

    # Non-retryable errors - fail immediately
    if error_type in ["ValueError", "RuntimeError", "PermissionError", "KeyError", "TypeError"]:
        return False

    # Default: don't retry unknown errors
    return False


async def fail_share_pack_unknown_strategy(
    db_pool: Any,
    repo: Any,
    share_pack_id: UUID,
    strategy: str,
    settings: Optional["Settings"] = None,
) -> None:
    """Mark share pack FAILED for an invalid strategy and email requestor/configurators."""
    logger.error("Unknown strategy %r for share pack %s", strategy, share_pack_id)
    await repo.update_status(
        share_pack_id,
        "FAILED",
        f"Unknown strategy: {strategy}",
        f"Strategy must be NEW, UPDATE, or DELETE, got: {strategy}",
        "orchestrator",
    )
    current = await repo.get_current(share_pack_id)
    if not current:
        logger.error("Share pack %s not found after unknown-strategy status update", share_pack_id)
        return
    try:
        from dbrx_api.workflow.email.sharepack_notifier import notify_sharepack_result

        strat_label = strategy.strip().upper() if strategy and str(strategy).strip() else "UNKNOWN"
        await notify_sharepack_result(
            db_pool,
            current,
            "FAILED",
            strat_label,
            [],
            error_message=f"Strategy must be NEW, UPDATE, or DELETE, got: {strategy}",
            settings=settings,
        )
    except Exception as notify_err:
        logger.opt(exception=True).error(
            "Failed to send share pack notification for unknown strategy: {}",
            notify_err,
        )


async def _process_tenant_pack_message(
    body: dict,
    db_pool: Any,
    queue_client: Any,
    msg: Any,
    settings: Optional["Settings"] = None,
) -> None:
    """Process a tenant pack message from the queue.

    Runs tenant onboarding asynchronously — same stages as sync path
    but executed by the queue consumer in the background.
    """
    from uuid import UUID

    from dbrx_api.workflow.db.repository_tenant_pack import TenantPackRepository

    tenant_pack_id = body.get("tenant_pack_id")
    tenant_name = body.get("tenant_name", "unknown")
    logger.info(f"Processing tenant pack from queue: {tenant_pack_id} ({tenant_name})")

    tp_repo = TenantPackRepository(db_pool.pool)
    tenant_pack = await tp_repo.get_current(UUID(tenant_pack_id))

    if not tenant_pack:
        logger.error(f"Tenant pack {tenant_pack_id} not found in database")
        await queue_client.delete_message_async(msg)
        return

    config = tenant_pack.get("config")
    if isinstance(config, str):
        import json as _json

        config = _json.loads(config)

    try:
        # Import tenant onboarding processor
        from dbrx_api.workflow.orchestrator.tenant_onboarding import process_tenant_onboarding

        result = await process_tenant_onboarding(
            pool=db_pool.pool,
            config=config,
            tenant_pack_id=UUID(tenant_pack_id),
            settings=settings,
        )
        logger.success(f"Tenant pack {tenant_pack_id} onboarded successfully: {result}")
        await queue_client.delete_message_async(msg)

    except Exception as e:
        logger.opt(exception=True).error(f"Tenant pack {tenant_pack_id} onboarding failed: {e}")
        # Mark as FAILED
        try:
            await tp_repo.update_status(
                UUID(tenant_pack_id),
                status="FAILED",
                error_message=str(e),
                updated_by="queue_consumer",
            )
        except Exception as st_err:
            logger.error(f"Failed to mark tenant_pack FAILED: {st_err}")

        # Send failure email
        try:
            from dbrx_api.workflow.email.email_service import build_tenant_onboarding_email
            from dbrx_api.workflow.email.email_service import send_email

            _tenant_cfg = config.get("tenant") or {} if isinstance(config, dict) else {}
            _requestor = _tenant_cfg.get("requestor_email") or ""
            _configurators = _tenant_cfg.get("configurator_team") or _tenant_cfg.get("configurator_ad_group") or ""
            if isinstance(_configurators, str):
                _configurators = [c.strip() for c in _configurators.split(",") if c.strip()]
            elif not isinstance(_configurators, list):
                _configurators = []
            _to_emails = [_requestor] + _configurators
            _to_emails = [e_addr for e_addr in _to_emails if e_addr and "@" in e_addr]

            if _to_emails:
                import os

                _sg_key = os.environ.get("SENDGRID_API_KEY") or os.environ.get("sendgrid_api_key")
                if not _sg_key:
                    try:
                        from dbrx_api.settings import Settings

                        _sg_key = Settings().sendgrid_api_key
                    except Exception:
                        pass

                subj, html = build_tenant_onboarding_email(
                    tenant_name,
                    "FAILED",
                    {"requestor": _requestor, "error": str(e), "TenantPackId": tenant_pack_id},
                    [],
                )
                _yaml_bytes = (
                    json.dumps(config, indent=2, default=str).encode("utf-8") if isinstance(config, dict) else b"{}"
                )
                await send_email(
                    _to_emails,
                    subj,
                    html,
                    attachments=[
                        {
                            "filename": "tenant_onboarding.yaml",
                            "content_bytes": _yaml_bytes,
                            "content_type": "application/x-yaml",
                        }
                    ],
                    notification_type="TENANT_ONBOARDING_FAILURE",
                    related_entity_type="tenant_pack",
                    related_entity_id=UUID(tenant_pack_id),
                    db_pool=db_pool,
                    sendgrid_api_key=_sg_key,
                    settings=settings,
                )
        except Exception as email_err:
            logger.opt(exception=True).error(f"Failed to send tenant onboarding failure email: {email_err}")

        if not is_retryable_error(e):
            await queue_client.delete_message_async(msg)
        # Retryable errors: message stays in queue, becomes visible after timeout


async def start_queue_consumer(
    queue_client: Any,
    db_pool: Any,
    shutdown_event: Any = None,
    settings: Optional["Settings"] = None,
) -> None:
    """
    Start queue consumer for share pack and tenant pack provisioning.

    Polls the Azure Storage Queue and processes messages until shutdown_event
    is set or the task is cancelled.

    Args:
        queue_client: SharePackQueueClient instance
        db_pool: DomainDBPool instance
        shutdown_event: Optional asyncio.Event — set to signal graceful shutdown.
                        When set, the consumer finishes the current message and exits.
    """
    logger.info("Share pack queue consumer started")
    from dbrx_api.workflow.email.email_service import notifications_runtime_flags

    _nf = notifications_runtime_flags(settings)
    logger.info(
        "Queue consumer notification config snapshot",
        enable_notifications_effective=_nf["enable_notifications_effective"],
        enable_notifications_settings=_nf["enable_notifications_settings"],
        enable_notifications_env_raw=_nf["enable_notifications_env_raw"],
        enable_notifications_env_appsetting_set=_nf["enable_notifications_env_appsetting_set"],
        sendgrid_configured_effective=_nf["sendgrid_configured_effective"],
        sendgrid_key_settings_configured=_nf["sendgrid_key_settings_configured"],
        settings_load_error=_nf["settings_load_error"],
        notification_from_email=_nf["notification_from_email_resolved"],
    )

    while not (shutdown_event and shutdown_event.is_set()):
        try:
            # Poll for messages (non-blocking — offloaded to thread pool)
            messages = await queue_client.receive_messages_async(max_messages=1, visibility_timeout=600)

            for msg in messages:
                try:
                    body = json.loads(msg.content)
                    message_type = body.get("message_type", "share_pack")

                    # ── Route: Tenant Pack ────────────────────────────────
                    if message_type == "tenant_pack":
                        await _process_tenant_pack_message(body, db_pool, queue_client, msg, settings)
                        continue

                    # ── Route: Share Pack (default) ───────────────────────
                    share_pack_id = body["share_pack_id"]
                    share_pack_name = body.get("share_pack_name", "unknown")

                    logger.info(f"Processing share pack from queue: {share_pack_id} ({share_pack_name})")

                    # Get share pack from database
                    from dbrx_api.workflow.db.repository_share_pack import SharePackRepository

                    repo = SharePackRepository(db_pool.pool)
                    share_pack = await repo.get_current(UUID(share_pack_id))

                    if not share_pack:
                        logger.error(f"Share pack {share_pack_id} not found in database")
                        await queue_client.delete_message_async(msg)
                        continue

                    # Call orchestrator based on strategy with retry logic
                    from dbrx_api.workflow.orchestrator.provisioning import provision_sharepack_new
                    from dbrx_api.workflow.orchestrator.provisioning_delete import provision_sharepack_delete
                    from dbrx_api.workflow.orchestrator.provisioning_update import provision_sharepack_update

                    strategy = (share_pack.get("strategy") or "NEW").strip().upper()
                    logger.info(f"Provisioning share pack {share_pack_id} with strategy: {strategy}")

                    # Retry logic - retry only once on failure (2 total attempts)
                    max_retries = 1
                    retry_count = 0
                    last_error = None

                    while retry_count <= max_retries:
                        try:
                            if strategy == "NEW":
                                await provision_sharepack_new(
                                    pool=db_pool.pool,
                                    share_pack=share_pack,
                                    settings=settings,
                                )
                            elif strategy == "UPDATE":
                                await provision_sharepack_update(
                                    pool=db_pool.pool,
                                    share_pack=share_pack,
                                    settings=settings,
                                )
                            elif strategy == "DELETE":
                                await provision_sharepack_delete(
                                    pool=db_pool.pool,
                                    share_pack=share_pack,
                                    settings=settings,
                                )
                            else:
                                await fail_share_pack_unknown_strategy(
                                    db_pool,
                                    repo,
                                    UUID(share_pack_id),
                                    strategy,
                                    settings,
                                )
                                break

                            logger.success(f"Share pack {share_pack_id} provisioned successfully")
                            break  # Success - exit retry loop (no retry on success)

                        except Exception as prov_error:
                            last_error = prov_error

                            # Check if error is retryable (timeout/network errors only)
                            is_retryable = is_retryable_error(prov_error)

                            if not is_retryable:
                                # Non-retryable: orchestrator already called tracker.fail() with real
                                # error and step - do not overwrite status here (preserves accurate
                                # ErrorMessage and ProvisioningStatus for GET sharepack status).
                                logger.error(f"Non-retryable error detected - failing immediately: {prov_error}")
                                raise  # Re-raise to outer exception handler

                            # Retryable error - check if we have retries left
                            retry_count += 1

                            if retry_count <= max_retries:
                                # Retryable error and retries available
                                logger.warning(
                                    f"Provisioning failed with retryable error (attempt {retry_count}/{max_retries + 1}): {prov_error}"
                                )
                                logger.info(
                                    f"Waiting 10 minutes before retrying provisioning for share pack {share_pack_id}..."
                                )
                                await asyncio.sleep(600)  # Wait 10 minutes (600 seconds) before retry
                            else:
                                # Retries exhausted: orchestrator already called tracker.fail() with
                                # real error - do not overwrite status here.
                                logger.error(f"Retried failed request and stopping. Last error: {last_error}")
                                raise  # Re-raise to outer exception handler

                    # Delete message to acknowledge processing
                    await queue_client.delete_message_async(msg)

                except Exception as e:
                    logger.error(f"Error processing message: {e}", exc_info=True)
                    if not is_retryable_error(e):
                        # Non-retryable error: delete message so it is not re-queued
                        logger.warning(
                            f"Non-retryable error — deleting message to prevent re-queue: " f"{type(e).__name__}: {e}"
                        )
                        try:
                            await queue_client.delete_message_async(msg)
                        except Exception as del_err:
                            logger.error(f"Failed to delete message after non-retryable error: {del_err}")
                    # Retryable error: message will become visible again after visibility timeout

        except asyncio.CancelledError:
            logger.info("Queue consumer task cancelled - shutting down")
            raise
        except Exception as e:
            logger.error(f"Queue consumer error: {e}", exc_info=True)

        # Sleep between polls (check shutdown event to avoid waiting full 5s on exit)
        if shutdown_event and shutdown_event.is_set():
            break
        await asyncio.sleep(5)

    logger.info("Queue consumer exiting (shutdown event received)")
