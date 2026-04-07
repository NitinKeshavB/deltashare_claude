"""
D2O Activation URL Email Notifier.

Sends activation URL emails to configurators when D2O tokens are created/rotated/extended.
Logs email_sent + emailed_at to recipient_activation_tokens table.
"""

from typing import TYPE_CHECKING
from typing import Any
from typing import List
from typing import Optional
from uuid import UUID

if TYPE_CHECKING:
    from dbrx_api.settings import Settings

from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)


async def notify_d2o_activation(
    pool: Any,
    recipient_name: str,
    activation_url: str,
    token_expiry: Optional[str],
    event_type: str = "NEW",
    requestor: str = "",
    shares: Optional[List[str]] = None,
    share_assets: Optional[List[str]] = None,
    configurator_emails: Optional[List[str]] = None,
    activation_token_id: Optional[UUID] = None,
    sendgrid_api_key: Optional[str] = None,
    settings: Optional["Settings"] = None,
) -> None:
    """Send D2O activation URL email to configurators and log to DB.

    Args:
        pool: DB pool
        recipient_name: D2O recipient name
        activation_url: The activation URL to share
        token_expiry: Human-readable expiry (e.g., "April 15, 2026 at 14:00 UTC")
        event_type: "NEW", "ROTATED", "EXTENDED", "UPDATED"
        requestor: Who requested the action
        shares: List of share names the recipient is attached to
        share_assets: List of share assets accessible
        configurator_emails: List of configurator emails to notify
        activation_token_id: UUID of the activation token record (for DB logging)
        sendgrid_api_key: SendGrid API key
        settings: Merged app settings (optional; avoids extra Settings() in worker path)
    """
    if not activation_url:
        logger.warning(
            "No activation URL — skipping D2O email",
            recipient_name=recipient_name,
        )
        return

    if not configurator_emails:
        logger.warning(
            "No configurator emails — skipping D2O email",
            recipient_name=recipient_name,
            configurator_emails=configurator_emails,
        )
        return

    try:
        from dbrx_api.workflow.email.email_service import build_d2o_activation_email
        from dbrx_api.workflow.email.email_service import send_email

        subj, html = build_d2o_activation_email(
            recipient_name=recipient_name,
            activation_url=activation_url,
            token_expiry=token_expiry,
            shares=shares or [],
            share_assets=share_assets or [],
            requestor=requestor,
            event_type=event_type,
        )

        # Resolve API key if not passed
        if not sendgrid_api_key:
            import os

            sendgrid_api_key = (
                os.environ.get("SENDGRID_API_KEY")
                or os.environ.get("sendgrid_api_key")
                or os.environ.get("APPSETTING_SENDGRID_API_KEY")
            )
            if not sendgrid_api_key and settings is not None:
                sendgrid_api_key = settings.sendgrid_api_key
            if not sendgrid_api_key:
                try:
                    from dbrx_api.settings import Settings

                    sendgrid_api_key = Settings().sendgrid_api_key
                except Exception:
                    pass

        sent = await send_email(
            to_emails=configurator_emails,
            subject=subj,
            html_content=html,
            notification_type=f"D2O_ACTIVATION_{event_type}",
            related_entity_type="recipient",
            db_pool=pool,
            sendgrid_api_key=sendgrid_api_key,
            settings=settings,
        )

        # Log email_sent to activation_tokens table (using recipient_name for reliable matching)
        if sent and pool:
            try:
                from dbrx_api.workflow.db.repository_activation_token import RecipientActivationTokenRepository

                actual_pool = pool.pool if hasattr(pool, "pool") else pool
                token_repo = RecipientActivationTokenRepository(actual_pool)
                updated = await token_repo.mark_email_sent(recipient_name)
                if updated:
                    logger.info(
                        f"D2O activation email sent for '{recipient_name}' ({event_type}) "
                        f"to {configurator_emails} — email_sent marked in activation_tokens"
                    )
                else:
                    logger.warning(
                        f"D2O activation email sent for '{recipient_name}' ({event_type}) "
                        f"to {configurator_emails} — but email_sent update matched 0 rows "
                        f"(no is_current=true record for this recipient)"
                    )
            except Exception as db_err:
                logger.opt(exception=True).error(
                    f"Email sent but failed to mark email_sent for '{recipient_name}': {db_err}"
                )
        elif sent:
            logger.warning(
                f"D2O activation email sent for '{recipient_name}' ({event_type}) to {configurator_emails} "
                f"but could NOT update activation_tokens table (pool={'set' if pool else 'MISSING'})"
            )

    except Exception as e:
        logger.opt(exception=True).warning(f"Failed to send D2O activation email for '{recipient_name}': {e}")
