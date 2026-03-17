"""
D2O Activation URL Email Notifier.

Sends activation URL emails to configurators when D2O tokens are created/rotated/extended.
Logs email_sent + emailed_at to recipient_activation_tokens table.
"""

import json
from datetime import datetime
from datetime import timezone
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from uuid import UUID

from loguru import logger


async def notify_d2o_activation(
    pool,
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
    """
    if not activation_url:
        logger.debug(f"No activation URL for {recipient_name} — skipping D2O email")
        return

    if not configurator_emails:
        logger.debug(f"No configurator emails for {recipient_name} — skipping D2O email")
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

            sendgrid_api_key = os.environ.get("SENDGRID_API_KEY") or os.environ.get("sendgrid_api_key")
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
        )

        # Log email_sent to activation_tokens table
        if sent and activation_token_id and pool:
            try:
                actual_pool = pool.pool if hasattr(pool, "pool") else pool
                async with actual_pool.acquire() as conn:
                    await conn.execute(
                        """
                        UPDATE deltashare.recipient_activation_tokens
                        SET email_sent = true, emailed_at = NOW()
                        WHERE activation_token_id = $1 AND is_current = true
                        """,
                        activation_token_id,
                    )
                logger.info(
                    f"D2O activation email sent for '{recipient_name}' ({event_type}) "
                    f"to {configurator_emails} — logged to activation_tokens"
                )
            except Exception as db_err:
                logger.warning(f"Email sent but failed to log email_sent to DB: {db_err}")
        elif sent:
            logger.info(f"D2O activation email sent for '{recipient_name}' ({event_type}) to {configurator_emails}")

    except Exception as e:
        logger.warning(f"Failed to send D2O activation email for '{recipient_name}': {e}")
