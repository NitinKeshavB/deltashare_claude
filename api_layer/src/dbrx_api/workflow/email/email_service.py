"""
Email Service — SendGrid-based email notifications for Delta Share API.

Three email types:
  1. Tenant onboarding (warnings/failures only)
  2. Share pack provisioning (warnings/failures only)
  3. D2O activation URL (on token/URL change, to configurators only)
"""

import base64
import html as html_module
from datetime import datetime
from datetime import timezone
from typing import TYPE_CHECKING
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple

if TYPE_CHECKING:
    from dbrx_api.settings import Settings
from uuid import UUID
from uuid import uuid4

from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)

# Branding
SENDER_EMAIL = "deltashare-noreply@jll.com"
SENDER_NAME = "JLL Delta Share"

# Match ``Settings`` validation aliases + common Azure App Service / container variants.
_ENABLE_NOTIFICATION_ENV_KEYS = (
    "ENABLE_NOTIFICATIONS",
    "enable_notifications",
    "APPSETTING_ENABLE_NOTIFICATIONS",
)
_SENDGRID_ENV_KEYS = (
    "SENDGRID_API_KEY",
    "sendgrid_api_key",
    "APPSETTING_SENDGRID_API_KEY",
)


def _first_os_env_value(*keys: str) -> Optional[str]:
    import os

    for key in keys:
        if key in os.environ:
            return os.environ.get(key)
    return None


def notifications_runtime_flags(settings: Optional["Settings"] = None) -> Dict[str, Any]:
    """Snapshot of notification-related config for diagnostics and logging (no secrets).

    ``enable_notifications_effective`` is derived **only** from merged pydantic ``Settings``:

    - When ``settings`` is passed (worker, FastAPI ``Depends(get_settings)``), it is
      ``bool(settings.enable_notifications)`` (App Settings + ``.env`` + defaults already merged).
    - When ``settings`` is omitted, a fresh ``Settings()`` is loaded; on success the effective flag
      is ``bool(Settings.enable_notifications)``; on failure it is ``False`` and
      ``settings_load_error`` is set.

    Raw ``os.environ`` keys (``ENABLE_NOTIFICATIONS``, ``APPSETTING_*``, etc.) are still reported
    in separate fields for Splunk/debug; they are **not** OR-ed into the effective boolean.

    Returns JSON-serializable primitives only.
    """
    import os

    env_upper = os.environ.get("ENABLE_NOTIFICATIONS")
    env_lower = os.environ.get("enable_notifications")
    env_appsetting = os.environ.get("APPSETTING_ENABLE_NOTIFICATIONS")
    env_raw = _first_os_env_value(*_ENABLE_NOTIFICATION_ENV_KEYS)
    env_effective = (env_raw or "").strip().lower() in ("true", "1", "yes", "on")

    settings_notifications: Optional[bool] = None
    settings_sendgrid_configured = False
    settings_notification_from: Optional[str] = None
    settings_load_error: Optional[str] = None
    if settings is not None:
        settings_notifications = bool(settings.enable_notifications)
        settings_sendgrid_configured = bool(settings.sendgrid_api_key)
        settings_notification_from = settings.notification_from_email
        effective_enabled = bool(settings.enable_notifications)
    else:
        try:
            from dbrx_api.settings import Settings as SettingsCls

            _s = SettingsCls()
            settings_notifications = bool(_s.enable_notifications)
            settings_sendgrid_configured = bool(_s.sendgrid_api_key)
            settings_notification_from = _s.notification_from_email
            effective_enabled = bool(settings_notifications)
        except Exception as ex:
            settings_load_error = f"{type(ex).__name__}: {ex}"
            effective_enabled = False

    env_lower_present = env_lower is not None
    env_appsetting_present = env_appsetting is not None

    sg_raw = _first_os_env_value(*_SENDGRID_ENV_KEYS)
    sg_env = bool((sg_raw or "").strip())
    effective_sendgrid = sg_env or settings_sendgrid_configured

    from_resolved = SENDER_EMAIL
    _cfg = os.environ.get("NOTIFICATION_FROM_EMAIL") or os.environ.get("notification_from_email")
    if not _cfg and settings_notification_from:
        _cfg = settings_notification_from
    if _cfg:
        from_resolved = _cfg

    return {
        "enable_notifications_env_upper_set": env_upper is not None,
        "enable_notifications_env_lower_set": env_lower_present,
        "enable_notifications_env_appsetting_set": env_appsetting_present,
        "enable_notifications_env_raw": env_raw,
        "enable_notifications_env_effective": env_effective,
        "enable_notifications_settings": settings_notifications,
        "enable_notifications_effective": effective_enabled,
        "settings_load_error": settings_load_error,
        "sendgrid_key_env_SENDGRID_API_KEY": bool(os.environ.get("SENDGRID_API_KEY")),
        "sendgrid_key_env_sendgrid_api_key": bool(os.environ.get("sendgrid_api_key")),
        "sendgrid_key_env_APPSETTING_SENDGRID_API_KEY": bool(os.environ.get("APPSETTING_SENDGRID_API_KEY")),
        "sendgrid_key_settings_configured": settings_sendgrid_configured,
        "sendgrid_configured_effective": effective_sendgrid,
        "notification_from_email_resolved": from_resolved,
    }


# Styles
_STYLES = {
    "container": "font-family: Arial, sans-serif; line-height: 1.6; color: #333; max-width: 700px; margin: 0 auto;",
    "header": "background: #003366; color: #ffffff; padding: 20px 25px; border-radius: 8px 8px 0 0;",
    "header_title": "margin: 0; font-size: 22px; font-weight: 600;",
    "header_subtitle": "margin: 5px 0 0; font-size: 13px; opacity: 0.85;",
    "body": "padding: 25px; background: #ffffff; border: 1px solid #e0e0e0;",
    "status_success": "background: #e8f5e9; border-left: 4px solid #4caf50; padding: 12px 18px; margin: 15px 0; border-radius: 4px;",
    "status_warning": "background: #fff8e1; border-left: 4px solid #ff9800; padding: 12px 18px; margin: 15px 0; border-radius: 4px;",
    "status_failed": "background: #ffebee; border-left: 4px solid #f44336; padding: 12px 18px; margin: 15px 0; border-radius: 4px;",
    "table": "border-collapse: collapse; width: 100%; margin: 15px 0;",
    "th": "background: #f5f5f5; padding: 10px 14px; text-align: left; border: 1px solid #e0e0e0; font-weight: 600; font-size: 13px;",
    "td": "padding: 10px 14px; border: 1px solid #e0e0e0; font-size: 13px;",
    "warning_item": "background: #fff8e1; padding: 8px 12px; margin: 4px 0; border-radius: 4px; font-size: 13px; border-left: 3px solid #ff9800;",
    "error_box": "background: #ffebee; padding: 12px 18px; margin: 15px 0; border-radius: 4px; border-left: 4px solid #f44336; font-size: 13px;",
    "footer": "padding: 15px 25px; background: #f9f9f9; border: 1px solid #e0e0e0; border-top: none; border-radius: 0 0 8px 8px; font-size: 12px; color: #666;",
    "activation_url_box": "background: #e3f2fd; border: 2px solid #1976d2; padding: 18px; margin: 15px 0; border-radius: 8px; text-align: center;",
    "activation_url": "font-size: 14px; word-break: break-all; color: #1976d2; font-weight: 600;",
}


async def send_email(
    to_emails: List[str],
    subject: str,
    html_content: str,
    from_email: str = SENDER_EMAIL,
    attachments: Optional[List[Dict[str, Any]]] = None,
    notification_type: str = "GENERAL",
    related_entity_type: Optional[str] = None,
    related_entity_id: Optional[UUID] = None,
    db_pool: Any = None,
    sendgrid_api_key: Optional[str] = None,
    settings: Optional["Settings"] = None,
) -> bool:
    """Send email via SendGrid and log to deltashare.notifications.

    Args:
        to_emails: List of recipient email addresses
        subject: Email subject
        html_content: HTML body
        from_email: Sender email
        attachments: List of {filename, content_bytes, content_type}
        notification_type: Type for DB logging (PROVISION_SUCCESS, etc.)
        related_entity_type: Entity type (share_pack, tenant_pack, etc.)
        related_entity_id: Entity UUID
        db_pool: DB pool for logging (optional)
        sendgrid_api_key: Optional explicit API key (overrides env/settings)
        settings: Optional merged Settings (worker / FastAPI); avoids redundant Settings() load

    Returns:
        True if sent, False if failed
    """
    import os

    _flags = notifications_runtime_flags(settings)
    _notifications_enabled = bool(_flags["enable_notifications_effective"])
    if not _notifications_enabled:
        logger.warning(
            "Notifications disabled — skipping email",
            subject=subject,
            notification_type=notification_type,
            enable_notifications_env_effective=_flags["enable_notifications_env_effective"],
            enable_notifications_settings=_flags["enable_notifications_settings"],
            enable_notifications_env_upper_set=_flags["enable_notifications_env_upper_set"],
            enable_notifications_env_lower_set=_flags["enable_notifications_env_lower_set"],
            enable_notifications_env_raw=_flags["enable_notifications_env_raw"],
            settings_load_error=_flags["settings_load_error"],
        )
        return False

    # Priority: passed param > process env (Azure) > explicit settings > fresh Settings()
    api_key = sendgrid_api_key or _first_os_env_value(*_SENDGRID_ENV_KEYS)
    if not api_key and settings is not None:
        api_key = settings.sendgrid_api_key
    if not api_key:
        try:
            from dbrx_api.settings import Settings

            api_key = Settings().sendgrid_api_key
        except Exception as ex:
            logger.warning(
                "Failed to load Settings for SendGrid key lookup",
                exc_info=True,
                error=f"{type(ex).__name__}: {ex}",
            )
    if not api_key:
        logger.warning(
            "SendGrid API key not configured — email not sent",
            subject=subject,
            notification_type=notification_type,
            checked_env_SENDGRID_API_KEY=bool(os.environ.get("SENDGRID_API_KEY")),
            checked_env_sendgrid_api_key=bool(os.environ.get("sendgrid_api_key")),
            checked_settings_sendgrid=_flags["sendgrid_key_settings_configured"],
        )
        return False

    # Resolve sender email: env var / merged settings / fresh Settings()
    if from_email == SENDER_EMAIL:
        _configured = os.environ.get("NOTIFICATION_FROM_EMAIL") or os.environ.get("notification_from_email")
        if not _configured and settings is not None:
            _configured = settings.notification_from_email
        if not _configured:
            try:
                from dbrx_api.settings import Settings

                _configured = Settings().notification_from_email
            except Exception:
                pass
        if _configured:
            from_email = _configured

    # Deduplicate and filter empty emails
    clean_emails = list(dict.fromkeys(e.strip() for e in to_emails if e and e.strip() and "@" in e))
    if not clean_emails:
        logger.warning("No valid email recipients — email not sent")
        return False

    # Log PENDING to DB
    notification_id = uuid4()
    if db_pool:
        try:
            from dbrx_api.workflow.db.repository_notification import NotificationRepository

            notif_repo = NotificationRepository(db_pool.pool if hasattr(db_pool, "pool") else db_pool)
            await notif_repo.create(
                notification_id=notification_id,
                notification_type=notification_type,
                recipient_email=", ".join(clean_emails),
                subject=subject,
                body=html_content[:2000],
                related_entity_type=related_entity_type,
                related_entity_id=related_entity_id,
            )
        except Exception as db_err:
            logger.warning(f"Failed to log PENDING notification to DB: {db_err}")

    # Send via SendGrid
    try:
        from sendgrid import SendGridAPIClient
        from sendgrid.helpers.mail import Attachment as SGAttachment
        from sendgrid.helpers.mail import Disposition
        from sendgrid.helpers.mail import FileContent
        from sendgrid.helpers.mail import FileName
        from sendgrid.helpers.mail import FileType
        from sendgrid.helpers.mail import Mail

        message = Mail(
            from_email=from_email,
            to_emails=clean_emails,
            subject=subject,
            html_content=html_content,
        )

        if attachments:
            for att in attachments:
                encoded = base64.b64encode(att["content_bytes"]).decode()
                sg_att = SGAttachment(
                    FileContent(encoded),
                    FileName(att["filename"]),
                    FileType(att.get("content_type", "application/octet-stream")),
                    Disposition("attachment"),
                )
                message.attachment = sg_att

        sg_client = SendGridAPIClient(api_key)
        response = sg_client.send(message)

        if response.status_code in (200, 201, 202):
            logger.info(f"Email sent to {clean_emails} (status={response.status_code}, from={from_email})")
            if db_pool:
                try:
                    await notif_repo.mark_sent(notification_id)
                except Exception as mark_err:
                    logger.warning(
                        "SendGrid succeeded but failed to mark notification SENT in DB",
                        notification_id=str(notification_id),
                        error=str(mark_err),
                    )
            return True
        else:
            response_body = getattr(response, "body", None) or ""
            error_msg = f"SendGrid returned {response.status_code}: {response_body}"
            logger.error(f"Email failed to {clean_emails} (from={from_email}): {error_msg}")
            if db_pool:
                try:
                    await notif_repo.mark_failed(notification_id, error_msg[:500])
                except Exception as mark_err:
                    logger.warning(
                        "Failed to mark notification FAILED in DB after SendGrid error",
                        notification_id=str(notification_id),
                        error=str(mark_err),
                    )
            return False

    except Exception as e:
        logger.opt(exception=True).error(f"Email send failed: {e}")
        if db_pool:
            try:
                await notif_repo.mark_failed(notification_id, str(e))
            except Exception as mark_err:
                logger.warning(
                    "Failed to mark notification FAILED in DB after send exception",
                    notification_id=str(notification_id),
                    error=str(mark_err),
                )
        return False


# ── Email Builders ───────────────────────────────────────────────────────────


def _build_row(label: str, value: Any, is_alt: bool = False) -> str:
    """Build a single table row with alternating background."""
    bg = "#f8f9fa" if is_alt else "#ffffff"
    return (
        f'<tr style="background: {bg};">'
        f'<td style="padding: 12px 16px; font-size: 14px; color: #555; font-weight: 500; '
        f'border-bottom: 1px solid #eef0f2; width: 40%;">{label}</td>'
        f'<td style="padding: 12px 16px; font-size: 14px; color: #1a1a1a; '
        f'border-bottom: 1px solid #eef0f2;">{value}</td></tr>'
    )


def _build_status_badge(status_label: str, is_failed: bool, has_warnings: bool) -> str:
    """Build a colored status badge."""
    try:
        _BADGE_STYLES = {
            "failed": ("#fef2f2", "#dc2626", "#fecaca", "&#10060;"),
            "warning": ("#fffbeb", "#d97706", "#fde68a", "&#9888;&#65039;"),
            "success": ("#f0fdf4", "#16a34a", "#bbf7d0", "&#9989;"),
        }
        key = "failed" if is_failed else ("warning" if has_warnings else "success")
        bg, color, border, icon = _BADGE_STYLES[key]
        return (
            f'<div style="background: {bg}; border: 1px solid {border}; border-radius: 8px; '
            f'padding: 14px 20px; margin: 20px 0; display: inline-block;">'
            f'<span style="font-size: 16px; font-weight: 600; color: {color};">'
            f"{icon}&nbsp;&nbsp;{status_label}</span></div>"
        )
    except Exception:
        # Fallback: plain text badge if anything goes wrong
        return f'<div style="padding: 14px 20px; margin: 20px 0;"><strong>{status_label}</strong></div>'


def _build_email_shell(title: str, subtitle: str, body_html: str) -> str:
    """Wrap body content in the branded email shell."""
    return f"""
<!DOCTYPE html>
<html>
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1.0"></head>
<body style="margin: 0; padding: 0; background: #f0f2f5; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif;">
<table width="100%" cellpadding="0" cellspacing="0" style="background: #f0f2f5; padding: 30px 0;">
<tr><td align="center">
<table width="640" cellpadding="0" cellspacing="0" style="background: #ffffff; border-radius: 12px; overflow: hidden; box-shadow: 0 2px 8px rgba(0,0,0,0.08);">

    <!-- Header -->
    <tr><td style="background-color: #1e3a5f; padding: 28px 32px;">
        <h1 style="margin: 0; font-size: 24px; font-weight: 700; color: #ffffff; letter-spacing: -0.3px;">
            {title}
        </h1>
        <p style="margin: 6px 0 0; font-size: 14px; color: #a3bfdb; font-weight: 400;">
            {subtitle}
        </p>
    </td></tr>

    <!-- Body -->
    <tr><td style="padding: 28px 32px;">
        {body_html}
    </td></tr>

    <!-- Footer -->
    <tr><td style="padding: 20px 32px; background: #f8f9fa; border-top: 1px solid #eef0f2;">
        <p style="margin: 0; font-size: 12px; color: #9ca3af; text-align: center;">
            JLL Delta Share API &nbsp;&bull;&nbsp; Automated Notification &nbsp;&bull;&nbsp; Do not reply to this email
        </p>
    </td></tr>

</table>
</td></tr>
</table>
</body>
</html>"""


def build_tenant_onboarding_email(
    tenant_name: str,
    status: str,
    result_data: Dict[str, Any],
    warnings: List[str],
) -> tuple:
    """Build tenant onboarding notification email.

    Returns:
        (subject, html_content) tuple. Always returns a valid tuple —
        falls back to a plain-text email if HTML building fails.
    """
    is_failed = status == "FAILED"
    has_warnings = bool(warnings)

    if is_failed:
        subject = f"[ACTION REQUIRED] Tenant Onboarding Failed — {tenant_name}"
        status_label = "ONBOARDING FAILED"
    elif has_warnings:
        subject = f"[WARNING] Tenant Onboarding — {tenant_name}"
        status_label = "COMPLETED WITH WARNINGS"
    else:
        subject = f"Tenant Onboarding Completed — {tenant_name}"
        status_label = "COMPLETED SUCCESSFULLY"

    try:
        return _build_tenant_onboarding_html(tenant_name, status, result_data, warnings, subject, status_label)
    except Exception as build_err:
        logger.opt(exception=True).warning(f"Email HTML build failed, using fallback: {build_err}")
        fallback_html = (
            f"<html><body>"
            f"<h2>Tenant Onboarding — {tenant_name}</h2>"
            f"<p><strong>Status:</strong> {status_label}</p>"
            f"<p><strong>Details:</strong> {result_data}</p>"
            f"{'<p><strong>Warnings:</strong> ' + ', '.join(warnings) + '</p>' if warnings else ''}"
            f"{'<p><strong>Error:</strong> ' + str(result_data.get('error', '')) + '</p>' if is_failed else ''}"
            f"</body></html>"
        )
        return subject, fallback_html


def _build_tenant_onboarding_html(
    tenant_name: str,
    status: str,
    result_data: Dict[str, Any],
    warnings: List[str],
    subject: str,
    status_label: str,
) -> tuple:
    """Build the full HTML email for tenant onboarding. Separated so caller can catch errors."""
    is_failed = status == "FAILED"
    has_warnings = bool(warnings)
    timestamp = datetime.now(timezone.utc).strftime("%B %d, %Y at %H:%M UTC")

    badge = _build_status_badge(status_label, is_failed, has_warnings)

    # Summary table — show all fields for full transparency
    _tenant_id = result_data.get("TenantId") or result_data.get("tenant_id") or "—"
    _tenant_pack_id = result_data.get("TenantPackId") or result_data.get("tenant_pack_id") or "—"

    rows_data = [
        ("Tenant", f"<strong>{tenant_name}</strong>"),
        (
            "Tenant ID",
            f'<code style="font-size: 12px; background: #f1f5f9; padding: 2px 6px; border-radius: 3px;">{_tenant_id}</code>',
        ),
        (
            "Tenant Pack ID",
            f'<code style="font-size: 12px; background: #f1f5f9; padding: 2px 6px; border-radius: 3px;">{_tenant_pack_id}</code>',
        ),
        ("Requestor", result_data.get("requestor", "—")),
        (
            "Projects",
            (
                ", ".join(f"<strong>{p}</strong>" for p in result_data.get("projects", []))
                if result_data.get("projects")
                else "—"
            ),
        ),
        ("Clients", ", ".join(result_data.get("clients", [])) if result_data.get("clients") else "—"),
        ("Regions Created", result_data.get("RegionsCreated") or result_data.get("regions_created", 0)),
        ("Regions Deleted", result_data.get("RegionsDeleted") or result_data.get("regions_deleted", 0)),
        ("Projects Created", result_data.get("ProjectsCreated") or result_data.get("projects_created", 0)),
        ("Projects Updated", result_data.get("ProjectsUpdated") or result_data.get("projects_updated", 0)),
        ("Projects Deleted", result_data.get("ProjectsDeleted") or result_data.get("projects_deleted", 0)),
        ("Timestamp", timestamp),
    ]
    table_rows = "".join(
        _build_row(label, value, i % 2 == 1)
        for i, (label, value) in enumerate(rows_data)
        if value is not None and value != 0 and value != "—"
    )
    # Always show Tenant row even if other rows are filtered
    if not table_rows:
        table_rows = _build_row("Tenant", f"<strong>{tenant_name}</strong>")

    table_html = (
        f'<table style="width: 100%; border-collapse: collapse; border-radius: 8px; '
        f'overflow: hidden; border: 1px solid #eef0f2; margin: 16px 0;">'
        f"{table_rows}</table>"
    )

    # Warnings
    warnings_html = ""
    if warnings:
        items = "".join(
            f'<div style="background: #fffbeb; padding: 10px 14px; margin: 6px 0; border-radius: 6px; '
            f'font-size: 13px; color: #92400e; border-left: 3px solid #f59e0b;">{w}</div>'
            for w in warnings
        )
        warnings_html = (
            f'<div style="margin-top: 24px;">'
            f'<h3 style="margin: 0 0 10px; font-size: 15px; font-weight: 600; color: #92400e;">'
            f"&#9888;&#65039; Warnings ({len(warnings)})</h3>{items}</div>"
        )

    # Error
    error_html = ""
    if is_failed:
        error_msg = result_data.get("error", "Unknown error")
        error_html = (
            f'<div style="background: #fef2f2; padding: 16px 20px; margin: 20px 0; border-radius: 8px; '
            f'border: 1px solid #fecaca;">'
            f'<p style="margin: 0 0 6px; font-size: 13px; font-weight: 600; color: #dc2626; '
            f'text-transform: uppercase; letter-spacing: 0.5px;">Error Details</p>'
            f'<p style="margin: 0; font-size: 14px; color: #7f1d1d; line-height: 1.5;">{error_msg}</p></div>'
        )

    attachment_note = (
        '<p style="margin: 24px 0 0; font-size: 13px; color: #6b7280;">'
        "&#128206; The uploaded YAML configuration file is attached for your reference.</p>"
    )

    body = f"{badge}{table_html}{warnings_html}{error_html}{attachment_note}"
    html = _build_email_shell("JLL Delta Share", f"Tenant Onboarding Status — {tenant_name}", body)
    return subject, html


def build_sharepack_email(
    share_pack_name: str,
    strategy: str,
    status: str,
    result_data: Dict[str, Any],
    warnings: List[str],
) -> tuple:
    """Build share pack provisioning notification email.

    Returns:
        (subject, html_content) tuple. Always returns a valid tuple —
        falls back to a plain-text email if HTML building fails.
    """
    is_failed = status == "FAILED"
    has_warnings = bool(warnings)

    if is_failed:
        subject = f"[ACTION REQUIRED] Share Pack {strategy} Failed — {share_pack_name}"
        status_label = f"{strategy} PROVISIONING FAILED"
    elif has_warnings:
        subject = f"[WARNING] Share Pack {strategy} — {share_pack_name}"
        status_label = "COMPLETED WITH WARNINGS"
    else:
        subject = f"Share Pack {strategy} Completed — {share_pack_name}"
        status_label = "COMPLETED SUCCESSFULLY"

    try:
        return _build_sharepack_html(share_pack_name, strategy, status, result_data, warnings, subject, status_label)
    except Exception as build_err:
        logger.opt(exception=True).warning(f"Sharepack email HTML build failed, using fallback: {build_err}")
        fallback_html = (
            f"<html><body>"
            f"<h2>Share Pack {strategy} — {share_pack_name}</h2>"
            f"<p><strong>Status:</strong> {status_label}</p>"
            f"<p><strong>Details:</strong> {result_data}</p>"
            f"{'<p><strong>Warnings:</strong> ' + ', '.join(warnings) + '</p>' if warnings else ''}"
            f"{'<p><strong>Error:</strong> ' + str(result_data.get('error', '')) + '</p>' if is_failed else ''}"
            f"</body></html>"
        )
        return subject, fallback_html


def _build_sharepack_html(
    share_pack_name: str,
    strategy: str,
    status: str,
    result_data: Dict[str, Any],
    warnings: List[str],
    subject: str,
    status_label: str,
) -> tuple:
    """Build the full HTML email for share pack provisioning. Separated so caller can catch errors."""
    is_failed = status == "FAILED"
    has_warnings = bool(warnings)
    timestamp = datetime.now(timezone.utc).strftime("%B %d, %Y at %H:%M UTC")

    badge = _build_status_badge(status_label, is_failed, has_warnings)

    rows_data = [
        ("Share Pack", f"<strong>{share_pack_name}</strong>"),
        (
            "Strategy",
            f'<span style="background: #e0e7ff; color: #3730a3; padding: 2px 8px; border-radius: 4px; font-size: 12px; font-weight: 600;">{strategy}</span>',
        ),
        ("Requestor", result_data.get("requestor", "—")),
        ("Recipients", result_data.get("recipients_count", 0)),
        ("Shares", result_data.get("shares_count", 0)),
        ("Pipelines", result_data.get("pipelines_count", 0)),
        ("Jobs", result_data.get("jobs_count", 0)),
        ("Timestamp", timestamp),
    ]
    table_rows = "".join(
        _build_row(label, value, i % 2 == 1) for i, (label, value) in enumerate(rows_data) if value and value != 0
    )
    table_html = (
        f'<table style="width: 100%; border-collapse: collapse; border-radius: 8px; '
        f'overflow: hidden; border: 1px solid #eef0f2; margin: 16px 0;">'
        f"{table_rows}</table>"
    )

    warnings_html = ""
    if warnings:
        items = "".join(
            f'<div style="background: #fffbeb; padding: 10px 14px; margin: 6px 0; border-radius: 6px; '
            f'font-size: 13px; color: #92400e; border-left: 3px solid #f59e0b;">{w}</div>'
            for w in warnings
        )
        warnings_html = (
            f'<div style="margin-top: 24px;">'
            f'<h3 style="margin: 0 0 10px; font-size: 15px; font-weight: 600; color: #92400e;">'
            f"&#9888;&#65039; Warnings ({len(warnings)})</h3>{items}</div>"
        )

    error_html = ""
    if is_failed:
        error_msg = result_data.get("error", "Unknown error")
        error_html = (
            f'<div style="background: #fef2f2; padding: 16px 20px; margin: 20px 0; border-radius: 8px; '
            f'border: 1px solid #fecaca;">'
            f'<p style="margin: 0 0 6px; font-size: 13px; font-weight: 600; color: #dc2626; '
            f'text-transform: uppercase; letter-spacing: 0.5px;">Error Details</p>'
            f'<p style="margin: 0; font-size: 14px; color: #7f1d1d; line-height: 1.5;">{error_msg}</p></div>'
        )

    attachment_note = (
        '<p style="margin: 24px 0 0; font-size: 13px; color: #6b7280;">'
        "&#128206; The uploaded configuration file is attached for your reference.</p>"
    )

    body = f"{badge}{table_html}{warnings_html}{error_html}{attachment_note}"
    html = _build_email_shell("JLL Delta Share", f"Share Pack Provisioning — {strategy}", body)
    return subject, html


# Default 5-tuple for D2O event badge (must match ``event_labels["UPDATED"]`` shape).
_D2O_EVENT_STYLE_FALLBACK: Tuple[str, str, str, str, str] = (
    "Recipient Updated",
    "&#128295; UPDATED",
    "#7c3aed",
    "#f5f3ff",
    "#ddd6fe",
)


def _resolve_d2o_event_style(
    event_type: Optional[str],
    event_labels: Dict[str, Tuple[str, str, str, str, str]],
) -> Tuple[str, str, str, str, str]:
    """Resolve badge style tuple for ``build_d2o_activation_email``.

    Normalizes ``event_type``, validates arity (5), and never raises —
    mismatches log and return a safe fallback (common with mixed deployments).
    """
    fallback = event_labels.get("UPDATED", _D2O_EVENT_STYLE_FALLBACK)
    if not isinstance(fallback, tuple) or len(fallback) != 5:
        logger.error(f"D2O event_labels['UPDATED'] invalid ({fallback!r}); using module fallback")
        fallback = _D2O_EVENT_STYLE_FALLBACK

    key = (event_type or "").strip().upper()
    if not key or key not in event_labels:
        picked: Tuple[str, str, str, str, str] = fallback
    else:
        raw = event_labels[key]
        if isinstance(raw, tuple) and len(raw) == 5:
            picked = raw
        else:
            logger.error(f"D2O event_labels[{key!r}] has wrong shape ({raw!r}); using UPDATED fallback")
            picked = fallback

    return picked


def build_d2o_activation_email(
    recipient_name: str,
    activation_url: str,
    token_expiry: Optional[str],
    shares: List[str],
    share_assets: List[str],
    requestor: str,
    event_type: str = "NEW",
) -> tuple:
    """Build D2O activation URL notification email for configurators.

    Args:
        event_type: "NEW" (first creation), "ROTATED" (token rotated),
                    "EXTENDED" (expiry extended), "UPDATED" (other change)

    Returns:
        (subject, html_content) tuple. On unexpected build failures, returns a
        minimal HTML body so callers can still send via SendGrid without crashing.
    """
    event_labels: Dict[str, Tuple[str, str, str, str, str]] = {
        "NEW": ("New Recipient Created", "&#127381; NEW", "#16a34a", "#f0fdf4", "#bbf7d0"),
        "ROTATED": ("Token Rotated", "&#128260; ROTATED", "#d97706", "#fffbeb", "#fde68a"),
        "EXTENDED": ("Token Expiry Extended", "&#9200; EXTENDED", "#2563eb", "#eff6ff", "#bfdbfe"),
        "UPDATED": ("Recipient Updated", "&#128295; UPDATED", "#7c3aed", "#f5f3ff", "#ddd6fe"),
    }

    try:
        return _build_d2o_activation_email_body(
            recipient_name=recipient_name,
            activation_url=activation_url,
            token_expiry=token_expiry,
            shares=shares,
            share_assets=share_assets,
            requestor=requestor,
            event_type=event_type,
            event_labels=event_labels,
        )
    except Exception as build_err:
        logger.opt(exception=True).error(f"D2O activation email HTML build failed for '{recipient_name}': {build_err}")
        safe_recipient = html_module.escape(str(recipient_name), quote=True)
        safe_url = html_module.escape(str(activation_url), quote=True)
        safe_expiry = html_module.escape(str(token_expiry or "Never expires"), quote=True)
        safe_requestor = html_module.escape(str(requestor or ""), quote=True)
        subj = f"[SECURE] D2O activation — {recipient_name}"
        html_min = (
            '<!DOCTYPE html><html><body style="font-family: Arial, sans-serif;">'
            "<h2>JLL Delta Share — D2O activation</h2>"
            f"<p><strong>Recipient:</strong> {safe_recipient}</p>"
            f"<p><strong>Activation URL:</strong><br/>{safe_url}</p>"
            f"<p><strong>Token expiry:</strong> {safe_expiry}</p>"
            f"<p><strong>Requested by:</strong> {safe_requestor}</p>"
            '<p style="color:#666;font-size:12px;">'
            "Full template could not be rendered; use the activation URL above.</p>"
            "</body></html>"
        )
        return subj, html_min


def _build_d2o_activation_email_body(
    recipient_name: str,
    activation_url: str,
    token_expiry: Optional[str],
    shares: List[str],
    share_assets: List[str],
    requestor: str,
    event_type: str,
    event_labels: Dict[str, Tuple[str, str, str, str, str]],
) -> Tuple[str, str]:
    """Inner implementation for :func:`build_d2o_activation_email` (may raise)."""
    timestamp = datetime.now(timezone.utc).strftime("%B %d, %Y at %H:%M UTC")

    event_desc, event_badge_text, event_color, event_bg, event_border = _resolve_d2o_event_style(
        event_type,
        event_labels,
    )

    subject = f"[SECURE] D2O {event_desc} — {recipient_name}"
    expiry_display = token_expiry or "Never expires"

    rows_data = [
        ("Recipient", f"<strong>{recipient_name}</strong>"),
        (
            "Type",
            '<span style="background: #dbeafe; color: #1e40af; padding: 2px 8px; border-radius: 4px; font-size: 12px; font-weight: 600;">D2O (Databricks-to-Open)</span>',
        ),
        (
            "Event",
            f'<span style="background: {event_bg}; color: {event_color}; padding: 2px 10px; border-radius: 4px; font-size: 12px; font-weight: 700; border: 1px solid {event_border};">{event_badge_text}</span>',
        ),
        ("Token Expiry", expiry_display),
        ("Requested By", requestor),
        ("Generated At", timestamp),
    ]
    table_rows = "".join(_build_row(label, value, i % 2 == 1) for i, (label, value) in enumerate(rows_data))
    table_html = (
        f'<table style="width: 100%; border-collapse: collapse; border-radius: 8px; '
        f'overflow: hidden; border: 1px solid #eef0f2; margin: 16px 0;">'
        f"{table_rows}</table>"
    )

    # Activation URL — prominent display
    url_box = (
        f'<div style="background: linear-gradient(135deg, #eff6ff 0%, #dbeafe 100%); '
        f'border: 2px solid #93c5fd; border-radius: 10px; padding: 24px; margin: 20px 0; text-align: center;">'
        f'<p style="margin: 0 0 10px; font-size: 11px; font-weight: 700; color: #6b7280; '
        f'text-transform: uppercase; letter-spacing: 1.5px;">Activation URL</p>'
        f'<p style="margin: 0; font-size: 14px; word-break: break-all; color: #1d4ed8; '
        f'font-weight: 600; line-height: 1.6;">{activation_url}</p></div>'
    )

    # Security notice
    security_notice = (
        '<div style="background: #fffbeb; border: 1px solid #fde68a; border-radius: 8px; '
        'padding: 14px 18px; margin: 20px 0;">'
        '<p style="margin: 0; font-size: 13px; color: #92400e; line-height: 1.5;">'
        "<strong>&#128274; Security Notice:</strong> This activation URL provides access to shared data. "
        "Share it only with the intended recipient through a secure channel. "
        "Do not forward this email to unauthorized parties.</p></div>"
    )

    # Shares list
    shares_html = ""
    if shares:
        items = "".join(
            f'<div style="background: #f0fdf4; padding: 8px 12px; margin: 4px 0; border-radius: 6px; '
            f'font-size: 13px; color: #166534; border-left: 3px solid #22c55e;">{s}</div>'
            for s in shares
        )
        shares_html = (
            f'<div style="margin-top: 24px;">'
            f'<h3 style="margin: 0 0 10px; font-size: 15px; font-weight: 600; color: #1a1a1a;">'
            f"&#128194; Shares Attached</h3>{items}</div>"
        )

    # Assets list
    assets_html = ""
    if share_assets:
        items = "".join(
            f'<div style="background: #f8f9fa; padding: 6px 12px; margin: 3px 0; border-radius: 4px; '
            f"font-size: 12px; color: #374151; font-family: 'Courier New', monospace;\">{a}</div>"
            for a in share_assets[:20]
        )
        extra = ""
        if len(share_assets) > 20:
            extra = f'<p style="font-size: 12px; color: #6b7280; margin: 6px 0 0;">... and {len(share_assets) - 20} more assets</p>'
        assets_html = (
            f'<div style="margin-top: 24px;">'
            f'<h3 style="margin: 0 0 10px; font-size: 15px; font-weight: 600; color: #1a1a1a;">'
            f"&#128451; Accessible Share Assets</h3>{items}{extra}</div>"
        )

    body = f"{_build_status_badge(event_desc.upper(), False, False)}{table_html}{url_box}{security_notice}{shares_html}{assets_html}"
    html = _build_email_shell("JLL Delta Share", "D2O Recipient Activation", body)
    return subject, html
