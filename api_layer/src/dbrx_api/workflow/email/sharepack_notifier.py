"""
Share Pack Email Notifier — sends emails on provisioning completion/failure.

Called from provisioning.py, provisioning_update.py, and provisioning_delete.py
after each provisioning run completes or fails.
"""

import json
import os
from typing import TYPE_CHECKING
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple
from typing import cast
from uuid import UUID

if TYPE_CHECKING:
    from dbrx_api.settings import Settings

from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)

_METADATA_EMAIL_FIELDS = ("requestor", "contact_email", "configurator", "approver", "executive_team")


def _emails_from_metadata_field(value: Any) -> List[str]:
    """Split a comma-separated metadata email field into stripped parts."""
    if not value or not isinstance(value, str):
        return []
    return [p.strip() for p in value.split(",") if p.strip()]


def _dedupe_emails_preserve_order(emails: List[str]) -> List[str]:
    """Deduplicate addresses case-insensitively; keep first occurrence."""
    seen: set[str] = set()
    out: List[str] = []
    for raw in emails:
        if not raw or not raw.strip() or "@" not in raw:
            continue
        e = raw.strip()
        key = e.lower()
        if key in seen:
            continue
        seen.add(key)
        out.append(e)
    return out


def _configurator_list_from_project_row(project: Any) -> List[str]:
    """Parse ``configurator`` JSON/list from a project row."""
    db_config = project.get("configurator", "[]")
    if isinstance(db_config, str):
        db_config = json.loads(db_config)
    return list(db_config or [])


async def _resolve_db_configurator_emails(pool: Any, metadata: Dict[str, Any]) -> List[str]:
    """Load configurator addresses from tenant/project when metadata names a tenant."""
    from dbrx_api.workflow.db.repository_project import ProjectRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    actual_pool = pool.pool if hasattr(pool, "pool") else pool
    tenant_name = (metadata.get("tenant") or metadata.get("business_line") or "").strip()
    project_name = (metadata.get("project_name") or "default").strip()
    if not tenant_name:
        logger.info(
            "Share pack email: skipping DB configurator lookup (empty tenant/business_line in metadata)",
            metadata_tenant=metadata.get("tenant"),
            metadata_business_line=metadata.get("business_line"),
            metadata_project_name=metadata.get("project_name"),
        )
        return []

    try:
        tenant_repo = TenantRepository(actual_pool)
        tenant = await tenant_repo.get_by_name(tenant_name)
        if not tenant:
            logger.info(
                "Share pack email: tenant not found for DB configurator lookup",
                tenant_name=tenant_name,
                project_name=project_name,
            )
            return []

        project_repo = ProjectRepository(actual_pool)
        project = await project_repo.get_by_tenant_and_name(
            UUID(str(tenant["tenant_id"])),
            project_name,
        )
        if not project:
            logger.info(
                "Share pack email: project not found for DB configurator lookup",
                tenant_name=tenant_name,
                project_name=project_name,
            )
            return []
        return _configurator_list_from_project_row(project)
    except Exception as resolve_err:
        logger.warning(
            "Could not resolve configurator emails from DB",
            tenant_name=tenant_name,
            project_name=project_name,
            error=str(resolve_err),
            exc_info=True,
        )
        return []


async def resolve_d2o_configurator_emails(pool: Any, metadata: Dict[str, Any]) -> List[str]:
    """Configurator addresses for D2O activation emails (YAML ``metadata.configurator`` + DB project)."""
    meta_cfg = _emails_from_metadata_field(metadata.get("configurator"))
    db_cfg = await _resolve_db_configurator_emails(pool, metadata)
    return _dedupe_emails_preserve_order(meta_cfg + db_cfg)


def _notification_labels(status: str, warnings: List[str]) -> Tuple[str, str]:
    """Map provisioning outcome to (email_status, notification_type)."""
    if status == "FAILED":
        return "FAILED", "PROVISION_FAILURE"
    if warnings:
        return "COMPLETED_WITH_WARNINGS", "PROVISION_WARNING"
    return "COMPLETED", "PROVISION_SUCCESS"


def _result_data_for_email(
    requestor: str,
    error_message: str,
    created_resources: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    """Build the template context dict for share pack result emails."""
    result_data: Dict[str, Any] = {"requestor": requestor}
    if error_message:
        result_data["error"] = error_message
    if created_resources:
        result_data["recipients_count"] = len(created_resources.get("recipients") or [])
        result_data["shares_count"] = len(created_resources.get("shares") or [])
        result_data["pipelines_count"] = len(created_resources.get("pipelines") or [])
        result_data["jobs_count"] = len(created_resources.get("jobs") or [])
    return result_data


def _resolve_sendgrid_api_key(settings: Optional["Settings"] = None) -> Optional[str]:
    """Return SendGrid API key from environment, optional merged Settings, or fresh Settings()."""
    key = (
        os.environ.get("SENDGRID_API_KEY")
        or os.environ.get("sendgrid_api_key")
        or os.environ.get("APPSETTING_SENDGRID_API_KEY")
    )
    if key:
        return key
    if settings is not None and settings.sendgrid_api_key:
        return cast(Optional[str], settings.sendgrid_api_key)
    try:
        from dbrx_api.settings import Settings

        return cast(Optional[str], Settings().sendgrid_api_key)
    except Exception:
        return None


async def _send_share_pack_email_dispatch(
    pool: Any,
    to_emails: List[str],
    share_pack_name: str,
    notif_type: str,
    subj: str,
    html: str,
    yaml_bytes: bytes,
    share_pack_id: Any,
    settings: Optional["Settings"] = None,
) -> bool:
    """Invoke ``send_email`` for a share pack attachment; return whether it was sent."""
    from dbrx_api.workflow.email.email_service import send_email

    attachment = {
        "filename": f"{share_pack_name}.yaml",
        "content_bytes": yaml_bytes,
        "content_type": "application/x-yaml",
    }
    sent = await send_email(
        to_emails,
        subj,
        html,
        attachments=[attachment],
        notification_type=notif_type,
        related_entity_type="share_pack",
        related_entity_id=UUID(str(share_pack_id)) if share_pack_id else None,
        db_pool=pool,
        sendgrid_api_key=_resolve_sendgrid_api_key(settings),
        settings=settings,
    )
    if not sent:
        logger.warning(
            "Share pack email was not sent (share_pack_id=%s, notification_type=%s, subject=%r)",
            share_pack_id,
            notif_type,
            subj,
        )
    return bool(sent)


async def notify_sharepack_result(
    pool: Any,
    share_pack: Dict[str, Any],
    status: str,
    strategy: str,
    warnings: List[str],
    error_message: str = "",
    created_resources: Optional[Dict[str, Any]] = None,
    settings: Optional["Settings"] = None,
) -> bool:
    """Email requestor/configurators after provisioning; return True if SendGrid accepted."""
    try:
        from dbrx_api.workflow.email.email_service import build_sharepack_email

        config = share_pack.get("config") or {}
        if isinstance(config, str):
            config = json.loads(config)

        share_pack_id = share_pack.get("share_pack_id")
        metadata = config.get("metadata") or {}
        requestor = metadata.get("requestor") or ""
        share_pack_name = share_pack.get("share_pack_name") or f"SharePack_{share_pack_id}"

        metadata_candidates: List[str] = []
        for field in _METADATA_EMAIL_FIELDS:
            metadata_candidates.extend(_emails_from_metadata_field(metadata.get(field)))
        db_configurator_candidates = await _resolve_db_configurator_emails(pool, metadata)
        to_candidates: List[str] = []
        to_candidates.extend(metadata_candidates)
        to_candidates.extend(db_configurator_candidates)
        to_emails = _dedupe_emails_preserve_order(to_candidates)

        logger.info(
            "Share pack email recipient resolution",
            share_pack_id=str(share_pack_id) if share_pack_id else None,
            metadata_fields_checked=list(_METADATA_EMAIL_FIELDS),
            metadata_candidate_count=len(metadata_candidates),
            db_configurator_candidate_count=len(db_configurator_candidates),
            deduplicated_count=len(to_emails),
        )

        if not to_emails:
            logger.warning(
                "No valid email recipients for share pack notification — skipping",
                share_pack_id=str(share_pack_id) if share_pack_id else None,
                strategy=strategy,
                status=status,
                metadata_requestor=requestor,
                metadata_contact_email=metadata.get("contact_email"),
                metadata_configurator=metadata.get("configurator"),
            )
            return False

        email_status, notif_type = _notification_labels(status, warnings)
        result_data = _result_data_for_email(requestor, error_message, created_resources)
        subj, html = build_sharepack_email(share_pack_name, strategy, email_status, result_data, warnings)
        yaml_bytes = json.dumps(config, indent=2, default=str).encode("utf-8")

        return await _send_share_pack_email_dispatch(
            pool,
            to_emails,
            share_pack_name,
            notif_type,
            subj,
            html,
            yaml_bytes,
            share_pack_id,
            settings=settings,
        )

    except Exception as e:
        logger.warning("Failed to send share pack email notification: {}", str(e), exc_info=True)
        return False
