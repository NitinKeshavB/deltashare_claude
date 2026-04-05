"""
Share Pack Email Notifier — sends emails on provisioning completion/failure.

Called from provisioning.py, provisioning_update.py, and provisioning_delete.py
after each provisioning run completes or fails.
"""

import json
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from uuid import UUID

from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)


async def notify_sharepack_result(
    pool,
    share_pack: Dict[str, Any],
    status: str,
    strategy: str,
    warnings: List[str],
    error_message: str = "",
    created_resources: Optional[Dict[str, Any]] = None,
) -> None:
    """Send email notification for share pack provisioning result.

    Sends to requestor + configurator (from project DB record).
    Attaches the share pack YAML content.

    Args:
        pool: DB connection pool (DomainDBPool or asyncpg.Pool)
        share_pack: Share pack dict (must have 'config', 'share_pack_id')
        status: "COMPLETED", "COMPLETED_WITH_WARNINGS", or "FAILED"
        strategy: "NEW", "UPDATE", or "DELETE"
        warnings: List of warning messages
        error_message: Error message (for FAILED status)
        created_resources: Dict of created resource counts
    """
    try:
        from dbrx_api.workflow.email.email_service import build_sharepack_email
        from dbrx_api.workflow.email.email_service import send_email

        config = share_pack.get("config") or {}
        if isinstance(config, str):
            config = json.loads(config)

        share_pack_id = share_pack.get("share_pack_id")
        metadata = config.get("metadata") or {}
        requestor = metadata.get("requestor") or ""
        share_pack_name = share_pack.get("share_pack_name") or f"SharePack_{share_pack_id}"

        # Resolve configurator from project DB
        configurator_emails: list[str] = []
        try:
            from dbrx_api.workflow.db.repository_project import ProjectRepository
            from dbrx_api.workflow.db.repository_tenant import TenantRepository

            actual_pool = pool.pool if hasattr(pool, "pool") else pool
            tenant_name = metadata.get("tenant") or metadata.get("business_line") or ""
            project_name = metadata.get("project_name") or "default"

            if tenant_name:
                tenant_repo = TenantRepository(actual_pool)
                tenant = await tenant_repo.get_by_name(tenant_name.strip())
                if tenant:
                    project_repo = ProjectRepository(actual_pool)
                    project = await project_repo.get_by_tenant_and_name(
                        UUID(str(tenant["tenant_id"])), project_name.strip()
                    )
                    if project:
                        db_config = project.get("configurator", "[]")
                        if isinstance(db_config, str):
                            db_config = json.loads(db_config)
                        configurator_emails = db_config or []
        except Exception as resolve_err:
            logger.debug(f"Could not resolve configurator for email: {resolve_err}")

        to_emails = [requestor] + configurator_emails
        if not any(e and "@" in e for e in to_emails):
            logger.debug("No valid email recipients for share pack notification — skipping")
            return

        # Build result data
        result_data: Dict[str, Any] = {"requestor": requestor}
        if error_message:
            result_data["error"] = error_message
        if created_resources:
            result_data["recipients_count"] = len(created_resources.get("recipients") or [])
            result_data["shares_count"] = len(created_resources.get("shares") or [])
            result_data["pipelines_count"] = len(created_resources.get("pipelines") or [])
            result_data["jobs_count"] = len(created_resources.get("jobs") or [])

        # Determine email status
        if status == "FAILED":
            email_status = "FAILED"
            notif_type = "PROVISION_FAILURE"
        elif warnings:
            email_status = "COMPLETED_WITH_WARNINGS"
            notif_type = "PROVISION_WARNING"
        else:
            email_status = "COMPLETED"
            notif_type = "PROVISION_SUCCESS"

        subj, html = build_sharepack_email(share_pack_name, strategy, email_status, result_data, warnings)

        # Build YAML attachment from config
        yaml_bytes = json.dumps(config, indent=2, default=str).encode("utf-8")
        attachment = {
            "filename": f"{share_pack_name}.yaml",
            "content_bytes": yaml_bytes,
            "content_type": "application/x-yaml",
        }

        # Get SendGrid API key from settings
        sg_api_key = None
        try:
            import os

            sg_api_key = os.environ.get("SENDGRID_API_KEY") or os.environ.get("sendgrid_api_key")
            if not sg_api_key:
                from dbrx_api.settings import Settings

                sg_api_key = Settings().sendgrid_api_key
        except Exception:
            pass

        await send_email(
            to_emails,
            subj,
            html,
            attachments=[attachment],
            notification_type=notif_type,
            related_entity_type="share_pack",
            related_entity_id=UUID(str(share_pack_id)) if share_pack_id else None,
            db_pool=pool,
            sendgrid_api_key=sg_api_key,
        )

    except Exception as e:
        logger.warning(f"Failed to send share pack email notification: {e}")
