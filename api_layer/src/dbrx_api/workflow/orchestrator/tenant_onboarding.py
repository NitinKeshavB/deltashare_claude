"""
Tenant Onboarding Orchestrator.

Processes tenant onboarding config (from queue consumer or sync call).
Creates/updates tenants, tenant_regions, and projects.
"""

import json
import re
import traceback
from typing import TYPE_CHECKING
from typing import Any
from typing import Dict
from typing import Optional
from uuid import UUID
from uuid import uuid4

if TYPE_CHECKING:
    from dbrx_api.settings import Settings

from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)


async def process_tenant_onboarding(
    pool,
    config: Dict[str, Any],
    tenant_pack_id: Optional[UUID] = None,
    settings: Optional["Settings"] = None,
) -> Dict[str, Any]:
    """Process tenant onboarding configuration.

    This is the core orchestration function — called by both:
      - Queue consumer (async background processing)
      - Direct API call (when queue is not available)

    Args:
        pool: asyncpg connection pool
        config: Parsed tenant onboarding YAML config dict
        tenant_pack_id: Optional tenant pack ID for status tracking
        settings: Optional merged Settings for notifications (queue worker / API)

    Returns:
        Dict with results (tenant_id, counts, warnings)
    """
    from dbrx_api.dependencies import is_valid_databricks_url
    from dbrx_api.workflow.db.repository_project import ProjectRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRegionRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRepository
    from dbrx_api.workflow.db.repository_tenant_pack import TenantPackRepository

    tenant_repo = TenantRepository(pool)
    tenant_region_repo = TenantRegionRepository(pool)
    project_repo = ProjectRepository(pool)
    tenant_pack_repo = TenantPackRepository(pool)

    tenant_config = config.get("tenant") or {}
    regions_config = config.get("regions") or []
    projects_config = config.get("projects") or []
    regions_to_delete = config.get("regions_to_delete") or []
    projects_to_delete = config.get("projects_to_delete") or []
    warnings: list[str] = []

    # ── Validate tenant name ─────────────────────────────────────────────
    tenant_name = (tenant_config.get("business_line") or tenant_config.get("tenant_name") or "").strip()
    if not tenant_name:
        raise ValueError("Tenant onboarding: 'tenant.tenant_name' or 'tenant.business_line' is required")

    logger.info(f"Tenant onboarding: processing tenant '{tenant_name}'")

    # ── Pre-flight validation ────────────────────────────────────────────
    validation_errors: list[str] = []

    def _validate_email(value: str, field_name: str) -> None:
        v = value.strip()
        if not v:
            return
        if "@" in v and "." not in v.split("@")[-1]:
            validation_errors.append(f"Invalid email in {field_name}: '{v}'")

    def _validate_email_list(values, field_name: str) -> None:
        if not values:
            return
        if isinstance(values, str):
            values = [v.strip() for v in values.split(",") if v.strip()]
        for v in values:
            _validate_email(v, field_name)

    _validate_email_list(tenant_config.get("executive_team"), "tenant.executive_team")
    _validate_email_list(
        tenant_config.get("configurator_team") or tenant_config.get("configurator_ad_group"),
        "tenant.configurator_team",
    )
    _validate_email(tenant_config.get("requestor_email") or "", "tenant.requestor_email")

    for i, proj in enumerate(projects_config):
        _validate_email_list(proj.get("approver"), f"projects[{i}].approver")
        _validate_email_list(proj.get("configurator"), f"projects[{i}].configurator")
        _validate_email(proj.get("requestor_email") or "", f"projects[{i}].requestor_email")

    # Validate source_workspace_urls — must be valid Databricks URLs
    _raw_sw_urls = tenant_config.get("source_workspace_urls") or tenant_config.get("source_workspace_ids") or []
    if isinstance(_raw_sw_urls, str):
        _raw_sw_urls = [s.strip() for s in _raw_sw_urls.split(",") if s.strip()]
    from dbrx_api.dependencies import check_workspace_reachable as _check_reachable

    for sw_url in _raw_sw_urls:
        sw_url_clean = str(sw_url).strip()
        if sw_url_clean.startswith("https://"):
            if not is_valid_databricks_url(sw_url_clean.rstrip("/") + "/"):
                validation_errors.append(
                    f"Invalid source_workspace_url: '{sw_url_clean}' — must be a valid Databricks URL"
                )
            else:
                # Reachability check for source workspace URL
                try:
                    reachable, reason = await _check_reachable(sw_url_clean.rstrip("/"))
                    if not reachable:
                        validation_errors.append(f"source_workspace_url not reachable: '{sw_url_clean}' — {reason}")
                    else:
                        logger.info(f"Source workspace URL '{sw_url_clean}' is reachable")
                except Exception as reach_err:
                    validation_errors.append(
                        f"source_workspace_url reachability check failed: '{sw_url_clean}' — {reach_err}"
                    )
        elif re.match(r"^(adb-?)?\d+$", sw_url_clean):
            # Legacy: numeric workspace ID — accept but warn
            pass
        else:
            validation_errors.append(
                f"Invalid source_workspace_url: '{sw_url_clean}' — must be a Databricks workspace URL (https://adb-xxx.azuredatabricks.net)"
            )

    for i, region_entry in enumerate(regions_config):
        ws_url = (region_entry.get("workspace_url") or "").strip()
        if ws_url:
            if not ws_url.startswith("https://"):
                validation_errors.append(f"regions[{i}].workspace_url must be HTTPS: '{ws_url}'")
            elif not is_valid_databricks_url(ws_url.rstrip("/") + "/"):
                validation_errors.append(
                    f"regions[{i}].workspace_url is not a valid Databricks URL: '{ws_url}'. "
                    "Must match *.azuredatabricks.net, *.cloud.databricks.com, or *.gcp.databricks.com"
                )
            else:
                # Reachability check — verify workspace is accessible
                try:
                    reachable, reason = await _check_reachable(ws_url.rstrip("/"))
                    if not reachable:
                        validation_errors.append(f"regions[{i}].workspace_url is not reachable: '{ws_url}' — {reason}")
                    else:
                        logger.info(f"Workspace URL '{ws_url}' is reachable")
                except Exception as reach_err:
                    validation_errors.append(
                        f"regions[{i}].workspace_url reachability check failed: '{ws_url}' — {reach_err}"
                    )

    if validation_errors:
        raise ValueError("Validation failed:\n" + "\n".join(f"  - {e}" for e in validation_errors))

    # ── Parse fields ─────────────────────────────────────────────────────
    executive_team = tenant_config.get("executive_team")
    if isinstance(executive_team, str):
        executive_team = [e.strip() for e in executive_team.split(",") if e.strip()]

    configurator_team = tenant_config.get("configurator_team") or tenant_config.get("configurator_ad_group")
    if isinstance(configurator_team, str):
        configurator_team = [c.strip() for c in configurator_team.split(",") if c.strip()]

    source_workspace_urls = (
        tenant_config.get("source_workspace_urls") or tenant_config.get("source_workspace_ids") or []
    )
    if isinstance(source_workspace_urls, str):
        source_workspace_urls = [s.strip() for s in source_workspace_urls.split(",") if s.strip()]
    source_workspace_urls_to_remove = (
        tenant_config.get("source_workspace_urls_to_remove")
        or tenant_config.get("source_workspace_ids_to_remove")
        or []
    )

    executive_team_to_remove = tenant_config.get("executive_team_to_remove") or []
    if isinstance(executive_team_to_remove, str):
        executive_team_to_remove = [e.strip() for e in executive_team_to_remove.split(",") if e.strip()]

    configurator_team_to_remove = tenant_config.get("configurator_team_to_remove") or []
    if isinstance(configurator_team_to_remove, str):
        configurator_team_to_remove = [c.strip() for c in configurator_team_to_remove.split(",") if c.strip()]

    requestor_email = tenant_config.get("requestor_email") or tenant_config.get("contact_email")

    # ── Advisory lock to prevent concurrent updates to same tenant ────────
    _lock_key = abs(hash(tenant_name)) % (2**31)
    logger.info(f"Tenant onboarding: acquiring advisory lock for '{tenant_name}'")

    async with pool.acquire() as _lock_conn:
        await _lock_conn.execute("SELECT pg_advisory_lock($1)", _lock_key)
        try:
            existing_tenant = await tenant_repo.get_by_name(tenant_name)

            if existing_tenant:
                tenant_id = UUID(str(existing_tenant["tenant_id"]))
                new_short_name = tenant_config.get("short_name") or existing_tenant.get("short_name")

                db_exec = existing_tenant.get("executive_team", "[]")
                if isinstance(db_exec, str):
                    db_exec = json.loads(db_exec)
                merged_exec = list(dict.fromkeys((db_exec or []) + (executive_team or [])))
                if executive_team_to_remove:
                    merged_exec = [e for e in merged_exec if e not in set(executive_team_to_remove)]

                db_config = existing_tenant.get("configurator_team", "[]")
                if isinstance(db_config, str):
                    db_config = json.loads(db_config)
                merged_config_team = list(dict.fromkeys((db_config or []) + (configurator_team or [])))
                if configurator_team_to_remove:
                    merged_config_team = [c for c in merged_config_team if c not in set(configurator_team_to_remove)]

                db_sw_urls = existing_tenant.get("source_workspace_urls", "[]")
                if isinstance(db_sw_urls, str):
                    db_sw_urls = json.loads(db_sw_urls)
                merged_sw_urls = list(dict.fromkeys((db_sw_urls or []) + source_workspace_urls))
                if source_workspace_urls_to_remove:
                    merged_sw_urls = [s for s in merged_sw_urls if s not in set(source_workspace_urls_to_remove)]

                new_requestor = requestor_email or existing_tenant.get("requestor_email")

                await tenant_repo.update_tenant(
                    tenant_id,
                    updated_by=new_requestor or "tenant_onboarding",
                    short_name=new_short_name,
                    executive_team=merged_exec,
                    configurator_team=merged_config_team,
                    requestor_email=new_requestor,
                    source_workspace_urls=merged_sw_urls,
                    change_reason="Updated via tenant onboarding",
                )
                tenant = await tenant_repo.get_current(tenant_id)
                logger.info(f"Tenant onboarding: updated tenant '{tenant_name}' (tenant_id={tenant_id})")
            else:
                tenant = await tenant_repo.get_or_create_by_name(
                    tenant_name,
                    created_by=requestor_email or "tenant_onboarding",
                    short_name=tenant_config.get("short_name"),
                    executive_team=executive_team,
                    configurator_team=configurator_team,
                    requestor_email=requestor_email,
                    source_workspace_urls=source_workspace_urls,
                )
                logger.info(f"Tenant onboarding: created tenant '{tenant_name}'")
        finally:
            await _lock_conn.execute("SELECT pg_advisory_unlock($1)", _lock_key)

    tenant_id = UUID(str(tenant["tenant_id"]))
    _was_new_tenant = not existing_tenant

    # ── Track changes for rollback ───────────────────────────────────────
    _created_region_ids: list[UUID] = []
    _deleted_region_ids: list[UUID] = []
    _created_project_ids: list[UUID] = []
    _updated_project_ids: list[UUID] = []
    _deleted_project_ids: list[UUID] = []

    try:
        return await _execute_tenant_onboarding(
            pool,
            tenant_repo,
            tenant_region_repo,
            project_repo,
            tenant_pack_repo,
            tenant_id,
            tenant_name,
            _was_new_tenant,
            regions_config,
            projects_config,
            regions_to_delete,
            projects_to_delete,
            requestor_email,
            configurator_team,
            tenant_pack_id,
            config,
            projects_config,
            warnings,
            _created_region_ids,
            _deleted_region_ids,
            _created_project_ids,
            _updated_project_ids,
            _deleted_project_ids,
            app_settings=settings,
        )
    except Exception as e:
        # ── ROLLBACK: undo all DB changes made during this run ───────────
        logger.error(f"Tenant onboarding failed — rolling back changes for '{tenant_name}': {e}")

        # Rollback created regions (soft-delete them)
        for rid in _created_region_ids:
            try:
                await tenant_region_repo.soft_delete(
                    rid, deleted_by="rollback", deletion_reason=f"Rollback: tenant onboarding failed — {e}"
                )
                logger.info(f"Rollback: soft-deleted region {rid}")
            except Exception as rb_err:
                logger.warning(f"Rollback: failed to soft-delete region {rid}: {rb_err}")

        # Rollback created projects (soft-delete them)
        for pid in _created_project_ids:
            try:
                await project_repo.soft_delete(
                    pid, deleted_by="rollback", deletion_reason=f"Rollback: tenant onboarding failed — {e}"
                )
                logger.info(f"Rollback: soft-deleted project {pid}")
            except Exception as rb_err:
                logger.warning(f"Rollback: failed to soft-delete project {pid}: {rb_err}")

        # Rollback new tenant (soft-delete if it was created in this run)
        if _was_new_tenant:
            try:
                await tenant_repo.soft_delete(
                    tenant_id, deleted_by="rollback", deletion_reason=f"Rollback: tenant onboarding failed — {e}"
                )
                logger.info(f"Rollback: soft-deleted tenant {tenant_id}")
            except Exception as rb_err:
                logger.warning(f"Rollback: failed to soft-delete tenant {tenant_id}: {rb_err}")

        # Note: updated tenants/projects are NOT rolled back (SCD2 preserves history,
        # re-uploading the original YAML will restore previous values)

        # Mark tenant_pack as FAILED
        if tenant_pack_id:
            try:
                await tenant_pack_repo.update_status(
                    tenant_pack_id,
                    status="FAILED",
                    error_message=str(e),
                    updated_by="rollback",
                )
            except Exception:
                pass

        raise


async def _execute_tenant_onboarding(
    pool,
    tenant_repo,
    tenant_region_repo,
    project_repo,
    tenant_pack_repo,
    tenant_id,
    tenant_name,
    _was_new_tenant,
    regions_config,
    projects_config_raw,
    regions_to_delete,
    projects_to_delete,
    requestor_email,
    configurator_team,
    tenant_pack_id,
    config,
    projects_config,
    warnings,
    _created_region_ids,
    _deleted_region_ids,
    _created_project_ids,
    _updated_project_ids,
    _deleted_project_ids,
    *,
    app_settings: Optional["Settings"] = None,
):
    """Execute tenant onboarding DB operations with change tracking for rollback.

    ``app_settings`` is keyword-only so a positional-argument mismatch cannot shift
    values onto the wrong parameter (which previously surfaced as confusing email errors).
    """

    # ── Process regions ──────────────────────────────────────────────────
    regions_created = 0
    for region_entry in regions_config:
        region = (region_entry.get("region") or "").strip().upper()
        workspace_url = (region_entry.get("workspace_url") or "").strip()
        if not region or not workspace_url:
            continue
        if region not in ("AM", "EMEA"):
            raise ValueError(f"Invalid region '{region}'. Must be 'AM' or 'EMEA'.")

        existing_region = await tenant_region_repo.get_by_tenant_and_region(tenant_id, region)
        if existing_region:
            if existing_region["workspace_url"] != workspace_url:
                raise ValueError(
                    f"Region '{region}' already registered with workspace_url '{existing_region['workspace_url']}'. "
                    f"Cannot change to '{workspace_url}'. Use CRUD API to update."
                )
            # Region exists with same URL — no-op
        else:
            # Check for soft-deleted region with same tenant+region — reuse its ID
            _reuse_region_id = None
            try:
                async with pool.acquire() as _conn:
                    _del_row = await _conn.fetchrow(
                        """
                        SELECT * FROM deltashare.tenant_regions
                        WHERE tenant_id = $1 AND region = $2 AND is_current = true AND is_deleted = true
                        """,
                        tenant_id,
                        region,
                    )
                    if _del_row:
                        _reuse_region_id = UUID(str(_del_row["tenant_region_id"]))
            except Exception:
                pass

            _new_region_id = _reuse_region_id or uuid4()
            await tenant_region_repo.create_tenant_region(
                tenant_region_id=_new_region_id,
                tenant_id=tenant_id,
                region=region,
                workspace_url=workspace_url,
                created_by=requestor_email or "tenant_onboarding",
            )
            _created_region_ids.append(_new_region_id)
            regions_created += 1

    # ── Soft-delete regions ──────────────────────────────────────────────
    regions_deleted = 0
    for region_entry in regions_to_delete:
        region = (
            (region_entry.get("region") or "").strip().upper()
            if isinstance(region_entry, dict)
            else str(region_entry).strip().upper()
        )
        if not region:
            continue
        existing_region = await tenant_region_repo.get_by_tenant_and_region(tenant_id, region)
        if existing_region:
            region_id = UUID(str(existing_region["tenant_region_id"]))
            await tenant_region_repo.soft_delete(
                region_id,
                deleted_by=requestor_email or "tenant_onboarding",
                deletion_reason=f"Region '{region}' deleted via tenant onboarding",
            )
            regions_deleted += 1
        else:
            warnings.append(f"Region '{region}' not found — skipping delete")

    # ── Process projects ─────────────────────────────────────────────────
    projects_created = 0
    projects_updated = 0
    for proj_entry in projects_config:
        proj_name = (proj_entry.get("name") or "").strip()
        if not proj_name:
            continue

        approver_add = proj_entry.get("approver") or []
        if isinstance(approver_add, str):
            approver_add = [a.strip() for a in approver_add.split(",") if a.strip()]
        approver_remove = proj_entry.get("approver_to_remove") or []
        if isinstance(approver_remove, str):
            approver_remove = [a.strip() for a in approver_remove.split(",") if a.strip()]

        configurator_add = proj_entry.get("configurator") or []
        if isinstance(configurator_add, str):
            configurator_add = [c.strip() for c in configurator_add.split(",") if c.strip()]
        configurator_remove = proj_entry.get("configurator_to_remove") or []
        if isinstance(configurator_remove, str):
            configurator_remove = [c.strip() for c in configurator_remove.split(",") if c.strip()]

        proj_requestor = proj_entry.get("requestor_email") or requestor_email

        existing_project = await project_repo.get_by_tenant_and_name(tenant_id, proj_name)
        if existing_project:
            project_id = UUID(str(existing_project["project_id"]))
            yaml_client = proj_entry.get("client")
            db_client = existing_project.get("client")
            if yaml_client and db_client and yaml_client != db_client:
                warnings.append(
                    f"Project '{proj_name}': client cannot be changed (current='{db_client}', requested='{yaml_client}')"
                )

            db_approver = existing_project.get("approver", "[]")
            if isinstance(db_approver, str):
                db_approver = json.loads(db_approver)
            merged_approver = list(dict.fromkeys((db_approver or []) + approver_add))
            if approver_remove:
                merged_approver = [a for a in merged_approver if a not in set(approver_remove)]

            db_configurator = existing_project.get("configurator", "[]")
            if isinstance(db_configurator, str):
                db_configurator = json.loads(db_configurator)
            merged_configurator = list(dict.fromkeys((db_configurator or []) + configurator_add))
            if configurator_remove:
                merged_configurator = [c for c in merged_configurator if c not in set(configurator_remove)]

            await project_repo.update_project(
                project_id,
                updated_by=proj_requestor or "tenant_onboarding",
                approver=merged_approver,
                configurator=merged_configurator,
                description=proj_entry.get("description") or existing_project.get("description", ""),
                requestor_email=proj_requestor,
                change_reason="Updated via tenant onboarding",
            )
            _updated_project_ids.append(project_id)
            projects_updated += 1
        else:
            new_project = await project_repo.get_or_create_by_tenant_and_name(
                tenant_id,
                proj_name,
                created_by=proj_requestor or "tenant_onboarding",
                approver=approver_add,
                configurator=configurator_add,
                description=proj_entry.get("description"),
                client=proj_entry.get("client"),
                requestor_email=proj_requestor,
            )
            _created_project_ids.append(UUID(str(new_project["project_id"])))
            projects_created += 1

    # ── Soft-delete projects ─────────────────────────────────────────────
    projects_deleted = 0
    for proj_entry in projects_to_delete:
        proj_name = (proj_entry.get("name") or "").strip() if isinstance(proj_entry, dict) else str(proj_entry).strip()
        if not proj_name:
            continue
        existing_project = await project_repo.get_by_tenant_and_name(tenant_id, proj_name)
        if existing_project:
            project_id_del = UUID(str(existing_project["project_id"]))
            await project_repo.soft_delete(
                project_id_del,
                deleted_by=requestor_email or "tenant_onboarding",
                deletion_reason=f"Project '{proj_name}' deleted via tenant onboarding",
            )
            projects_deleted += 1
        else:
            warnings.append(f"Project '{proj_name}' not found — skipping delete")

    # ── Update tenant_pack status ────────────────────────────────────────
    if tenant_pack_id:
        await tenant_pack_repo.update_status(
            tenant_pack_id,
            status="COMPLETED",
            tenant_id=tenant_id,
            regions_created=regions_created,
            projects_created=projects_created,
            projects_updated=projects_updated,
            updated_by=requestor_email or "tenant_onboarding",
        )
        try:
            await tenant_repo.update_tenant(
                tenant_id,
                updated_by=requestor_email or "tenant_onboarding",
                tenant_pack_id=tenant_pack_id,
                change_reason=f"Linked to tenant_pack {tenant_pack_id}",
            )
        except Exception as link_err:
            warnings.append(f"tenant_pack_id link not set: {link_err}")

    result = {
        "TenantName": tenant_name,
        "TenantId": str(tenant_id),
        "TenantPackId": str(tenant_pack_id) if tenant_pack_id else None,
        "RegionsCreated": regions_created,
        "RegionsDeleted": regions_deleted,
        "ProjectsCreated": projects_created,
        "ProjectsUpdated": projects_updated,
        "ProjectsDeleted": projects_deleted,
        "Warnings": warnings,
    }

    logger.success(f"Tenant onboarding complete: {result}")

    # ── Send email notification ──────────────────────────────────────────
    _email_result = None
    try:
        import os

        from dbrx_api.workflow.email.email_service import build_tenant_onboarding_email
        from dbrx_api.workflow.email.email_service import send_email

        _email_status = "COMPLETED_WITH_WARNINGS" if warnings else "COMPLETED"
        _notif_type = "TENANT_ONBOARDING_WARNING" if warnings else "TENANT_ONBOARDING_SUCCESS"

        # Step 1: Check notifications enabled (same resolution as send_email)
        from dbrx_api.workflow.email.email_service import notifications_runtime_flags

        _nf = notifications_runtime_flags(app_settings)
        _notif_enabled = bool(_nf["enable_notifications_effective"])
        if not _notif_enabled:
            _email_result = "NOTIFICATIONS_DISABLED"
            logger.warning(
                "Tenant onboarding email: notifications disabled",
                tenant_pack_id=str(tenant_pack_id) if tenant_pack_id else None,
                enable_notifications_env_effective=_nf["enable_notifications_env_effective"],
                enable_notifications_settings=_nf["enable_notifications_settings"],
                settings_load_error=_nf["settings_load_error"],
            )
        else:
            # Step 2: Resolve recipients
            _to_emails = [requestor_email or ""] + (configurator_team or [])
            _to_emails = [e for e in _to_emails if e and "@" in e]
            logger.info(
                "Tenant onboarding email: recipients={}",
                _to_emails,
                tenant_pack_id=str(tenant_pack_id) if tenant_pack_id else None,
            )

            if not _to_emails:
                _email_result = f"NO_RECIPIENTS (requestor={requestor_email}, configurators={configurator_team})"
                logger.warning(_email_result, tenant_pack_id=str(tenant_pack_id) if tenant_pack_id else None)
            else:
                # Step 3: Resolve SendGrid key
                _sg_key = os.environ.get("SENDGRID_API_KEY") or os.environ.get("sendgrid_api_key")
                if not _sg_key:
                    try:
                        from dbrx_api.settings import Settings

                        _sg_key = Settings().sendgrid_api_key
                    except Exception:
                        pass
                if not _sg_key:
                    _email_result = "NO_SENDGRID_KEY"
                    logger.warning(
                        "Tenant onboarding email: SendGrid API key not found",
                        tenant_pack_id=str(tenant_pack_id) if tenant_pack_id else None,
                    )
                else:
                    # Step 4: Build email
                    logger.info(
                        "Tenant onboarding email: building HTML for status={}",
                        _email_status,
                        tenant_pack_id=str(tenant_pack_id) if tenant_pack_id else None,
                    )
                    _projects_list = [p.get("name", "") for p in projects_config if p.get("name")]
                    _clients_list = [p.get("client", "") for p in projects_config if p.get("client")]
                    email_data = {
                        "requestor": requestor_email,
                        "projects": _projects_list,
                        "clients": _clients_list,
                        **result,
                    }
                    subj, html = build_tenant_onboarding_email(tenant_name, _email_status, email_data, warnings)

                    # Step 5: Build attachment and send
                    _yaml_bytes = json.dumps(config, indent=2, default=str).encode("utf-8")
                    _attachment = {
                        "filename": "tenant_onboarding.yaml",
                        "content_bytes": _yaml_bytes,
                        "content_type": "application/x-yaml",
                    }

                    sent = await send_email(
                        _to_emails,
                        subj,
                        html,
                        attachments=[_attachment],
                        notification_type=_notif_type,
                        related_entity_type="tenant_pack",
                        related_entity_id=tenant_pack_id,
                        db_pool=pool,
                        sendgrid_api_key=_sg_key,
                        settings=app_settings,
                    )
                    _email_result = "SENT" if sent else "SEND_FAILED"
                    logger.info(
                        "Tenant onboarding email: result={}",
                        _email_result,
                        tenant_pack_id=str(tenant_pack_id) if tenant_pack_id else None,
                    )

    except Exception as email_err:
        _tb = traceback.format_exc()
        _email_result = f"ERROR: {type(email_err).__name__}: {email_err} | traceback_tail={_tb[-1200:]}"
        logger.opt(exception=True).error(
            "Failed to send tenant onboarding email: %s | tenant_pack_id=%s",
            email_err,
            str(tenant_pack_id) if tenant_pack_id else None,
        )

    # Persist email outcome to DB (safe — preserves all existing fields)
    if tenant_pack_id and _email_result and _email_result != "SENT":
        try:
            await tenant_pack_repo.patch_email_outcome(tenant_pack_id, _email_result)
        except Exception as patch_err:
            logger.error("Failed to persist email outcome: {}", patch_err)

    return result
