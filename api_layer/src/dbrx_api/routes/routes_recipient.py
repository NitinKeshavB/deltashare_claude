import ipaddress
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import Optional

from databricks.sdk.service.sharing import AuthenticationType
from databricks.sdk.service.sharing import RecipientInfo
from dbrx_api.dependencies import get_workspace_url
from dbrx_api.dltshr.recipient import add_recipient_ip
from dbrx_api.dltshr.recipient import create_recipient_d2d as create_recipient_for_d2d
from dbrx_api.dltshr.recipient import create_recipient_d2o as create_recipient_for_d2o
from dbrx_api.dltshr.recipient import delete_recipient
from dbrx_api.dltshr.recipient import get_recipients as get_recipient_by_name
from dbrx_api.dltshr.recipient import list_recipients
from dbrx_api.dltshr.recipient import revoke_recipient_ip
from dbrx_api.dltshr.recipient import rotate_recipient_token
from dbrx_api.dltshr.recipient import update_recipient_description
from dbrx_api.dltshr.recipient import update_recipient_expiration_time
from dbrx_api.schemas.schemas import GetRecipientsQueryParams
from dbrx_api.schemas.schemas import GetRecipientsResponse
from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Query
from fastapi import Request
from fastapi import Response
from fastapi import status
from fastapi.responses import JSONResponse
from loguru import logger

ROUTER_RECIPIENT = APIRouter(tags=["Recipients"])


async def _resolve_contact_email_from_workspace(request: Request, workspace_url: str) -> Optional[str]:
    """Return comma-separated configurator_team emails for workspace URL, or None."""
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return None
    try:
        import json as _j

        from dbrx_api.workflow.db.repository_tenant import TenantRegionRepository

        pool = request.app.state.domain_db_pool.pool
        region_repo = TenantRegionRepository(pool)
        tenant = await region_repo.get_tenant_by_workspace_url(workspace_url)
        if not tenant:
            return None
        ct = tenant.get("configurator_team", [])
        if isinstance(ct, str):
            ct = _j.loads(ct)
        return ", ".join(ct) if ct else None
    except Exception:
        return None


async def _sync_recipient_to_db(
    request: Request,
    recipient_name: str,
    workspace_url: str,
    request_source: str = "api",
    token_expiry_days: Optional[int] = None,
    token_rotation_enabled: Optional[bool] = None,
    token_expires_on: Optional[datetime] = None,
) -> dict:
    """Upsert recipient from Databricks; optional token fields; one retry; returns synced and error."""
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return {"synced": False, "error": "No DB pool configured"}

    import asyncio

    max_attempts = 2
    last_error = None

    for attempt in range(1, max_attempts + 1):
        try:
            from dbrx_api.workflow.db.repository_recipient import RecipientRepository

            repo = RecipientRepository(request.app.state.domain_db_pool.pool)
            updated = get_recipient_by_name(recipient_name, workspace_url)
            if not updated:
                return {"synced": False, "error": f"Recipient '{recipient_name}' not found in Databricks"}
            current_ips: list = []
            if updated.ip_access_list and getattr(updated.ip_access_list, "allowed_ip_addresses", None):
                current_ips = list(updated.ip_access_list.allowed_ip_addresses)
            rtype = "D2D" if updated.authentication_type == AuthenticationType.DATABRICKS else "D2O"
            desc = ""
            if hasattr(updated, "comment") and updated.comment:
                desc = updated.comment.strip()
            databricks_id = str(getattr(updated, "id", recipient_name) or recipient_name)
            dbrx_org = None
            if rtype == "D2D" and hasattr(updated, "data_recipient_global_metastore_id"):
                dbrx_org = updated.data_recipient_global_metastore_id
            _contact = await _resolve_contact_email_from_workspace(request, workspace_url)
            await repo.create_or_upsert_from_api(
                recipient_name=recipient_name,
                databricks_recipient_id=databricks_id,
                recipient_type=rtype,
                recipient_contact_email=_contact,
                ip_access_list=current_ips if rtype == "D2O" else None,
                description=desc,
                recipient_databricks_org=dbrx_org,
                created_by="api",
                request_source=request_source,
                token_expiry_days=token_expiry_days,
                token_rotation_enabled=token_rotation_enabled,
                token_expires_on=token_expires_on,
            )
            logger.info("Synced recipient state to workflow DB after API update", recipient_name=recipient_name)
            return {"synced": True, "error": None}
        except Exception as db_err:
            last_error = str(db_err)
            if attempt < max_attempts:
                logger.warning(
                    "DB sync failed for recipient (attempt %d/%d), retrying...",
                    attempt,
                    max_attempts,
                    recipient_name=recipient_name,
                    error=last_error,
                )
                await asyncio.sleep(1)
            else:
                logger.error(
                    "DB sync failed for recipient after %d attempts — Databricks and DB may be out of sync",
                    max_attempts,
                    recipient_name=recipient_name,
                    error=last_error,
                )

    return {"synced": False, "error": last_error}


async def _sync_activation_token_to_db(
    request: Request,
    recipient_info: RecipientInfo,
    recipient_name: str,
    change_reason: str = "Token generated via API",
    is_rotation: bool = False,
    token_expiry_in_days: Optional[int] = None,
    old_token_expire_in_seconds: int = 0,
) -> None:
    """Best-effort DB write for D2O tokens; rotation expires prior ACTIVE row."""
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return
    try:
        from uuid import uuid4

        from dbrx_api.workflow.db.repository_activation_token import RecipientActivationTokenRepository
        from dbrx_api.workflow.db.repository_recipient import RecipientRepository

        pool = request.app.state.domain_db_pool.pool
        token_repo = RecipientActivationTokenRepository(pool)

        recip_repo = RecipientRepository(pool)
        existing = await recip_repo.list_by_recipient_name(recipient_name)
        recipient_id = existing[0]["recipient_id"] if existing else uuid4()

        _old_expires_at: Optional[datetime] = None
        if is_rotation:
            if old_token_expire_in_seconds > 0:
                _old_expires_at = datetime.now(timezone.utc) + timedelta(seconds=old_token_expire_in_seconds)
            elif old_token_expire_in_seconds == 0:
                _old_expires_at = datetime.now(timezone.utc)
            await token_repo.mark_rotated(
                recipient_name,
                created_by="api",
                old_token_expires_at=_old_expires_at,
            )

        # Carry forward token_expiry_in_days from the previous token record if not provided
        _token_expiry_in_days = token_expiry_in_days
        if _token_expiry_in_days is None:
            prev_tokens = await token_repo.list_by_recipient_name(recipient_name)
            if prev_tokens:
                _token_expiry_in_days = prev_tokens[0].get("token_expiry_in_days")

        activation_url = None
        generated_at = datetime.now(timezone.utc)
        expiry_dt = None
        token_id = None
        activated = bool(getattr(recipient_info, "activated", False))

        tokens = getattr(recipient_info, "tokens", None)
        if tokens:
            token = tokens[-1]
            activation_url = getattr(token, "activation_url", None) or getattr(recipient_info, "activation_url", None)
            created_ms = getattr(token, "created_at", None)
            if created_ms:
                generated_at = datetime.fromtimestamp(created_ms / 1000, tz=timezone.utc)
            expiry_ms = getattr(token, "expiration_time", None)
            if expiry_ms:
                expiry_dt = datetime.fromtimestamp(expiry_ms / 1000, tz=timezone.utc)
            token_id = getattr(token, "id", None)
        else:
            activation_url = getattr(recipient_info, "activation_url", None)

        await token_repo.record_token(
            recipient_id=recipient_id,
            recipient_name=recipient_name,
            activation_url=activation_url,
            token_generated_at=generated_at,
            token_expiry_in_days=_token_expiry_in_days,
            token_expiry_in_databricks=expiry_dt,
            old_token_expires_at=_old_expires_at,
            token_status="ACTIVE",
            databricks_token_id=token_id,
            activated=activated,
            request_source="api",
            created_by="api",
            change_reason=change_reason,
        )
        logger.info("Synced activation token to workflow DB", recipient_name=recipient_name)
    except Exception as db_err:
        logger.warning(
            "Best-effort activation token DB sync failed (Databricks op succeeded)",
            recipient_name=recipient_name,
            error=str(db_err),
        )


async def _send_d2o_activation_email(
    request: Request,
    recipient_info,
    recipient_name: str,
    event_type: str = "NEW",
) -> None:
    """Send activation email when SendGrid and configurators resolve."""
    try:
        if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
            return

        # Extract activation URL from recipient info
        activation_url = None
        tokens = getattr(recipient_info, "tokens", None)
        if tokens:
            token = tokens[-1]
            activation_url = getattr(token, "activation_url", None)

        if not activation_url:
            return

        # Read actual token expiry and activation_token_id from the DB (persisted just before this call)
        token_expiry = "Never expires"
        activation_token_id = None
        try:
            from dbrx_api.workflow.db.repository_activation_token import ActivationTokenRepository

            pool = request.app.state.domain_db_pool.pool
            token_repo = ActivationTokenRepository(pool)
            db_tokens = await token_repo.list_by_recipient_name(recipient_name)
            if db_tokens:
                activation_token_id = db_tokens[0].get("activation_token_id")
                _db_expiry = db_tokens[0].get("token_expiry_in_databricks")
                if _db_expiry and (not isinstance(_db_expiry, datetime) or _db_expiry.year < 9999):
                    token_expiry = (
                        _db_expiry.strftime("%B %d, %Y at %H:%M UTC")
                        if isinstance(_db_expiry, datetime)
                        else str(_db_expiry)
                    )
        except Exception:
            pass

        # Resolve configurator emails from tenant/project
        from dbrx_api.workflow.email.d2o_notifier import notify_d2o_activation

        configurator_emails: list = []
        try:
            from dbrx_api.workflow.db.repository_tenant import TenantRepository

            pool = request.app.state.domain_db_pool.pool
            tenant_repo = TenantRepository(pool)
            # Try to get configurator_team from all tenants (best-effort)
            tenants = await tenant_repo.list_all()
            for t in tenants:
                import json as _j

                ct = t.get("configurator_team", "[]")
                if isinstance(ct, str):
                    ct = _j.loads(ct)
                if ct:
                    configurator_emails.extend(ct)
                    break  # Use first tenant's configurators
        except Exception:
            pass

        if not configurator_emails:
            return

        sg_key = getattr(request.app.state, "settings", None)
        sg_key = getattr(sg_key, "sendgrid_api_key", None) if sg_key else None

        await notify_d2o_activation(
            pool=request.app.state.domain_db_pool,
            recipient_name=recipient_name,
            activation_url=activation_url,
            token_expiry=token_expiry,
            event_type=event_type,
            requestor="api",
            configurator_emails=configurator_emails,
            activation_token_id=activation_token_id,
            sendgrid_api_key=sg_key,
        )
    except Exception as e:
        logger.debug(f"D2O activation email skipped for '{recipient_name}': {e}")


async def _sync_activation_token_expiry_extension_to_db(
    request: Request,
    recipient_info: RecipientInfo,
    recipient_name: str,
    expiration_time_in_days: int,
) -> None:
    """Best-effort DB update when token expiry is extended (no rotation)."""
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return
    try:
        from dbrx_api.workflow.db.repository_activation_token import RecipientActivationTokenRepository
        from dbrx_api.workflow.db.repository_recipient import RecipientRepository

        pool = request.app.state.domain_db_pool.pool
        token_repo = RecipientActivationTokenRepository(pool)
        recip_repo = RecipientRepository(pool)

        existing_tokens = await token_repo.list_by_recipient_name(recipient_name)

        # Resolve the Databricks expiry from the RecipientInfo response
        expiry_dt = datetime.now(timezone.utc) + timedelta(days=expiration_time_in_days)
        tokens = getattr(recipient_info, "tokens", None)
        if tokens:
            expiry_ms = getattr(tokens[-1], "expiration_time", None)
            if expiry_ms:
                expiry_dt = datetime.fromtimestamp(expiry_ms / 1000, tz=timezone.utc)

        if existing_tokens:
            current = existing_tokens[0]
            await token_repo.record_token(
                recipient_id=current["recipient_id"],
                recipient_name=recipient_name,
                activation_url=current.get("activation_url"),
                token_generated_at=current.get("token_generated_at"),
                token_expiry_in_days=expiration_time_in_days,
                token_expiry_in_databricks=expiry_dt,
                token_status=current.get("token_status", "ACTIVE"),
                databricks_token_id=current.get("databricks_token_id"),
                activated=current.get("activated", False),
                request_source="api",
                created_by="api",
                change_reason="Token expiry extended via API",
                activation_token_id=current.get("activation_token_id"),
            )
        else:
            from uuid import uuid4

            existing_recip = await recip_repo.list_by_recipient_name(recipient_name)
            recipient_id = existing_recip[0]["recipient_id"] if existing_recip else uuid4()
            await token_repo.record_token(
                recipient_id=recipient_id,
                recipient_name=recipient_name,
                token_expiry_in_days=expiration_time_in_days,
                token_expiry_in_databricks=expiry_dt,
                token_status="ACTIVE",
                request_source="api",
                created_by="api",
                change_reason="Token expiry extended via API (first record)",
            )

        logger.info(
            "Synced activation token expiry extension to workflow DB",
            recipient_name=recipient_name,
            expiration_time_in_days=expiration_time_in_days,
        )
    except Exception as db_err:
        logger.warning(
            "Best-effort activation token expiry DB sync failed (Databricks op succeeded)",
            recipient_name=recipient_name,
            error=str(db_err),
        )


@ROUTER_RECIPIENT.get(
    "/recipients/{recipient_name}",
    summary="Get recipient by name",
    description="Returns Databricks RecipientInfo.",
    responses={
        status.HTTP_200_OK: {"description": "RecipientInfo"},
        status.HTTP_404_NOT_FOUND: {
            "description": "Unknown recipient",
            "content": {"application/json": {"example": {"detail": "Recipient not found: acme_client"}}},
        },
    },
)
async def get_recipients(
    request: Request,
    recipient_name: str,
    response: Response,
    workspace_url: str = Depends(get_workspace_url),
) -> RecipientInfo:
    """Return RecipientInfo from Databricks."""
    logger.info(
        "Getting recipient by name",
        recipient_name=recipient_name,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )
    recipient = get_recipient_by_name(recipient_name, workspace_url)

    if recipient is None:
        logger.warning(
            "Recipient not found",
            recipient_name=recipient_name,
            http_status=404,
            http_method=request.method,
            url_path=str(request.url.path),
        )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Recipient not found: {recipient_name}",
        )

    if recipient:
        response.status_code = status.HTTP_200_OK

    logger.info(
        "Recipient retrieved successfully",
        recipient_name=recipient_name,
        auth_type=str(recipient.authentication_type),
        owner=recipient.owner,
    )
    return recipient


##########################


@ROUTER_RECIPIENT.get(
    "/recipients",
    summary="List recipients",
    description="prefix and page_size optional. Empty result returns 200 with detail (not 204).",
    responses={
        status.HTTP_200_OK: {
            "description": "GetRecipientsResponse or empty-detail JSON",
            "content": {
                "application/json": {
                    "examples": {
                        "with_rows": {
                            "summary": "Has recipients",
                            "value": {
                                "Message": "Fetched 1 recipients!",
                                "Recipient": [
                                    {
                                        "name": "acme_client",
                                        "authentication_type": "TOKEN",
                                        "owner": "service_principal_uuid",
                                    }
                                ],
                            },
                        },
                        "empty": {
                            "summary": "No match",
                            "value": {"detail": "No recipients found for search criteria."},
                        },
                    }
                }
            },
        }
    },
)
async def list_recipients_all(
    request: Request,
    response: Response,
    query_params: GetRecipientsQueryParams = Depends(),
    workspace_url: str = Depends(get_workspace_url),
):
    """Return Message and Recipient list, or detail when none."""
    logger.info(
        "Listing recipients",
        prefix=query_params.prefix,
        page_size=query_params.page_size,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    recipients = list_recipients(
        dltshr_workspace_url=workspace_url,
        prefix=query_params.prefix,
        max_results=query_params.page_size,
    )

    if len(recipients) == 0:
        logger.info("No recipients found", prefix=query_params.prefix)
        return JSONResponse(
            status_code=status.HTTP_200_OK, content={"detail": "No recipients found for search criteria."}
        )

    response.status_code = status.HTTP_200_OK
    message = f"Fetched {len(recipients)} recipients!"
    logger.info("Recipients retrieved successfully", count=len(recipients), prefix=query_params.prefix)
    return GetRecipientsResponse(Message=message, Recipient=recipients)


##########################


@ROUTER_RECIPIENT.delete(
    "/recipients/{recipient_name}",
    summary="Delete recipient",
    description="Databricks delete; soft-delete workflow rows and revoke D2O tokens when DB configured.",
    responses={
        status.HTTP_404_NOT_FOUND: {
            "description": "Recipient not found",
            "content": {"application/json": {"example": {"detail": "Recipient not found: acme_client"}}},
        },
        status.HTTP_200_OK: {
            "description": "Deleted",
            "content": {"application/json": {"example": {"message": "Deleted Recipient successfully!"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Not owner",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "Permission denied to delete recipient as user is not the owner: acme_client"
                    }
                }
            },
        },
    },
)
async def delete_recipient_by_name(
    request: Request,
    recipient_name: str,
    workspace_url: str = Depends(get_workspace_url),
):
    """Hard-delete in Databricks; workflow soft-delete and token REVOKED when pool exists."""
    logger.info(
        "Deleting recipient",
        recipient_name=recipient_name,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )
    recipient = get_recipient_by_name(recipient_name, workspace_url)
    if recipient:
        response = delete_recipient(recipient_name, workspace_url)
        if response == "User is not an owner of Recipient":
            logger.warning("Permission denied to delete recipient", recipient_name=recipient_name, error=response)
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Permission denied to delete recipient as user is not the owner: {recipient_name}",
            )
        # Update data model: soft-delete all recipient records with this name (SCD2 + audit trail)
        if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
            try:
                from dbrx_api.workflow.db.repository_activation_token import RecipientActivationTokenRepository
                from dbrx_api.workflow.db.repository_recipient import RecipientRepository

                pool = request.app.state.domain_db_pool.pool
                repo = RecipientRepository(pool)
                records = await repo.list_by_recipient_name(recipient_name)
                for rec in records:
                    await repo.soft_delete(
                        rec["recipient_id"],
                        deleted_by="api",
                        deletion_reason="Deleted via API (delete recipient by name)",
                        request_source="api",
                    )
                if records:
                    logger.info(
                        "Soft-deleted recipient records in data model",
                        recipient_name=recipient_name,
                        count=len(records),
                    )

                # Mark activation tokens as REVOKED for D2O recipients
                token_repo = RecipientActivationTokenRepository(pool)
                revoked_id = await token_repo.mark_revoked(
                    recipient_name,
                    created_by="api",
                    change_reason="Recipient deleted via API",
                )
                if revoked_id:
                    logger.info("Marked activation token as REVOKED", recipient_name=recipient_name)
            except Exception as db_err:
                logger.warning(
                    "Failed to soft-delete recipient in data model (Databricks delete succeeded)",
                    recipient_name=recipient_name,
                    error=str(db_err),
                )
        logger.info("Recipient deleted successfully", recipient_name=recipient_name, status_code=status.HTTP_200_OK)
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={"message": "Deleted Recipient successfully!"},
        )

    logger.warning(
        "Recipient not found for deletion",
        recipient_name=recipient_name,
        http_status=404,
        http_method=request.method,
        url_path=str(request.url.path),
    )
    raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=f"Recipient not found: {recipient_name}",
    )


##########################


@ROUTER_RECIPIENT.post(
    "/recipients/d2d/{recipient_name}",
    summary="Create D2D recipient",
    description="Query: recipient_identifier (global metastore id), description, optional sharing_code.",
    responses={
        status.HTTP_201_CREATED: {
            "description": "RecipientInfo",
            "content": {
                "application/json": {
                    "example": {
                        "name": "acme_client",
                        "authentication_type": "DATABRICKS",
                        "data_recipient_global_metastore_id": "azure:westus:uuid",
                    }
                }
            },
        },
        status.HTTP_409_CONFLICT: {
            "description": "Duplicate name or identifier",
            "content": {"application/json": {"example": {"detail": "Recipient already exists: acme_client"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Invalid identifier",
            "content": {"application/json": {"example": {"detail": "Invalid recipient_identifier: ..."}}},
        },
    },
)
async def create_recipient_databricks_to_databricks(
    request: Request,
    response: Response,
    recipient_name: str,
    recipient_identifier: str,
    description: str,
    sharing_code: Optional[str] = None,
    workspace_url: str = Depends(get_workspace_url),
) -> RecipientInfo:
    """DATABRICKS auth; logs workflow row when pool configured."""
    logger.info(
        "Creating D2D recipient",
        recipient_name=recipient_name,
        recipient_identifier=recipient_identifier,
        description=description,
        sharing_code=sharing_code,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )
    recipient = get_recipient_by_name(recipient_name, workspace_url)

    if recipient:
        logger.warning("Recipient already exists", recipient_name=recipient_name)
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Recipient already exists: {recipient_name}",
        )

    recipient = create_recipient_for_d2d(
        recipient_name=recipient_name,
        recipient_identifier=recipient_identifier,
        description=description,
        sharing_code=sharing_code,
        dltshr_workspace_url=workspace_url,
    )

    if isinstance(recipient, str) and recipient.startswith("Invalid recipient_identifier"):
        logger.error("Invalid recipient identifier", recipient_name=recipient_name, error=recipient)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=recipient,
        )

    if isinstance(recipient, str) and "already exists with same sharing identifier" in recipient:
        logger.warning("Recipient with same identifier already exists", recipient_name=recipient_name, error=recipient)
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=recipient,
        )

    if recipient:
        response.status_code = status.HTTP_201_CREATED
        logger.info("D2D recipient created successfully", recipient_name=recipient_name, owner=recipient.owner)
        if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
            try:
                from dbrx_api.workflow.db.repository_recipient import RecipientRepository

                repo = RecipientRepository(request.app.state.domain_db_pool.pool)
                databricks_id = getattr(recipient, "id", recipient_name) or recipient_name
                _contact = await _resolve_contact_email_from_workspace(request, workspace_url)
                await repo.create_or_upsert_from_api(
                    recipient_name=recipient_name,
                    databricks_recipient_id=str(databricks_id),
                    recipient_type="D2D",
                    recipient_contact_email=_contact,
                    recipient_databricks_org=recipient_identifier,
                    ip_access_list=None,
                    description=description,
                    created_by="api",
                )
                logger.info("Logged D2D recipient to workflow DB", recipient_name=recipient_name)
            except Exception as db_err:
                logger.warning(
                    "Failed to log recipient to workflow DB (Databricks create succeeded)",
                    recipient_name=recipient_name,
                    error=str(db_err),
                )
    return recipient


##########################


@ROUTER_RECIPIENT.post(
    "/recipients/d2o/{recipient_name}",
    summary="Create D2O recipient",
    description="TOKEN auth; optional ip_access_list (comma-separated). Activates token sync and optional email.",
    responses={
        status.HTTP_201_CREATED: {
            "description": "RecipientInfo",
            "content": {
                "application/json": {
                    "example": {
                        "name": "external_client",
                        "authentication_type": "TOKEN",
                        "tokens": [],
                    }
                }
            },
        },
        status.HTTP_409_CONFLICT: {
            "description": "Name taken",
            "content": {"application/json": {"example": {"detail": "Recipient already exists: external_client"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Invalid IPs",
            "content": {
                "application/json": {"example": {"detail": "Invalid IP addresses or CIDR blocks: bad-ip"}},
            },
        },
    },
)
async def create_recipient_databricks_to_opensharing(
    request: Request,
    response: Response,
    recipient_name: str,
    description: str,
    ip_access_list: Optional[str] = Query(
        default=None,
        description="Comma-delimited list of IP addresses or CIDR blocks (e.g., '192.168.1.1,10.0.0.0/24')",
    ),
    workspace_url: str = Depends(get_workspace_url),
) -> RecipientInfo:
    """TOKEN (open) recipient; persists activation token and may email configurators."""
    # Parse comma-delimited IP access list
    parsed_ip_list = None
    if ip_access_list:
        parsed_ip_list = [ip.strip() for ip in ip_access_list.split(",") if ip.strip()]

    logger.info(
        "Creating D2O recipient",
        recipient_name=recipient_name,
        description=description,
        ip_access_list=parsed_ip_list,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )
    recipient = get_recipient_by_name(recipient_name, workspace_url)

    if recipient:
        logger.warning("Recipient already exists", recipient_name=recipient_name)
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Recipient already exists: {recipient_name}",
        )

    # Validate IP access list if provided
    if parsed_ip_list and len(parsed_ip_list) > 0:
        invalid_ips = []
        for ip_str in parsed_ip_list:
            try:
                # Try parsing as network (supports both single IPs and CIDR)
                ipaddress.ip_network(ip_str.strip(), strict=False)
            except ValueError:
                invalid_ips.append(ip_str)

        if invalid_ips:
            logger.warning("Invalid IP addresses provided", recipient_name=recipient_name, invalid_ips=invalid_ips)
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=(f"Invalid IP addresses or CIDR blocks: " f"{', '.join(invalid_ips)}"),
            )

    recipient = create_recipient_for_d2o(
        recipient_name=recipient_name,
        description=description,
        ip_access_list=parsed_ip_list,
        dltshr_workspace_url=workspace_url,
    )

    if recipient:
        response.status_code = status.HTTP_201_CREATED
        logger.info("D2O recipient created successfully", recipient_name=recipient_name, owner=recipient.owner)

        _never_expires = datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone.utc)
        _initial_token_expires_on = _never_expires
        _tokens = getattr(recipient, "tokens", None)
        if _tokens:
            _exp_ms = getattr(_tokens[-1], "expiration_time", None)
            if _exp_ms:
                _initial_token_expires_on = datetime.fromtimestamp(_exp_ms / 1000, tz=timezone.utc)

        if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
            try:
                from dbrx_api.workflow.db.repository_recipient import RecipientRepository

                repo = RecipientRepository(request.app.state.domain_db_pool.pool)
                databricks_id = getattr(recipient, "id", recipient_name) or recipient_name
                _contact = await _resolve_contact_email_from_workspace(request, workspace_url)
                await repo.create_or_upsert_from_api(
                    recipient_name=recipient_name,
                    databricks_recipient_id=str(databricks_id),
                    recipient_type="D2O",
                    recipient_contact_email=_contact,
                    recipient_databricks_org=None,
                    ip_access_list=parsed_ip_list,
                    description=description,
                    created_by="api",
                    token_expires_on=_initial_token_expires_on,
                )
                logger.info("Logged D2O recipient to workflow DB", recipient_name=recipient_name)
            except Exception as db_err:
                logger.warning(
                    "Failed to log recipient to workflow DB (Databricks create succeeded)",
                    recipient_name=recipient_name,
                    error=str(db_err),
                )
        await _sync_activation_token_to_db(
            request, recipient, recipient_name, change_reason="Token generated on D2O recipient creation"
        )
        # Send D2O activation URL email to configurators
        await _send_d2o_activation_email(request, recipient, recipient_name, "NEW")
    return recipient


##########################


@ROUTER_RECIPIENT.put(
    "/recipients/{recipient_name}/tokens/rotate",
    summary="Rotate D2O activation token",
    description="Query expire_in_seconds (>=0) for old token lifetime. X-DB-Sync-Status if recipient sync fails.",
    responses={
        status.HTTP_200_OK: {"description": "RecipientInfo with new token"},
        status.HTTP_404_NOT_FOUND: {
            "description": "Recipient not found",
            "content": {"application/json": {"example": {"detail": "Recipient not found: acme_client"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Validation or Databricks error",
            "content": {
                "application/json": {"example": {"detail": "expire_in_seconds must be a non-negative integer"}},
            },
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Not allowed",
            "content": {"application/json": {"example": {"detail": "Permission denied"}}},
        },
    },
)
async def rotate_recipient_tokens(
    request: Request,
    response: Response,
    recipient_name: str,
    expire_in_seconds: int = 0,
    workspace_url: str = Depends(get_workspace_url),
) -> RecipientInfo:
    """D2O only; syncs DB and activation token rows; may email ROTATED."""
    logger.info(
        "Rotating recipient token",
        recipient_name=recipient_name,
        expire_in_seconds=expire_in_seconds,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )
    if expire_in_seconds < 0:
        logger.warning(
            "Invalid expire_in_seconds value", recipient_name=recipient_name, expire_in_seconds=expire_in_seconds
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="expire_in_seconds must be a non-negative integer",
        )

    recipient = get_recipient_by_name(recipient_name, workspace_url)

    if not recipient:
        logger.warning(
            "Recipient not found for token rotation",
            recipient_name=recipient_name,
            http_status=404,
            http_method=request.method,
            url_path=str(request.url.path),
        )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Recipient not found: {recipient_name}",
        )

    recipient = rotate_recipient_token(
        recipient_name=recipient_name,
        expire_in_seconds=expire_in_seconds,
        dltshr_workspace_url=workspace_url,
    )

    if isinstance(recipient, str) and "Cannot extend the token expiration time" in recipient:
        logger.error("Cannot extend token expiration time", recipient_name=recipient_name, error=recipient)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=recipient,
        )
    elif isinstance(recipient, str) and "Recipient already has maximum number of active tokens" in recipient:
        logger.warning("Recipient has maximum active tokens", recipient_name=recipient_name, error=recipient)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=recipient,
        )
    elif isinstance(recipient, str) and "Permission denied" in recipient:
        logger.warning("Permission denied to rotate token", recipient_name=recipient_name, error=recipient)
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=recipient,
        )
    elif isinstance(recipient, str) and "non-TOKEN type recipient" in recipient:
        logger.warning("Cannot rotate token for non-TOKEN recipient", recipient_name=recipient_name, error=recipient)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=recipient,
        )
    else:
        response.status_code = status.HTTP_200_OK
        logger.info("Recipient token rotated successfully", recipient_name=recipient_name)

        # rotate_token's new token always starts with no expiry (never expires).
        # The old token's lifetime is controlled by expire_in_seconds.
        _new_token_expires_on = datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone.utc)

        sync_result = await _sync_recipient_to_db(
            request,
            recipient_name,
            workspace_url,
            token_rotation_enabled=True,
            token_expires_on=_new_token_expires_on,
        )
        if not sync_result.get("synced"):
            response.headers["X-DB-Sync-Status"] = "failed"
        await _sync_activation_token_to_db(
            request,
            recipient,
            recipient_name,
            change_reason="Token rotated via API",
            is_rotation=True,
            old_token_expire_in_seconds=expire_in_seconds,
        )
        # Send D2O activation URL email to configurators
        await _send_d2o_activation_email(request, recipient, recipient_name, "ROTATED")
        return recipient


##########################


@ROUTER_RECIPIENT.put(
    "/recipients/{recipient_name}/ipaddress/add",
    summary="Add IPs to D2O allow list",
    description="Comma-separated CIDR or IPs in query ip_access_list. D2D recipients rejected.",
    responses={
        status.HTTP_200_OK: {"description": "Updated RecipientInfo"},
        status.HTTP_404_NOT_FOUND: {
            "description": "Recipient not found",
            "content": {"application/json": {"example": {"detail": "Recipient not found: acme_client"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Empty list, invalid IP, or D2D recipient",
            "content": {"application/json": {"example": {"detail": "IP access list cannot be empty"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied",
            "content": {"application/json": {"example": {"detail": "Permission denied"}}},
        },
    },
)
async def add_client_ip_to_databricks_opensharing(
    request: Request,
    response: Response,
    recipient_name: str,
    ip_access_list: str = Query(
        ...,
        description="Comma-delimited list of IP addresses or CIDR blocks to add (e.g., '192.168.1.1,10.0.0.0/24')",
    ),
    workspace_url: str = Depends(get_workspace_url),
):
    """Merge IPs into TOKEN recipient allow list; sync workflow DB."""
    # Parse comma-delimited IP access list
    parsed_ip_list = [ip.strip() for ip in ip_access_list.split(",") if ip.strip()]

    logger.info(
        "Adding IP addresses to recipient",
        recipient_name=recipient_name,
        ip_access_list=parsed_ip_list,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    recipient = get_recipient_by_name(recipient_name, workspace_url)

    if not recipient:
        logger.warning(
            "Recipient not found for IP addition",
            recipient_name=recipient_name,
            http_status=404,
            http_method=request.method,
            url_path=str(request.url.path),
        )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Recipient not found: {recipient_name}",
        )

    if recipient.authentication_type == AuthenticationType.DATABRICKS:
        logger.warning(
            "Cannot add IPs to D2D recipient",
            recipient_name=recipient_name,
            auth_type=str(recipient.authentication_type),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Cannot add IP addresses for DATABRICKS to DATABRICKS type recipient. IP access lists only work with TOKEN authentication.",
        )

    if not parsed_ip_list or len(parsed_ip_list) == 0:
        logger.warning("Empty IP access list provided", recipient_name=recipient_name)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="IP access list cannot be empty",
        )

    # Validate each IP address or CIDR block
    invalid_ips = []
    for ip_str in parsed_ip_list:
        try:
            # Try parsing as network (supports both single IPs and CIDR)
            ipaddress.ip_network(ip_str.strip(), strict=False)
        except ValueError:
            invalid_ips.append(ip_str)

    if invalid_ips:
        logger.warning(
            "Invalid IP addresses provided for addition", recipient_name=recipient_name, invalid_ips=invalid_ips
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(f"Invalid IP addresses or CIDR blocks: " f"{', '.join(invalid_ips)}"),
        )

    recipient = add_recipient_ip(recipient_name, parsed_ip_list, workspace_url)

    if isinstance(recipient, str) and "Permission denied" in recipient:
        logger.warning("Permission denied to add IPs", recipient_name=recipient_name, error=recipient)
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=recipient,
        )
    else:
        response.status_code = status.HTTP_200_OK
        logger.info("IP addresses added successfully to recipient", recipient_name=recipient_name)
        sync_result = await _sync_recipient_to_db(request, recipient_name, workspace_url)
        if not sync_result.get("synced"):
            response.headers["X-DB-Sync-Status"] = "failed"
    return recipient


@ROUTER_RECIPIENT.put(
    "/recipients/{recipient_name}/ipaddress/revoke",
    summary="Remove IPs from D2O allow list",
    description="IPs must exist on recipient or 404. D2D rejected.",
    responses={
        status.HTTP_200_OK: {"description": "Updated RecipientInfo"},
        status.HTTP_404_NOT_FOUND: {
            "description": "Recipient missing or IP not on list",
            "content": {"application/json": {"example": {"detail": "Recipient not found: acme_client"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Empty list, bad IP, or D2D",
            "content": {"application/json": {"example": {"detail": "IP access list cannot be empty"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied",
            "content": {"application/json": {"example": {"detail": "Permission denied"}}},
        },
    },
)
async def revoke_client_ip_from_databricks_opensharing(
    request: Request,
    response: Response,
    recipient_name: str,
    ip_access_list: str = Query(
        ...,
        description="Comma-delimited list of IP addresses or CIDR blocks to revoke (e.g., '192.168.1.1,10.0.0.0/24')",
    ),
    workspace_url: str = Depends(get_workspace_url),
) -> RecipientInfo:
    """Remove IPs from TOKEN allow list; sync workflow DB."""
    # Parse comma-delimited IP access list
    parsed_ip_list = [ip.strip() for ip in ip_access_list.split(",") if ip.strip()]

    logger.info(
        "Revoking IP addresses from recipient",
        recipient_name=recipient_name,
        ip_access_list=parsed_ip_list,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    recipient = get_recipient_by_name(recipient_name, workspace_url)

    if not recipient:
        logger.warning(
            "Recipient not found for IP revocation",
            recipient_name=recipient_name,
            http_status=404,
            http_method=request.method,
            url_path=str(request.url.path),
        )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Recipient not found: {recipient_name}",
        )

    if recipient.authentication_type == AuthenticationType.DATABRICKS:
        logger.warning(
            "Cannot revoke IPs from D2D recipient",
            recipient_name=recipient_name,
            auth_type=str(recipient.authentication_type),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Cannot revoke IP addresses for DATABRICKS to DATABRICKS type recipient. IP access lists only work with TOKEN authentication.",
        )

    if not parsed_ip_list or len(parsed_ip_list) == 0:
        logger.warning("Empty IP access list provided for revocation", recipient_name=recipient_name)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="IP access list cannot be empty",
        )

    # Validate each IP address or CIDR block
    invalid_ips = []
    for ip_str in parsed_ip_list:
        try:
            # Try parsing as network (supports both single IPs and CIDR)
            ipaddress.ip_network(ip_str.strip(), strict=False)
        except ValueError:
            invalid_ips.append(ip_str)

    if invalid_ips:
        logger.warning(
            "Invalid IP addresses provided for revocation", recipient_name=recipient_name, invalid_ips=invalid_ips
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(f"Invalid IP addresses or CIDR blocks: " f"{', '.join(invalid_ips)}"),
        )

    # Check which IPs are not present in the recipient's current IP list
    current_ips = []
    if recipient.ip_access_list and recipient.ip_access_list.allowed_ip_addresses:
        current_ips = recipient.ip_access_list.allowed_ip_addresses

    ips_not_present = [ip for ip in parsed_ip_list if ip.strip() not in current_ips]

    if ips_not_present:
        logger.warning(
            "IPs not present in recipient's access list",
            recipient_name=recipient_name,
            ips_not_present=ips_not_present,
        )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=(
                f"The following IP addresses are not present in the recipient's "
                f"IP access list and cannot be revoked: {', '.join(ips_not_present)}"
            ),
        )

    recipient = revoke_recipient_ip(recipient_name, parsed_ip_list, workspace_url)

    if isinstance(recipient, str) and "Permission denied" in recipient:
        logger.warning("Permission denied to revoke IPs", recipient_name=recipient_name, error=recipient)
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=recipient,
        )
    else:
        response.status_code = status.HTTP_200_OK
        logger.info("IP addresses revoked successfully from recipient", recipient_name=recipient_name)
        sync_result = await _sync_recipient_to_db(request, recipient_name, workspace_url)
        if not sync_result.get("synced"):
            response.headers["X-DB-Sync-Status"] = "failed"
    return recipient


@ROUTER_RECIPIENT.put(
    "/recipients/{recipient_name}/description/update",
    summary="Update recipient comment",
    description="Query parameter description must contain non-whitespace text.",
    responses={
        status.HTTP_200_OK: {"description": "RecipientInfo"},
        status.HTTP_404_NOT_FOUND: {
            "description": "Recipient not found",
            "content": {"application/json": {"example": {"detail": "Recipient not found: acme_client"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Empty description",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "Description cannot be empty or contain only spaces, quotes, or a combination thereof"
                    },
                }
            },
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Not owner",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "Permission denied to update description of recipient: acme_client as user is not the owner"
                    }
                }
            },
        },
    },
)
async def update_recipients_description(
    request: Request,
    recipient_name: str,
    description: str,
    response: Response,
    workspace_url: str = Depends(get_workspace_url),
) -> RecipientInfo:
    """Set recipient comment and optionally sync workflow DB."""
    logger.info(
        "Updating recipient description",
        recipient_name=recipient_name,
        description=description,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Remove all quotes and spaces to check if description contains actual content
    cleaned_description = description.strip().replace('"', "").replace("'", "").replace(" ", "")

    if not description or not cleaned_description:
        logger.warning("Empty or invalid description provided", recipient_name=recipient_name)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Description cannot be empty or contain only spaces, quotes, or a combination thereof",
        )

    recipient = get_recipient_by_name(recipient_name, workspace_url)

    if not recipient:
        logger.warning(
            "Recipient not found for description update",
            recipient_name=recipient_name,
            http_status=404,
            http_method=request.method,
            url_path=str(request.url.path),
        )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Recipient not found: {recipient_name}",
        )

    recipient = update_recipient_description(
        recipient_name=recipient_name,
        description=description,
        dltshr_workspace_url=workspace_url,
    )

    if isinstance(recipient, str) and ("Permission denied" in recipient or "not an owner" in recipient):
        logger.warning("Permission denied to update description", recipient_name=recipient_name, error=recipient)
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=(
                f"Permission denied to update description of recipient: " f"{recipient_name} as user is not the owner"
            ),
        )
    else:
        response.status_code = status.HTTP_200_OK
        logger.info("Recipient description updated successfully", recipient_name=recipient_name)
        sync_result = await _sync_recipient_to_db(request, recipient_name, workspace_url)
        if not sync_result.get("synced"):
            response.headers["X-DB-Sync-Status"] = "failed"
        return recipient


@ROUTER_RECIPIENT.put(
    "/recipients/{recipient_name}/expiration_time/update",
    summary="Extend D2O token expiry",
    description="Query expiration_time_in_days (positive). D2D rejected. May email EXTENDED; X-DB-Sync-Status if sync fails.",
    responses={
        status.HTTP_200_OK: {"description": "RecipientInfo"},
        status.HTTP_404_NOT_FOUND: {
            "description": "Recipient not found",
            "content": {"application/json": {"example": {"detail": "Recipient not found: acme_client"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "D2D or invalid days",
            "content": {
                "application/json": {
                    "examples": {
                        "d2d": {
                            "summary": "D2D recipient",
                            "value": {
                                "detail": (
                                    "Cannot update expiration time for DATABRICKS to DATABRICKS type recipient. "
                                    "Expiration time only works with TOKEN authentication."
                                ),
                            },
                        },
                        "invalid_days": {
                            "summary": "Non-positive days",
                            "value": {"detail": "Expiration time in days cannot be negative or empty"},
                        },
                    }
                }
            },
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Not owner",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "Permission denied to update expiration time of recipient: acme_client as user is not the owner"
                    }
                }
            },
        },
    },
)
async def update_recipients_expiration_time(
    request: Request,
    recipient_name: str,
    expiration_time_in_days: int,
    response: Response,
    workspace_url: str = Depends(get_workspace_url),
) -> RecipientInfo:
    """TOKEN only; extends activation expiry and syncs DB."""
    logger.info(
        "Updating recipient expiration time",
        recipient_name=recipient_name,
        expiration_time_in_days=expiration_time_in_days,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    recipient = get_recipient_by_name(recipient_name, workspace_url)

    if not recipient:
        logger.warning(
            "Recipient not found for expiration time update",
            recipient_name=recipient_name,
            http_status=404,
            http_method=request.method,
            url_path=str(request.url.path),
        )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Recipient not found: {recipient_name}",
        )

    elif recipient.authentication_type == AuthenticationType.DATABRICKS:
        logger.warning(
            "Cannot update expiration time for D2D recipient",
            recipient_name=recipient_name,
            auth_type=str(recipient.authentication_type),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Cannot update expiration time for DATABRICKS to DATABRICKS type recipient. Expiration time only works with TOKEN authentication.",
        )
    elif expiration_time_in_days <= 0 or expiration_time_in_days is None:
        logger.warning(
            "Invalid expiration time provided",
            recipient_name=recipient_name,
            expiration_time_in_days=expiration_time_in_days,
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Expiration time in days cannot be negative or empty",
        )
    else:
        recipient = update_recipient_expiration_time(
            recipient_name=recipient_name,
            expiration_time=expiration_time_in_days,
            dltshr_workspace_url=workspace_url,
        )

        if isinstance(recipient, str) and ("Permission denied" in recipient or "not an owner" in recipient):
            logger.warning(
                "Permission denied to update expiration time", recipient_name=recipient_name, error=recipient
            )
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=(
                    f"Permission denied to update expiration time of recipient: "
                    f"{recipient_name} as user is not the owner"
                ),
            )
        else:
            response.status_code = status.HTTP_200_OK
            logger.info(
                "Recipient expiration time updated successfully",
                recipient_name=recipient_name,
                expiration_time_in_days=expiration_time_in_days,
            )

            _new_token_expires_on = datetime.now(timezone.utc) + timedelta(days=expiration_time_in_days)
            _tokens = getattr(recipient, "tokens", None)
            if _tokens:
                _exp_ms = getattr(_tokens[-1], "expiration_time", None)
                if _exp_ms:
                    _new_token_expires_on = datetime.fromtimestamp(_exp_ms / 1000, tz=timezone.utc)

            sync_result = await _sync_recipient_to_db(
                request,
                recipient_name,
                workspace_url,
                token_expiry_days=expiration_time_in_days,
                token_expires_on=_new_token_expires_on,
            )
            if not sync_result.get("synced"):
                response.headers["X-DB-Sync-Status"] = "failed"
            await _sync_activation_token_expiry_extension_to_db(
                request, recipient, recipient_name, expiration_time_in_days
            )
            # Send D2O activation URL email to configurators
            await _send_d2o_activation_email(request, recipient, recipient_name, "EXTENDED")
        return recipient
