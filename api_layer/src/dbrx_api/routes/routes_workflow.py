"""Share pack and tenant onboarding workflow endpoints (queue-backed)."""

from uuid import UUID
from uuid import uuid4

from dbrx_api.dependencies import get_settings
from dbrx_api.monitoring.structured_log import get_module_logger
from dbrx_api.schemas.schemas_workflow import EmailDiagnosticsResponse
from dbrx_api.schemas.schemas_workflow import EmailTestRequest
from dbrx_api.schemas.schemas_workflow import EmailTestResponse
from dbrx_api.schemas.schemas_workflow import SharePackStatusResponse
from dbrx_api.schemas.schemas_workflow import SharePackUploadResponse
from dbrx_api.schemas.schemas_workflow import WorkflowHealthResponse
from dbrx_api.settings import Settings
from fastapi import APIRouter
from fastapi import Depends
from fastapi import File
from fastapi import HTTPException
from fastapi import Request
from fastapi import UploadFile
from fastapi import status
from fastapi.responses import JSONResponse
from pydantic import ValidationError

logger = get_module_logger(__name__)

ROUTER_WORKFLOW = APIRouter(tags=["Workflow"], prefix="/workflow")


def _sharepack_upload_error_detail(exc: BaseException) -> str:
    """Build a specific 400 message for share pack parse/validation failures.

    Avoids labelling internal bugs (e.g. ``NameError``) as generic "invalid file format".
    """
    name = type(exc).__name__
    msg = str(exc)
    if isinstance(exc, ValidationError):
        return f"Share pack schema validation failed ({name}): {msg}"
    try:
        import yaml

        if isinstance(exc, yaml.YAMLError):
            return f"Invalid YAML syntax ({name}): {msg}"
    except ImportError:
        pass
    if isinstance(exc, ValueError):
        return f"Invalid share pack content ({name}): {msg}"
    return f"Share pack processing failed ({name}): {msg}"


def _tenant_yaml_error_detail(exc: BaseException) -> str:
    """Build a 400 message for tenant onboarding YAML load failures."""
    return f"Invalid tenant YAML ({type(exc).__name__}): {exc}"


@ROUTER_WORKFLOW.post(
    "/sharepack/upload_and_validate",
    response_model=SharePackUploadResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Upload and queue share pack",
    responses={
        status.HTTP_202_ACCEPTED: {
            "description": "Validated and queued",
            "content": {
                "application/json": {
                    "example": {
                        "Message": "Share pack uploaded successfully and queued for provisioning",
                        "SharePackId": "550e8400-e29b-41d4-a716-446655440000",
                        "SharePackName": "SharePack_requestor_acme_default",
                        "Status": "IN_PROGRESS",
                        "ValidationErrors": [],
                        "ValidationWarnings": [],
                    }
                }
            },
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Parse error, wrong endpoint, or tenant/workspace validation failed",
            "content": {
                "application/json": {
                    "examples": {
                        "tenant_file_here": {
                            "summary": "Tenant YAML on share pack path",
                            "value": {
                                "detail": (
                                    "This file is a tenant onboarding YAML (contains 'tenant' key). "
                                    "Please upload it via the Tenant Onboarding API: POST /api/workflow/tenant/upload"
                                )
                            },
                        },
                        "parse": {
                            "summary": "Unreadable or invalid share pack",
                            "value": {
                                "detail": (
                                    "Invalid share pack content (ValueError): <reason> — or "
                                    "Share pack schema validation failed (ValidationError): … — or "
                                    "Share pack processing failed (NameError): …"
                                )
                            },
                        },
                        "workspace_required": {
                            "value": {"detail": "metadata.workspace_url is required in the share pack YAML."},
                        },
                        "tenant_unknown": {
                            "value": {
                                "detail": (
                                    "Tenant 'acme' not found. Please onboard the tenant first by uploading a tenant "
                                    "onboarding YAML via the same upload endpoint."
                                )
                            },
                        },
                        "workspace_mismatch": {
                            "value": {
                                "detail": (
                                    "Workspace URL mismatch for tenant 'acme' in region 'AM'. You provided: "
                                    "https://wrong — but the whitelisted workspace URL for this tenant is: "
                                    "https://adb-xxx.azuredatabricks.net. Please use the whitelisted workspace URL "
                                    "registered during tenant onboarding. If the workspace URL has changed, update "
                                    "the tenant onboarding YAML first."
                                )
                            },
                        },
                        "schema_jobs": {
                            "value": {"detail": "Schema expansion validation failed: <reason>"},
                        },
                    }
                }
            },
        },
    },
)
async def upload_and_validate_sharepack(
    request: Request,
    file: UploadFile = File(..., description="YAML or Excel share pack configuration file"),
    settings: Settings = Depends(get_settings),
):
    """Upload, validate, and enqueue a share pack for asynchronous provisioning.

    Accepts a YAML or Excel share pack configuration file and performs the following
    steps synchronously before returning a 202 Accepted response:

    1. **Tenant YAML guard** -- If the uploaded YAML contains a top-level ``tenant``
       key it is rejected with 400; the caller should use
       ``POST /api/workflow/tenant/upload`` instead.
    2. **Parsing** -- The file is parsed via ``parser_factory.parse_sharepack_file``.
       Excel (``.xlsx``) and YAML (``.yaml``/``.yml``) formats are supported.
    3. **Workspace URL validation** -- ``metadata.workspace_url`` from the YAML is
       compared against the whitelisted URL registered for the tenant's region during
       tenant onboarding.  A mismatch returns 400 with guidance.
    4. **Strategy detection** -- For NEW and UPDATE strategies, the system auto-detects
       whether the declared strategy matches existing Databricks resources and may
       auto-correct it (e.g. NEW -> UPDATE if resources already exist).  DELETE
       bypasses detection.
    5. **Schema-level job expansion** -- 2-tier ``source_asset`` entries in job configs
       are expanded to concrete objects for naming-collision and cross-mechanism overlap
       checks.  Expansion failures that are fatal return 400; transient SDK failures
       produce warnings and defer expansion to provisioning time.
    6. **DB persistence** -- A ``deltashare.share_packs`` row is created (or an
       existing row with the same stable name is versioned).  Optional fields
       (``configurator``, ``approver``, ``executive_team``, ``contact_email``,
       ``client``, ``description``) are auto-populated from the tenant/project DB
       when not supplied in the YAML.  A ``deltashare.requests`` record is also
       created for approval tracking.
    7. **Queue enqueue** -- The share pack ID is sent to the Azure Storage Queue for
       background provisioning by the queue consumer.

    Parameters
    ----------
    request : Request
        FastAPI request; ``app.state.domain_db_pool`` and ``app.state.queue_client``
        must be initialized (workflow feature flag enabled).
    file : UploadFile
        YAML (``.yaml``/``.yml``) or Excel (``.xlsx``) share pack configuration file.
    settings : Settings
        Injected application settings (unused directly but required by dependency chain).

    Request body
    ------------
    ``multipart/form-data`` with a single ``file`` field.

    **Example success response (202 Accepted):**

    .. code-block:: json

        {
            "Message": "Share pack uploaded successfully and queued for provisioning",
            "SharePackId": "550e8400-e29b-41d4-a716-446655440000",
            "SharePackName": "SharePack_jdoe_acme_default",
            "Status": "IN_PROGRESS",
            "ValidationErrors": [],
            "ValidationWarnings": []
        }

    **Example success response with strategy auto-correction (202 Accepted):**

    .. code-block:: json

        {
            "Message": "Share pack uploaded and queued. Strategy auto-corrected from NEW to UPDATE based on existing resources.",
            "SharePackId": "550e8400-e29b-41d4-a716-446655440000",
            "SharePackName": "SharePack_jdoe_acme_default",
            "Status": "IN_PROGRESS",
            "ValidationErrors": [],
            "ValidationWarnings": [
                "Recipient 'acme_d2d' already exists in Databricks. Strategy changed to UPDATE."
            ]
        }

    **Example validation error -- tenant not onboarded (400):**

    .. code-block:: json

        {
            "detail": "Tenant 'acme' not found. Please onboard the tenant first by uploading a tenant onboarding YAML via the same upload endpoint."
        }

    **Example validation error -- workspace URL mismatch (400):**

    .. code-block:: json

        {
            "detail": "Workspace URL mismatch for tenant 'acme' in region 'AM'. You provided: https://adb-wrong.azuredatabricks.net -- but the whitelisted workspace URL for this tenant is: https://adb-123456.azuredatabricks.net. Please use the whitelisted workspace URL registered during tenant onboarding. If the workspace URL has changed, update the tenant onboarding YAML first."
        }

    **Example validation error -- tenant YAML on wrong endpoint (400):**

    .. code-block:: json

        {
            "detail": "This file is a tenant onboarding YAML (contains 'tenant' key). Please upload it via the Tenant Onboarding API: POST /api/workflow/tenant/upload"
        }

    **Example validation error -- schema expansion failure (400):**

    .. code-block:: json

        {
            "detail": "Schema expansion validation failed: Job 'orders_sync' source_asset 'catalog.sales' contains objects that collide with pipeline targets in the same share"
        }

    Side effects
    ------------
    - Creates or updates a row in ``deltashare.share_packs``.
    - Creates a row in ``deltashare.requests`` for approval tracking.
    - Auto-creates the project under the tenant if it does not exist.
    - Enqueues a message on the provisioning queue for async processing.
    """
    logger.info(f"Received share pack upload: {file.filename}")

    # 1. Parse file
    from dbrx_api.workflow.parsers.parser_factory import parse_sharepack_file

    content = await file.read()

    # ── Block tenant onboarding YAML from being uploaded here ──────────────
    try:
        import yaml

        if file.filename and file.filename.lower().endswith((".yaml", ".yml")):
            _raw = yaml.safe_load(content)
            if isinstance(_raw, dict) and "tenant" in _raw:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=(
                        "This file is a tenant onboarding YAML (contains 'tenant' key). "
                        "Please upload it via the Tenant Onboarding API: "
                        "POST /api/workflow/tenant/upload"
                    ),
                )
    except HTTPException:
        raise
    except Exception:
        pass  # Not YAML or parse error — fall through to share pack parsing

    try:
        config = await parse_sharepack_file(content, file.filename)
        logger.debug(f"Parsed share pack: {len(config.recipient)} recipients, {len(config.share)} shares")
    except Exception as e:
        logger.warning("Share pack upload failed: {}: {}", type(e).__name__, e)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=_sharepack_upload_error_detail(e),
        ) from e

    # 2. Validate workspace_url from YAML against onboarded tenant
    #    The YAML workspace_url is the single source of truth — no header needed.
    requestor = config.metadata.requestor
    business_line = config.metadata.business_line.strip()
    project_name = (config.metadata.project_name or "default").strip() or "default"
    workspace_url = config.metadata.workspace_url.strip().rstrip("/")

    if not workspace_url:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="metadata.workspace_url is required in the share pack YAML.",
        )

    db_pool = request.app.state.domain_db_pool

    if hasattr(request.app.state, "domain_db_pool") and db_pool is not None:
        from dbrx_api.workflow.db.repository_tenant import TenantRegionRepository
        from dbrx_api.workflow.db.repository_tenant import TenantRepository

        tenant_repo = TenantRepository(db_pool.pool)
        tenant_region_repo = TenantRegionRepository(db_pool.pool)

        tenant = await tenant_repo.get_by_name(business_line)
        if not tenant:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=(
                    f"Tenant '{business_line}' not found. Please onboard the tenant first "
                    f"by uploading a tenant onboarding YAML via the same upload endpoint."
                ),
            )

        tenant_id = UUID(str(tenant["tenant_id"]))
        delta_share_region = config.metadata.delta_share_region.strip().upper()

        region_record = await tenant_region_repo.get_by_tenant_and_region(tenant_id, delta_share_region)
        if not region_record:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=(
                    f"No region '{delta_share_region}' registered for tenant '{business_line}'. "
                    f"Please update tenant onboarding YAML with this region and re-upload."
                ),
            )

        registered_url = region_record["workspace_url"].strip().rstrip("/")
        if registered_url != workspace_url:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=(
                    f"Workspace URL mismatch for tenant '{business_line}' in region '{delta_share_region}'. "
                    f"You provided: {workspace_url} — but the whitelisted workspace URL for this tenant "
                    f"is: {registered_url}. "
                    f"Please use the whitelisted workspace URL registered during tenant onboarding. "
                    f"If the workspace URL has changed, update the tenant onboarding YAML first."
                ),
            )

        logger.info(
            f"Workspace URL validated against tenant '{business_line}' region '{delta_share_region}': {workspace_url}"
        )

    # 3. Smart strategy detection (skip for DELETE; auto-detect for NEW/UPDATE)
    from dbrx_api.workflow.validators.strategy_detector import detect_optimal_strategy

    user_strategy = config.metadata.strategy
    detection_result = None
    validation_warnings = []

    logger.info(f"User specified strategy: {user_strategy}")

    if user_strategy == "DELETE":
        # DELETE uses name-only lists; no strategy auto-detection
        validation_warnings = []
    else:
        try:
            # Get token manager from app state (for auth)
            token_manager = getattr(request.app.state, "token_manager", None)

            # Detect optimal strategy based on existing resources
            detection_result = await detect_optimal_strategy(
                workspace_url=workspace_url,
                config=config.dict(),
                user_strategy=user_strategy,
                token_manager=token_manager,
            )

            # Update strategy if auto-corrected
            if detection_result.strategy_changed:
                logger.warning(f"Strategy auto-corrected: {user_strategy} → {detection_result.final_strategy}")
                config.metadata.strategy = detection_result.final_strategy

            validation_warnings = detection_result.warnings

            # Log detection summary
            logger.info(f"Strategy detection: {detection_result.get_summary()}")

        except Exception as e:
            # If detection fails, use user's original strategy
            logger.error(f"Strategy detection failed: {e}", exc_info=True)
            validation_warnings = [f"Could not auto-detect strategy: {str(e)}. Using '{user_strategy}' as specified."]

    # 3b. Expand schema-level jobs at upload time (early validation)
    #     2-tier source_assets in job configs are expanded to concrete objects
    #     for naming collision checks and cross-mechanism overlap detection.
    if user_strategy != "DELETE" and config.share:
        has_schema_jobs = any(
            any(j.source_asset and len(j.source_asset.split(".")) == 2 and not j.reuse for j in share.jobs)
            for share in config.share
        )
        if has_schema_jobs:
            try:
                from dbrx_api.workflow.parsers.parser_factory import expand_schema_jobs_at_upload

                schema_expansion_warnings = await expand_schema_jobs_at_upload(config, workspace_url)
                if schema_expansion_warnings:
                    validation_warnings.extend(schema_expansion_warnings)
                    logger.info(f"Schema expansion warnings: {schema_expansion_warnings}")
            except ValueError as schema_err:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Schema expansion validation failed: {str(schema_err)}",
                )
            except Exception as schema_err:
                logger.warning(f"Schema expansion at upload skipped: {schema_err}")

    # 4. Store in database (with deduplication)
    from dbrx_api.workflow.db.repository_share_pack import SharePackRepository

    repo = SharePackRepository(db_pool.pool)

    # Create a stable share pack name for deduplication
    stable_name = f"SharePack_{requestor}_{business_line}_{project_name}".replace(" ", "_")

    # Check if share pack already exists
    existing_share_pack = await repo.get_by_name(stable_name)

    file_format = "yaml" if file.filename.endswith((".yaml", ".yml")) else "xlsx"

    if existing_share_pack:
        # Reuse existing share pack ID
        share_pack_id = existing_share_pack["share_pack_id"]
        share_pack_name = existing_share_pack["share_pack_name"]

        logger.info(f"Reusing existing share pack: {share_pack_id} ({share_pack_name})")
        logger.info("Updating share pack with new configuration...")

        # Update the existing share pack with new config
        # This creates a new version in the history while maintaining the same share_pack_id
        await repo.create_from_config(
            share_pack_id=share_pack_id,
            share_pack_name=share_pack_name,
            requested_by=config.metadata.requestor,
            strategy=config.metadata.strategy,
            config=config.dict(),  # Store updated config as JSONB
            file_format=file_format,
            original_filename=file.filename,
        )

        logger.info(f"Share pack updated: {share_pack_id}")
    else:
        # Create new share pack
        share_pack_id = uuid4()
        share_pack_name = stable_name

        logger.info(f"Creating new share pack: {share_pack_id} ({share_pack_name})")

        await repo.create_from_config(
            share_pack_id=share_pack_id,
            share_pack_name=share_pack_name,
            requested_by=config.metadata.requestor,
            strategy=config.metadata.strategy,
            config=config.dict(),  # Store as JSONB
            file_format=file_format,
            original_filename=file.filename,
        )

        logger.info(f"Share pack created: {share_pack_id}")

    # 4b. Resolve project from metadata and auto-populate optional fields
    if hasattr(request.app.state, "domain_db_pool") and db_pool is not None:
        from dbrx_api.workflow.db.repository_project import ProjectRepository

        project_repo = ProjectRepository(db_pool.pool)

        # Project auto-creation — auto-populate optional fields from tenant/project DB
        import json as _json

        description = getattr(config.metadata, "description", None) or ""
        client = getattr(config.metadata, "client", None)
        approver_str = getattr(config.metadata, "approver", None)
        configurator_str = getattr(config.metadata, "configurator", None)
        executive_team_str = getattr(config.metadata, "executive_team", None)
        contact_email = getattr(config.metadata, "contact_email", None)

        # Auto-populate from existing project if it exists
        existing_project = await project_repo.get_by_tenant_and_name(tenant_id, project_name)
        if existing_project:
            if not approver_str:
                _db_approver = existing_project.get("approver", "[]")
                if isinstance(_db_approver, str):
                    _db_approver = _json.loads(_db_approver)
                approver_str = ",".join(_db_approver) if _db_approver else None
            if not configurator_str:
                _db_config = existing_project.get("configurator", "[]")
                if isinstance(_db_config, str):
                    _db_config = _json.loads(_db_config)
                configurator_str = ",".join(_db_config) if _db_config else None
            if not client:
                client = existing_project.get("client")
            if not description:
                description = existing_project.get("description", "")

        # Auto-populate from tenant if still missing
        if not executive_team_str:
            _db_exec = tenant.get("executive_team", "[]")
            if isinstance(_db_exec, str):
                _db_exec = _json.loads(_db_exec)
            if _db_exec:
                config.metadata.executive_team = ",".join(_db_exec)
        if not contact_email:
            config.metadata.contact_email = requestor

        approver_list = [a.strip() for a in approver_str.split(",") if a.strip()] if approver_str else []
        configurator_list = [c.strip() for c in configurator_str.split(",") if c.strip()] if configurator_str else []

        project = await project_repo.get_or_create_by_tenant_and_name(
            tenant_id,
            project_name,
            created_by=requestor,
            approver=approver_list,
            configurator=configurator_list,
            description=description,
            client=client,
            requestor_email=requestor,
        )
        project_id = UUID(str(project["project_id"]))

        await repo.update_tenant_and_project(
            share_pack_id,
            tenant_id,
            project_id,
            updated_by=requestor,
        )
        logger.info(
            "Resolved tenant and project for share pack",
            share_pack_id=str(share_pack_id),
            tenant_id=str(tenant_id),
            project_id=str(project_id),
        )

        # 4c. Create request record for approval tracking
        try:
            from dbrx_api.workflow.db.repository_request import RequestRepository

            request_repo = RequestRepository(db_pool.pool)
            servicenow = getattr(config.metadata, "servicenow_ticket", "") or ""
            approver_status = getattr(config.metadata, "approver_status", "approved") or "approved"
            strategy = config.metadata.strategy

            await request_repo.create_request(
                request_id=uuid4(),
                project_id=project_id,
                share_pack_id=share_pack_id,
                requested_by=requestor,
                service_now_ticket=servicenow,
                approver_status=approver_status,
                request_type=strategy,
                request_description=description,
                created_by=requestor,
            )
            logger.info("Created request record for share pack", share_pack_id=str(share_pack_id))
        except Exception as req_err:
            logger.warning(f"Failed to create request record (upload proceeds): {req_err}")

    # 4. Enqueue for processing
    queue_client = request.app.state.queue_client
    await queue_client.enqueue_sharepack_async(str(share_pack_id), share_pack_name)

    logger.success(f"Share pack enqueued for provisioning: {share_pack_id}")

    # Build response message
    if detection_result and detection_result.strategy_changed:
        message = (
            f"Share pack uploaded and queued. "
            f"Strategy auto-corrected from {user_strategy} to {detection_result.final_strategy} "
            f"based on existing resources."
        )
    else:
        message = "Share pack uploaded successfully and queued for provisioning"

    return SharePackUploadResponse(
        Message=message,
        SharePackId=str(share_pack_id),
        SharePackName=share_pack_name,
        Status="IN_PROGRESS",
        ValidationErrors=[],
        ValidationWarnings=validation_warnings,
    )


@ROUTER_WORKFLOW.get(
    "/sharepack/{share_pack_id}",
    response_model=SharePackStatusResponse,
    summary="Get share pack status",
    responses={
        status.HTTP_200_OK: {
            "description": "Share pack found",
            "content": {
                "application/json": {
                    "example": {
                        "SharePackId": "550e8400-e29b-41d4-a716-446655440000",
                        "SharePackName": "SharePack_user_acme_proj",
                        "Status": "IN_PROGRESS",
                        "Strategy": "NEW",
                        "ProvisioningStatus": "",
                        "ErrorMessage": "",
                        "RequestedBy": "user@example.com",
                        "CreatedAt": "2026-04-01T12:00:00Z",
                        "LastUpdated": "2026-04-01T12:00:00Z",
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Unknown id or invalid UUID",
            "content": {
                "application/json": {
                    "example": {"detail": "Share pack not found: 550e8400-e29b-41d4-a716-446655440000"},
                }
            },
        },
    },
)
async def get_sharepack_status(
    request: Request,
    share_pack_id: str,
):
    """Retrieve the current provisioning status of a share pack.

    Looks up the most recent SCD Type 2 row for the given ``share_pack_id`` in
    ``deltashare.share_packs`` and returns its status, strategy, provisioning
    progress, and any error message.  This is the primary polling endpoint used
    after ``POST /workflow/sharepack/upload_and_validate`` to track whether the
    asynchronous provisioning has completed, failed, or is still in progress.

    Parameters
    ----------
    request : Request
        FastAPI request; ``app.state.domain_db_pool`` must be initialized.
    share_pack_id : str
        UUID of the share pack to query.  Must be a valid UUID string; invalid
        values or unknown IDs return 404.

    **Example response -- provisioning in progress (200):**

    .. code-block:: json

        {
            "SharePackId": "550e8400-e29b-41d4-a716-446655440000",
            "SharePackName": "SharePack_jdoe_acme_default",
            "Status": "IN_PROGRESS",
            "Strategy": "NEW",
            "ProvisioningStatus": "Step 3/7: Creating pipelines",
            "ErrorMessage": "",
            "RequestedBy": "jdoe@example.com",
            "CreatedAt": "2026-04-01T12:00:00Z",
            "LastUpdated": "2026-04-01T12:05:30Z"
        }

    **Example response -- provisioning completed (200):**

    .. code-block:: json

        {
            "SharePackId": "550e8400-e29b-41d4-a716-446655440000",
            "SharePackName": "SharePack_jdoe_acme_default",
            "Status": "COMPLETED",
            "Strategy": "NEW",
            "ProvisioningStatus": "All resources provisioned successfully",
            "ErrorMessage": "",
            "RequestedBy": "jdoe@example.com",
            "CreatedAt": "2026-04-01T12:00:00Z",
            "LastUpdated": "2026-04-01T12:08:45Z"
        }

    **Example response -- provisioning failed (200):**

    .. code-block:: json

        {
            "SharePackId": "550e8400-e29b-41d4-a716-446655440000",
            "SharePackName": "SharePack_jdoe_acme_default",
            "Status": "FAILED",
            "Strategy": "UPDATE",
            "ProvisioningStatus": "Rolled back after pipeline creation failure",
            "ErrorMessage": "Pipeline 'acme_pl' failed: source table 'catalog.schema.orders' not found in workspace",
            "RequestedBy": "jdoe@example.com",
            "CreatedAt": "2026-04-01T12:00:00Z",
            "LastUpdated": "2026-04-01T12:06:12Z"
        }

    **Example response -- not found (404):**

    .. code-block:: json

        {
            "detail": "Share pack not found: 550e8400-e29b-41d4-a716-446655440000"
        }

    Side effects
    ------------
    None -- read-only operation.
    """
    from dbrx_api.workflow.db.repository_share_pack import SharePackRepository

    db_pool = request.app.state.domain_db_pool
    repo = SharePackRepository(db_pool.pool)

    try:
        share_pack_uuid = UUID(share_pack_id)
        share_pack = await repo.get_current(share_pack_uuid)
    except Exception as e:
        logger.error(f"Error fetching share pack {share_pack_id}: {e}")
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Share pack not found: {share_pack_id}",
        )

    if not share_pack:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Share pack not found: {share_pack_id}",
        )

    return SharePackStatusResponse(
        SharePackId=str(share_pack["share_pack_id"]),
        SharePackName=share_pack["share_pack_name"],
        Status=share_pack["share_pack_status"],
        Strategy=share_pack["strategy"],
        ProvisioningStatus=share_pack.get("provisioning_status", ""),
        ErrorMessage=share_pack.get("error_message", ""),
        RequestedBy=share_pack["requested_by"],
        CreatedAt=share_pack["effective_from"],
        LastUpdated=share_pack["effective_from"],
    )


@ROUTER_WORKFLOW.get(
    "/health",
    response_model=WorkflowHealthResponse,
    summary="Check workflow DB and queue",
    responses={
        status.HTTP_200_OK: {
            "description": "DB and queue OK",
            "content": {
                "application/json": {
                    "example": {
                        "Message": "Workflow system healthy",
                        "DatabaseConnected": True,
                        "QueueConnected": True,
                        "TablesCount": 17,
                        "QueueMessageCount": 0,
                    }
                }
            },
        },
        status.HTTP_503_SERVICE_UNAVAILABLE: {
            "description": "DB or queue unhealthy",
            "content": {
                "application/json": {
                    "example": {
                        "Message": "Workflow system unhealthy",
                        "DatabaseConnected": False,
                        "QueueConnected": True,
                        "TablesCount": 0,
                        "QueueMessageCount": 0,
                    }
                }
            },
        },
    },
)
async def workflow_health(
    request: Request,
):
    """Check the health of the workflow subsystem (database and queue).

    Performs two reachability checks and returns their results in a single
    response:

    1. **Database** -- Calls ``db_pool.health_check()`` to verify the PostgreSQL
       connection pool is alive and responsive.
    2. **Queue** -- Calls ``queue_client.get_queue_length()`` to confirm the Azure
       Storage Queue is accessible and returns the current pending message count.

    Additionally retrieves the count of ``deltashare.*`` tables via
    ``db_pool.get_table_counts()`` as a schema-integrity signal.

    Returns 200 when both database and queue are healthy, or 503 Service
    Unavailable when either check fails.  The response body has the same JSON
    shape in both cases so callers can parse it uniformly.

    Parameters
    ----------
    request : Request
        FastAPI request; ``app.state.domain_db_pool`` and ``app.state.queue_client``
        must be initialized.

    **Example healthy response (200):**

    .. code-block:: json

        {
            "Message": "Workflow system healthy",
            "DatabaseConnected": true,
            "QueueConnected": true,
            "TablesCount": 18,
            "QueueMessageCount": 3
        }

    **Example unhealthy response -- database down (503):**

    .. code-block:: json

        {
            "Message": "Workflow system unhealthy",
            "DatabaseConnected": false,
            "QueueConnected": true,
            "TablesCount": 0,
            "QueueMessageCount": 3
        }

    **Example unhealthy response -- queue unreachable (503):**

    .. code-block:: json

        {
            "Message": "Workflow system unhealthy",
            "DatabaseConnected": true,
            "QueueConnected": false,
            "TablesCount": 18,
            "QueueMessageCount": 0
        }

    Side effects
    ------------
    None -- read-only health probe.
    """
    db_pool = request.app.state.domain_db_pool
    queue_client = request.app.state.queue_client

    # Check database
    db_healthy = await db_pool.health_check()

    # Check queue
    queue_healthy = False
    queue_message_count = 0
    try:
        queue_message_count = queue_client.get_queue_length()
        queue_healthy = True
    except Exception as e:
        logger.error(f"Queue health check failed: {e}")

    # Get table count
    tables_count = 0
    try:
        counts = await db_pool.get_table_counts()
        tables_count = len(counts)
    except Exception as e:
        logger.error(f"Failed to get table counts: {e}")

    if not db_healthy or not queue_healthy:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "Message": "Workflow system unhealthy",
                "DatabaseConnected": db_healthy,
                "QueueConnected": queue_healthy,
                "TablesCount": tables_count,
                "QueueMessageCount": queue_message_count,
            },
        )

    return JSONResponse(
        status_code=200,
        content={
            "Message": "Workflow system healthy",
            "DatabaseConnected": db_healthy,
            "QueueConnected": queue_healthy,
            "TablesCount": tables_count,
            "QueueMessageCount": queue_message_count,
        },
    )


@ROUTER_WORKFLOW.get(
    "/email/diagnostics",
    response_model=EmailDiagnosticsResponse,
    summary="Email and notification configuration diagnostics",
)
async def workflow_email_diagnostics(
    request: Request,
    settings: Settings = Depends(get_settings),
):
    """Return effective notification/SendGrid flags and queue presence (no secrets)."""
    from dbrx_api.workflow.email.email_service import notifications_runtime_flags

    _flags = notifications_runtime_flags(settings)
    qc = getattr(request.app.state, "queue_client", None)
    q_count = 0
    q_ok = qc is not None
    if qc is not None:
        try:
            q_count = qc.get_queue_length()
        except Exception as ex:
            logger.warning("Email diagnostics: could not read queue depth", error=str(ex))
            q_count = 0

    return EmailDiagnosticsResponse(
        Message="Email diagnostics",
        NotificationsEnabledEffective=bool(_flags["enable_notifications_effective"]),
        EnableNotificationsEnvUpperSet=_flags["enable_notifications_env_upper_set"],
        EnableNotificationsEnvLowerSet=_flags["enable_notifications_env_lower_set"],
        EnableNotificationsEnvAppsettingSet=_flags["enable_notifications_env_appsetting_set"],
        EnableNotificationsEnvRaw=_flags["enable_notifications_env_raw"],
        EnableNotificationsEnvEffective=_flags["enable_notifications_env_effective"],
        EnableNotificationsFromSettings=_flags["enable_notifications_settings"],
        SettingsLoadError=_flags["settings_load_error"],
        SendgridKeyEnvUpperSet=_flags["sendgrid_key_env_SENDGRID_API_KEY"],
        SendgridKeyEnvLowerSet=_flags["sendgrid_key_env_sendgrid_api_key"],
        SendgridKeyEnvAppsettingSet=_flags["sendgrid_key_env_APPSETTING_SENDGRID_API_KEY"],
        SendgridKeySettingsConfigured=_flags["sendgrid_key_settings_configured"],
        SendgridConfiguredEffective=_flags["sendgrid_configured_effective"],
        NotificationFromEmailResolved=str(_flags["notification_from_email_resolved"]),
        QueueClientConfigured=q_ok,
        QueueApproximateMessageCount=q_count,
        WorkflowEnabled=bool(settings.enable_workflow),
        DomainDbConfigured=bool(settings.domain_db_connection_string),
        EmailTestEndpointAllowed=bool(settings.allow_workflow_email_test),
    )


@ROUTER_WORKFLOW.post(
    "/email/test",
    response_model=EmailTestResponse,
    summary="Send a test email (allow_workflow_email_test must be true)",
)
async def workflow_email_test(
    body: EmailTestRequest,
    request: Request,
    settings: Settings = Depends(get_settings),
):
    """Send a single probe message through SendGrid to verify configuration."""
    if not settings.allow_workflow_email_test:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=(
                "Email test endpoint is disabled (allow_workflow_email_test=false). "
                "Set allow_workflow_email_test=true in App Settings for UAT/dev only."
            ),
        )
    addr = body.ToEmail.strip()
    if "@" not in addr or "." not in addr.split("@")[-1]:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="ToEmail must look like a valid email address.",
        )

    from dbrx_api.workflow.email.email_service import send_email

    pool = getattr(request.app.state, "domain_db_pool", None)
    html_body = (
        "<p>Delta Share workflow email connectivity test.</p>"
        "<p>If you received this message, SendGrid and notification flags are working for this API instance.</p>"
    )
    sent = await send_email(
        [addr],
        "Delta Share workflow email test",
        html_body,
        notification_type="GENERAL",
        db_pool=pool,
        settings=settings,
    )
    msg = (
        "Email accepted by SendGrid (check logs and deltashare.notifications if DB logging is enabled)."
        if sent
        else "Email not sent — see API logs (notifications disabled, missing SendGrid key, invalid recipients, or SendGrid error)."
    )
    return EmailTestResponse(Sent=sent, Message=msg)


async def _process_tenant_onboarding(request: Request, config: dict, filename: str, tenant_pack_id: UUID = None):
    """Process a tenant onboarding YAML file.

    Creates or updates tenant, tenant_regions, and projects in the database.
    Tracks status in deltashare.tenant_packs if tenant_pack_id is provided.
    """
    from dbrx_api.workflow.db.repository_project import ProjectRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRegionRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRepository
    from dbrx_api.workflow.db.repository_tenant_pack import TenantPackRepository

    db_pool = request.app.state.domain_db_pool
    if not db_pool:
        raise HTTPException(status_code=500, detail="Workflow DB not configured")

    tenant_repo = TenantRepository(db_pool.pool)
    tenant_region_repo = TenantRegionRepository(db_pool.pool)
    project_repo = ProjectRepository(db_pool.pool)
    tenant_pack_repo = TenantPackRepository(db_pool.pool)

    # tenant_pack record created by caller (upload_tenant_onboarding) if tenant_pack_id provided

    tenant_config = config.get("tenant") or {}
    regions_config = config.get("regions") or []
    projects_config = config.get("projects") or []
    regions_to_delete = config.get("regions_to_delete") or []
    projects_to_delete = config.get("projects_to_delete") or []
    warnings: list[str] = []

    # ── Validate tenant section ──────────────────────────────────────────
    tenant_name = (tenant_config.get("business_line") or tenant_config.get("tenant_name") or "").strip()
    if not tenant_name:
        raise HTTPException(
            status_code=400, detail="Tenant onboarding: 'tenant.business_line' or 'tenant.tenant_name' is required"
        )

    logger.info(f"Tenant onboarding: processing tenant '{tenant_name}' from {filename}")

    # All error handling for status updates is done by the outer caller
    # (upload_tenant_onboarding). This function just raises on failure.
    return await _do_tenant_onboarding(
        db_pool,
        tenant_repo,
        tenant_region_repo,
        project_repo,
        tenant_pack_repo,
        tenant_name,
        tenant_config,
        regions_config,
        projects_config,
        regions_to_delete,
        projects_to_delete,
        tenant_pack_id,
        filename,
        warnings,
    )


async def _do_tenant_onboarding(
    db_pool,
    tenant_repo,
    tenant_region_repo,
    project_repo,
    tenant_pack_repo,
    tenant_name,
    tenant_config,
    regions_config,
    projects_config,
    regions_to_delete,
    projects_to_delete,
    tenant_pack_id,
    filename,
    warnings,
):
    """Inner function that does the actual tenant onboarding processing."""

    import re

    from dbrx_api.dependencies import is_valid_databricks_url

    # ── Pre-flight validation ────────────────────────────────────────────
    validation_errors: list[str] = []

    def _validate_email(value: str, field_name: str) -> None:
        """Validate a single email or AD group name."""
        v = value.strip()
        if not v:
            return
        # Allow AD group names (no @ required) but if @ present, validate format
        if "@" in v:
            if "." not in v.split("@")[-1]:
                validation_errors.append(f"Invalid email in {field_name}: '{v}'")

    def _validate_email_list(values, field_name: str) -> None:
        """Validate a list or comma-separated string of emails/AD groups."""
        if not values:
            return
        if isinstance(values, str):
            values = [v.strip() for v in values.split(",") if v.strip()]
        for v in values:
            _validate_email(v, field_name)

    # Validate email/AD group fields in tenant section
    _validate_email_list(tenant_config.get("executive_team"), "tenant.executive_team")
    _validate_email_list(
        tenant_config.get("configurator_team") or tenant_config.get("configurator_ad_group"),
        "tenant.configurator_team",
    )
    _validate_email(tenant_config.get("requestor_email") or "", "tenant.requestor_email")

    # Validate email/AD group fields in project sections
    for i, proj in enumerate(projects_config):
        _validate_email_list(proj.get("approver"), f"projects[{i}].approver")
        _validate_email_list(proj.get("configurator"), f"projects[{i}].configurator")
        _validate_email(proj.get("requestor_email") or "", f"projects[{i}].requestor_email")

    # Validate source_workspace_ids — must be numeric Databricks workspace IDs
    _raw_swids = tenant_config.get("source_workspace_ids") or []
    if isinstance(_raw_swids, str):
        _raw_swids = [s.strip() for s in _raw_swids.split(",") if s.strip()]
    for swid in _raw_swids:
        swid_clean = str(swid).strip()
        # Workspace IDs are numeric (e.g., "3328600036097005") or adb-prefixed ("adb-3328600036097005")
        if not re.match(r"^(adb-?)?\d+$", swid_clean):
            validation_errors.append(
                f"Invalid source_workspace_id: '{swid_clean}'. "
                "Must be a numeric Databricks workspace ID (e.g., '3328600036097005' or 'adb-3328600036097005')"
            )

    # Validate workspace_url in regions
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

    if validation_errors:
        raise HTTPException(
            status_code=400,
            detail="Tenant onboarding validation failed:\n" + "\n".join(f"  - {e}" for e in validation_errors),
        )

    # ── Create or update tenant ──────────────────────────────────────────
    executive_team = tenant_config.get("executive_team")
    if isinstance(executive_team, str):
        executive_team = [e.strip() for e in executive_team.split(",") if e.strip()]

    configurator_team = tenant_config.get("configurator_team") or tenant_config.get("configurator_ad_group")
    if isinstance(configurator_team, str):
        configurator_team = [c.strip() for c in configurator_team.split(",") if c.strip()]

    source_workspace_ids = tenant_config.get("source_workspace_ids") or []
    if isinstance(source_workspace_ids, str):
        source_workspace_ids = [s.strip() for s in source_workspace_ids.split(",") if s.strip()]
    source_workspace_ids_to_remove = tenant_config.get("source_workspace_ids_to_remove") or []

    executive_team_to_remove = tenant_config.get("executive_team_to_remove") or []
    if isinstance(executive_team_to_remove, str):
        executive_team_to_remove = [e.strip() for e in executive_team_to_remove.split(",") if e.strip()]

    configurator_team_to_remove = tenant_config.get("configurator_team_to_remove") or []
    if isinstance(configurator_team_to_remove, str):
        configurator_team_to_remove = [c.strip() for c in configurator_team_to_remove.split(",") if c.strip()]

    requestor_email = tenant_config.get("requestor_email") or tenant_config.get("contact_email")

    import json as _json

    # Use PostgreSQL advisory lock to prevent concurrent read-modify-write
    # races on the same tenant. Lock key derived from tenant_name hash.
    # The lock is held across the entire read → merge → write cycle.
    _lock_key = abs(hash(tenant_name)) % (2**31)
    logger.info(f"Tenant onboarding: acquiring advisory lock (key={_lock_key}) for '{tenant_name}'")

    async with db_pool.pool.acquire() as _lock_conn:
        # Acquire advisory lock — blocks other onboardings for same tenant
        await _lock_conn.execute("SELECT pg_advisory_lock($1)", _lock_key)
        logger.info(f"Tenant onboarding: advisory lock acquired for '{tenant_name}'")
        try:
            existing_tenant = await tenant_repo.get_by_name(tenant_name)
            logger.info(f"Tenant onboarding: existing_tenant={'found' if existing_tenant else 'not found'}")

            if existing_tenant:
                # ── UPDATE existing tenant with append/remove/overwrite rules ──
                tenant_id = UUID(str(existing_tenant["tenant_id"]))

                # short_name: overwrite if different
                new_short_name = tenant_config.get("short_name") or existing_tenant.get("short_name")

                # executive_team: append only + remove
                db_exec = existing_tenant.get("executive_team", "[]")
                if isinstance(db_exec, str):
                    db_exec = _json.loads(db_exec)
                merged_exec = list(dict.fromkeys((db_exec or []) + (executive_team or [])))
                if executive_team_to_remove:
                    merged_exec = [e for e in merged_exec if e not in set(executive_team_to_remove)]

                # configurator_team: append only + remove
                db_config = existing_tenant.get("configurator_team", "[]")
                if isinstance(db_config, str):
                    db_config = _json.loads(db_config)
                merged_config_team = list(dict.fromkeys((db_config or []) + (configurator_team or [])))
                if configurator_team_to_remove:
                    merged_config_team = [c for c in merged_config_team if c not in set(configurator_team_to_remove)]

                # source_workspace_ids: append only + remove
                db_swids = existing_tenant.get("source_workspace_ids", "[]")
                if isinstance(db_swids, str):
                    db_swids = _json.loads(db_swids)
                merged_swids = list(dict.fromkeys((db_swids or []) + source_workspace_ids))
                if source_workspace_ids_to_remove:
                    merged_swids = [s for s in merged_swids if s not in set(source_workspace_ids_to_remove)]

                # requestor_email: new value creates new SCD2 version
                new_requestor = requestor_email or existing_tenant.get("requestor_email")

                await tenant_repo.update_tenant(
                    tenant_id,
                    updated_by=new_requestor or "tenant_onboarding",
                    short_name=new_short_name,
                    executive_team=merged_exec,
                    configurator_team=merged_config_team,
                    requestor_email=new_requestor,
                    source_workspace_ids=merged_swids,
                    change_reason="Updated via tenant onboarding YAML",
                )
                tenant = await tenant_repo.get_current(tenant_id)
                logger.info(f"Tenant onboarding: updated existing tenant '{tenant_name}' (tenant_id={tenant_id})")
            else:
                # ── CREATE new tenant ─────────────────────────────────────
                tenant = await tenant_repo.get_or_create_by_name(
                    tenant_name,
                    created_by=requestor_email or "tenant_onboarding",
                    short_name=tenant_config.get("short_name"),
                    executive_team=executive_team,
                    configurator_team=configurator_team,
                    requestor_email=requestor_email,
                    source_workspace_ids=source_workspace_ids,
                )
                logger.info(f"Tenant onboarding: created new tenant '{tenant_name}'")
        finally:
            # Release advisory lock — other onboardings for this tenant can proceed
            await _lock_conn.execute("SELECT pg_advisory_unlock($1)", _lock_key)

    tenant_id = UUID(str(tenant["tenant_id"]))

    # ── Process regions ──────────────────────────────────────────────────
    regions_created = 0
    for region_entry in regions_config:
        region = (region_entry.get("region") or "").strip().upper()
        workspace_url = (region_entry.get("workspace_url") or "").strip()

        if not region or not workspace_url:
            warnings.append(f"Skipping region entry with missing region or workspace_url: {region_entry}")
            continue

        if region not in ("AM", "EMEA"):
            raise HTTPException(status_code=400, detail=f"Invalid region '{region}'. Must be 'AM' or 'EMEA'.")

        if not workspace_url.startswith("https://"):
            raise HTTPException(
                status_code=400, detail=f"Region '{region}': workspace_url must be HTTPS: {workspace_url}"
            )

        existing_region = await tenant_region_repo.get_by_tenant_and_region(tenant_id, region)
        if existing_region:
            if existing_region["workspace_url"] != workspace_url:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"Region '{region}' already registered for tenant '{tenant_name}' "
                        f"with workspace_url '{existing_region['workspace_url']}'. "
                        f"Cannot change to '{workspace_url}'. "
                        f"Use the tenant CRUD API to update the region mapping."
                    ),
                )
            logger.info(f"Tenant onboarding: region '{region}' already registered with matching workspace_url")
        else:
            await tenant_region_repo.create_tenant_region(
                tenant_region_id=uuid4(),
                tenant_id=tenant_id,
                region=region,
                workspace_url=workspace_url,
                created_by=requestor_email or "tenant_onboarding",
            )
            regions_created += 1
            logger.info(f"Tenant onboarding: created region '{region}' → {workspace_url}")

    # Source workspace binding check skipped — deferred to future phase.
    # source_workspace_ids are stored in DB for reference only.

    # ── Process projects ─────────────────────────────────────────────────
    # Rules: client=immutable, approver/configurator=append+remove, requestor_email=versioning
    projects_created = 0
    projects_updated = 0
    for proj_entry in projects_config:
        proj_name = (proj_entry.get("name") or "").strip()
        if not proj_name:
            warnings.append(f"Skipping project with missing name: {proj_entry}")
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
            # ── UPDATE existing project ──────────────────────────────────
            project_id = UUID(str(existing_project["project_id"]))

            # client: immutable — warn if user tries to change
            yaml_client = proj_entry.get("client")
            db_client = existing_project.get("client")
            if yaml_client and db_client and yaml_client != db_client:
                warnings.append(
                    f"Project '{proj_name}': client cannot be changed after creation "
                    f"(current='{db_client}', requested='{yaml_client}'). Keeping current value."
                )

            # approver: append + remove
            db_approver = existing_project.get("approver", "[]")
            if isinstance(db_approver, str):
                db_approver = _json.loads(db_approver)
            merged_approver = list(dict.fromkeys((db_approver or []) + approver_add))
            if approver_remove:
                merged_approver = [a for a in merged_approver if a not in set(approver_remove)]

            # configurator: append + remove
            db_configurator = existing_project.get("configurator", "[]")
            if isinstance(db_configurator, str):
                db_configurator = _json.loads(db_configurator)
            merged_configurator = list(dict.fromkeys((db_configurator or []) + configurator_add))
            if configurator_remove:
                merged_configurator = [c for c in merged_configurator if c not in set(configurator_remove)]

            # description: overwrite if provided
            new_desc = proj_entry.get("description") or existing_project.get("description", "")

            await project_repo.update_project(
                project_id,
                updated_by=proj_requestor or "tenant_onboarding",
                approver=merged_approver,
                configurator=merged_configurator,
                description=new_desc,
                requestor_email=proj_requestor,
                change_reason="Updated via tenant onboarding YAML",
            )
            projects_updated += 1
            logger.info(f"Tenant onboarding: updated project '{proj_name}'")
        else:
            # ── CREATE new project ───────────────────────────────────────
            await project_repo.get_or_create_by_tenant_and_name(
                tenant_id,
                proj_name,
                created_by=proj_requestor or "tenant_onboarding",
                approver=approver_add,
                configurator=configurator_add,
                description=proj_entry.get("description"),
                client=proj_entry.get("client"),
                requestor_email=proj_requestor,
            )
            projects_created += 1
            logger.info(f"Tenant onboarding: created project '{proj_name}'")

    # ── Soft-delete regions ─────────────────────────────────────────────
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
                deletion_reason=f"Region '{region}' deleted via tenant onboarding YAML",
            )
            regions_deleted += 1
            logger.info(f"Tenant onboarding: soft-deleted region '{region}' for tenant '{tenant_name}'")
        else:
            warnings.append(f"Region '{region}' not found for tenant '{tenant_name}' — skipping delete")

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
                deletion_reason=f"Project '{proj_name}' deleted via tenant onboarding YAML",
            )
            projects_deleted += 1
            logger.info(f"Tenant onboarding: soft-deleted project '{proj_name}' for tenant '{tenant_name}'")
        else:
            warnings.append(f"Project '{proj_name}' not found for tenant '{tenant_name}' — skipping delete")

    logger.success(
        f"Tenant onboarding complete: tenant='{tenant_name}', "
        f"regions={regions_created} created, "
        f"projects={projects_created} created, {projects_updated} updated, "
        f"{regions_deleted} regions deleted, {projects_deleted} projects deleted"
    )

    # Update tenant_pack status — MUST succeed, not best-effort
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
        logger.info(f"Tenant onboarding: tenant_pack {tenant_pack_id} marked COMPLETED")

        # Link tenant_pack_id to tenant record (best-effort — non-critical)
        try:
            await tenant_repo.update_tenant(
                tenant_id,
                updated_by=requestor_email or "tenant_onboarding",
                tenant_pack_id=tenant_pack_id,
                change_reason=f"Linked to tenant_pack {tenant_pack_id}",
            )
        except Exception as link_err:
            logger.warning(f"Failed to link tenant_pack_id to tenant (non-critical): {link_err}")
            warnings.append(f"Tenant pack linked but tenant_pack_id reference not set: {link_err}")

    return JSONResponse(
        status_code=status.HTTP_201_CREATED,
        content={
            "Message": "Tenant onboarding completed successfully",
            "TenantName": tenant_name,
            "TenantId": str(tenant_id),
            "TenantPackId": str(tenant_pack_id) if tenant_pack_id else None,
            "RegionsCreated": regions_created,
            "RegionsDeleted": regions_deleted,
            "ProjectsCreated": projects_created,
            "ProjectsUpdated": projects_updated,
            "ProjectsDeleted": projects_deleted,
            "Warnings": warnings,
        },
    )


@ROUTER_WORKFLOW.post(
    "/tenant/upload",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Upload and queue tenant onboarding YAML",
    responses={
        status.HTTP_202_ACCEPTED: {
            "description": "Tenant pack record created and queued",
            "content": {
                "application/json": {
                    "example": {
                        "Message": "Tenant pack uploaded and queued for processing",
                        "TenantPackId": "550e8400-e29b-41d4-a716-446655440000",
                        "TenantName": "acme",
                        "Status": "IN_PROGRESS",
                    }
                }
            },
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Not YAML, wrong file type, or wrong endpoint",
            "content": {
                "application/json": {
                    "examples": {
                        "not_yaml": {
                            "value": {"detail": "Only YAML files supported for tenant onboarding currently"},
                        },
                        "sharepack_here": {
                            "summary": "Share pack on tenant path",
                            "value": {
                                "detail": (
                                    "This file is a share pack YAML (contains 'metadata' key). "
                                    "Please upload it via the Share Pack API: "
                                    "POST /api/workflow/sharepack/upload_and_validate"
                                )
                            },
                        },
                        "missing_tenant": {
                            "value": {"detail": "Not a tenant onboarding file: missing 'tenant' key"},
                        },
                        "bad_parse": {
                            "value": {"detail": "Invalid tenant YAML (YAMLError): <reason>"},
                        },
                    }
                }
            },
        },
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "description": "Synchronous fallback failed when queue unavailable",
            "content": {
                "application/json": {
                    "example": {"detail": "Tenant onboarding failed: <error>"},
                }
            },
        },
    },
)
async def upload_tenant_onboarding(
    request: Request,
    file: UploadFile = File(..., description="Tenant onboarding YAML file"),
    settings: Settings = Depends(get_settings),
):
    """Upload a tenant onboarding YAML and enqueue it for processing.

    Tenant onboarding is a prerequisite for share pack provisioning.  This
    endpoint accepts a YAML file with a top-level ``tenant`` key and performs
    the following steps:

    1. **Format validation** -- Only ``.yaml``/``.yml`` files are accepted.
       If the YAML contains a ``metadata`` key instead of ``tenant``, the
       caller is redirected to the share pack upload endpoint with a 400 error.
    2. **Stale cleanup** -- Any ``deltashare.tenant_packs`` rows stuck in
       ``IN_PROGRESS`` for more than 5 minutes are marked ``FAILED`` to prevent
       stale lock-ups from previous crashes.
    3. **DB persistence** -- A new ``deltashare.tenant_packs`` row is created
       with status ``IN_PROGRESS``.
    4. **Queue enqueue** -- The tenant pack ID is sent to the Azure Storage
       Queue for background processing by the queue consumer.  If no queue is
       configured (development mode), processing falls back to synchronous
       execution via ``process_tenant_onboarding``; a failure in this path
       returns 500.

    The background processor (or synchronous fallback) creates or updates
    tenants, tenant regions (AM/EMEA mapped to workspace URLs), and projects
    according to field-level update rules:

    - ``short_name`` / ``requestor_email``: overwrite on update.
    - ``executive_team`` / ``configurator_team`` / ``source_workspace_ids``:
      append-only with ``_to_remove`` support.
    - Project ``client``: immutable after creation.
    - Project ``approver`` / ``configurator``: append-only with ``_to_remove``.

    Parameters
    ----------
    request : Request
        FastAPI request; ``app.state.domain_db_pool`` and optionally
        ``app.state.queue_client`` must be initialized.
    file : UploadFile
        Tenant onboarding YAML file (``.yaml`` or ``.yml``).

    Request body
    ------------
    ``multipart/form-data`` with a single ``file`` field.

    **Example success response (202 Accepted):**

    .. code-block:: json

        {
            "Message": "Tenant pack uploaded and queued for processing",
            "TenantPackId": "550e8400-e29b-41d4-a716-446655440000",
            "TenantName": "acme",
            "Status": "IN_PROGRESS"
        }

    **Example validation error -- share pack on wrong endpoint (400):**

    .. code-block:: json

        {
            "detail": "This file is a share pack YAML (contains 'metadata' key). Please upload it via the Share Pack API: POST /api/workflow/sharepack/upload_and_validate"
        }

    **Example validation error -- missing tenant key (400):**

    .. code-block:: json

        {
            "detail": "Not a tenant onboarding file: missing 'tenant' key"
        }

    **Example validation error -- non-YAML file (400):**

    .. code-block:: json

        {
            "detail": "Only YAML files supported for tenant onboarding currently"
        }

    **Example synchronous fallback failure (500):**

    .. code-block:: json

        {
            "detail": "Tenant onboarding failed: connection refused to PostgreSQL at host:5432"
        }

    Side effects
    ------------
    - Creates a row in ``deltashare.tenant_packs`` with status ``IN_PROGRESS``.
    - Enqueues a message on the tenant processing queue (or processes
      synchronously if no queue is configured).
    - Marks stale ``IN_PROGRESS`` tenant packs older than 5 minutes as ``FAILED``.
    """
    import yaml

    content = await file.read()
    filename = file.filename or "unknown"

    try:
        if filename.lower().endswith((".yaml", ".yml")):
            parsed = yaml.safe_load(content)
        else:
            raise HTTPException(status_code=400, detail="Only YAML files supported for tenant onboarding currently")
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=400, detail=_tenant_yaml_error_detail(e)) from e

    if not isinstance(parsed, dict) or "tenant" not in parsed:
        # Check if this is a share pack YAML uploaded to the wrong endpoint
        if isinstance(parsed, dict) and "metadata" in parsed:
            raise HTTPException(
                status_code=400,
                detail=(
                    "This file is a share pack YAML (contains 'metadata' key). "
                    "Please upload it via the Share Pack API: "
                    "POST /api/workflow/sharepack/upload_and_validate"
                ),
            )
        raise HTTPException(status_code=400, detail="Not a tenant onboarding file: missing 'tenant' key")

    # 1. Store tenant_pack in DB (IN_PROGRESS)
    tenant_pack_id = uuid4()
    db_pool = request.app.state.domain_db_pool
    tenant_name = (
        (parsed.get("tenant") or {}).get("tenant_name")
        or (parsed.get("tenant") or {}).get("business_line")
        or "Unknown"
    )

    if db_pool:
        from dbrx_api.workflow.db.repository_tenant_pack import TenantPackRepository

        tp_repo = TenantPackRepository(db_pool.pool)

        # Cleanup stale IN_PROGRESS packs (stuck from previous failed runs)
        try:
            stale_packs = await tp_repo.list_stale_in_progress(stale_minutes=5)
            for stale in stale_packs:
                stale_id = UUID(str(stale["tenant_pack_id"]))
                await tp_repo.update_status(
                    stale_id,
                    status="FAILED",
                    error_message="Timed out — marked failed by retry cleanup",
                    updated_by="tenant_onboarding",
                )
                logger.info(f"Cleaned up stale tenant_pack {stale_id} (was IN_PROGRESS)")
        except Exception as cleanup_err:
            logger.debug(f"Stale tenant_pack cleanup skipped: {cleanup_err}")

        requestor = (parsed.get("tenant") or {}).get("requestor_email") or "tenant_onboarding"
        file_fmt = "xlsx" if filename.lower().endswith((".xlsx", ".xls")) else "yaml"
        await tp_repo.create_from_config(
            tenant_pack_id=tenant_pack_id,
            requested_by=requestor,
            config=parsed,
            file_format=file_fmt,
            original_filename=filename,
            created_by=requestor,
        )

    # 2. Enqueue for async processing
    queue_client = getattr(request.app.state, "queue_client", None)
    if queue_client:
        await queue_client.enqueue_tenant_pack_async(str(tenant_pack_id), tenant_name)
        logger.info(f"Tenant pack {tenant_pack_id} enqueued for async processing")
    else:
        # Fallback: no queue configured — process synchronously
        logger.warning("Queue not configured — processing tenant pack synchronously")
        try:
            from dbrx_api.workflow.orchestrator.tenant_onboarding import process_tenant_onboarding

            await process_tenant_onboarding(
                pool=db_pool.pool,
                config=parsed,
                tenant_pack_id=tenant_pack_id,
                settings=settings,
            )
        except Exception as sync_err:
            logger.opt(exception=True).error(f"Sync tenant onboarding failed: {sync_err}")
            if db_pool:
                try:
                    await tp_repo.update_status(
                        tenant_pack_id,
                        status="FAILED",
                        error_message=str(sync_err),
                        updated_by="tenant_onboarding",
                    )
                except Exception:
                    pass
            raise HTTPException(status_code=500, detail=f"Tenant onboarding failed: {sync_err}")

    return JSONResponse(
        status_code=status.HTTP_202_ACCEPTED,
        content={
            "Message": "Tenant pack uploaded and queued for processing",
            "TenantPackId": str(tenant_pack_id),
            "TenantName": tenant_name,
            "Status": "IN_PROGRESS",
        },
    )


@ROUTER_WORKFLOW.get(
    "/tenant/{tenant_pack_id}",
    summary="Get tenant pack status",
    responses={
        status.HTTP_200_OK: {
            "description": "Tenant pack row",
            "content": {
                "application/json": {
                    "example": {
                        "TenantPackId": "550e8400-e29b-41d4-a716-446655440000",
                        "Status": "COMPLETED",
                        "TenantId": "660e8400-e29b-41d4-a716-446655440001",
                        "RequestedBy": "admin@example.com",
                        "RegionsCreated": 2,
                        "ProjectsCreated": 1,
                        "ProjectsUpdated": 0,
                        "ErrorMessage": "",
                        "CreatedAt": "2026-04-01T12:00:00Z",
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Unknown tenant_pack_id",
            "content": {
                "application/json": {
                    "example": {"detail": "Tenant pack not found: 550e8400-e29b-41d4-a716-446655440000"},
                }
            },
        },
    },
)
async def get_tenant_pack_status(
    request: Request,
    tenant_pack_id: str,
):
    """Retrieve the current status and result counters for a tenant pack.

    Looks up the most recent row for the given ``tenant_pack_id`` in
    ``deltashare.tenant_packs`` and returns its processing status, associated
    tenant ID, and onboarding counters (regions created, projects created/updated).
    This is the primary polling endpoint used after
    ``POST /workflow/tenant/upload`` to track whether the tenant onboarding has
    completed, failed, or is still in progress.

    Parameters
    ----------
    request : Request
        FastAPI request; ``app.state.domain_db_pool`` must be initialized.
    tenant_pack_id : str
        UUID of the tenant pack to query.  Must be a valid UUID string; invalid
        values or unknown IDs return 404.

    **Example response -- onboarding in progress (200):**

    .. code-block:: json

        {
            "TenantPackId": "550e8400-e29b-41d4-a716-446655440000",
            "Status": "IN_PROGRESS",
            "TenantId": "",
            "RequestedBy": "admin@example.com",
            "RegionsCreated": 0,
            "ProjectsCreated": 0,
            "ProjectsUpdated": 0,
            "ErrorMessage": "",
            "CreatedAt": "2026-04-01T12:00:00Z"
        }

    **Example response -- onboarding completed (200):**

    .. code-block:: json

        {
            "TenantPackId": "550e8400-e29b-41d4-a716-446655440000",
            "Status": "COMPLETED",
            "TenantId": "660e8400-e29b-41d4-a716-446655440001",
            "RequestedBy": "admin@example.com",
            "RegionsCreated": 2,
            "ProjectsCreated": 3,
            "ProjectsUpdated": 1,
            "ErrorMessage": "",
            "CreatedAt": "2026-04-01T12:00:00Z"
        }

    **Example response -- onboarding failed (200):**

    .. code-block:: json

        {
            "TenantPackId": "550e8400-e29b-41d4-a716-446655440000",
            "Status": "FAILED",
            "TenantId": "660e8400-e29b-41d4-a716-446655440001",
            "RequestedBy": "admin@example.com",
            "RegionsCreated": 1,
            "ProjectsCreated": 0,
            "ProjectsUpdated": 0,
            "ErrorMessage": "Region 'EMEA': workspace_url must be HTTPS: http://wrong-url",
            "CreatedAt": "2026-04-01T12:00:00Z"
        }

    **Example response -- not found (404):**

    .. code-block:: json

        {
            "detail": "Tenant pack not found: 550e8400-e29b-41d4-a716-446655440000"
        }

    Side effects
    ------------
    None -- read-only operation.
    """
    from dbrx_api.workflow.db.repository_tenant_pack import TenantPackRepository

    db_pool = request.app.state.domain_db_pool
    repo = TenantPackRepository(db_pool.pool)

    try:
        tp_uuid = UUID(tenant_pack_id)
        tenant_pack = await repo.get_current(tp_uuid)
    except Exception:
        raise HTTPException(status_code=404, detail=f"Tenant pack not found: {tenant_pack_id}")

    if not tenant_pack:
        raise HTTPException(status_code=404, detail=f"Tenant pack not found: {tenant_pack_id}")

    return {
        "TenantPackId": str(tenant_pack["tenant_pack_id"]),
        "Status": tenant_pack["tenant_pack_status"],
        "TenantId": str(tenant_pack.get("tenant_id") or ""),
        "RequestedBy": tenant_pack["requested_by"],
        "RegionsCreated": tenant_pack.get("regions_created", 0),
        "ProjectsCreated": tenant_pack.get("projects_created", 0),
        "ProjectsUpdated": tenant_pack.get("projects_updated", 0),
        "ErrorMessage": tenant_pack.get("error_message", ""),
        "CreatedAt": tenant_pack.get("effective_from"),
    }
