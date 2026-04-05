"""Tenant, region, and project CRUD (workflow domain database)."""

from uuid import UUID
from uuid import uuid4

from dbrx_api.monitoring.structured_log import get_module_logger
from dbrx_api.schemas.schemas_workflow import CreateProjectRequest
from dbrx_api.schemas.schemas_workflow import CreateTenantRegionRequest
from dbrx_api.schemas.schemas_workflow import CreateTenantRequest
from dbrx_api.schemas.schemas_workflow import UpdateProjectRequest
from dbrx_api.schemas.schemas_workflow import UpdateTenantRegionRequest
from dbrx_api.schemas.schemas_workflow import UpdateTenantRequest
from fastapi import APIRouter
from fastapi import HTTPException
from fastapi import Request
from fastapi import status

logger = get_module_logger(__name__)

ROUTER_TENANT = APIRouter(tags=["Tenants"])

_TENANT_404 = {
    "description": "Tenant not found",
    "content": {"application/json": {"example": {"detail": "Tenant not found: acme"}}},
}
_PROJECT_404 = {
    "description": "Tenant or project not found",
    "content": {"application/json": {"example": {"detail": "Project not found: my-project"}}},
}
_REGION_404 = {
    "description": "Tenant or region not found",
    "content": {"application/json": {"example": {"detail": "Region 'EMEA' not found for tenant 'acme'"}}},
}


@ROUTER_TENANT.get(
    "/tenants",
    summary="List active tenants",
    responses={
        status.HTTP_200_OK: {
            "description": "Tenants returned",
            "content": {
                "application/json": {
                    "example": {
                        "Tenants": [
                            {
                                "tenant_id": "550e8400-e29b-41d4-a716-446655440000",
                                "tenant_name": "acme",
                                "short_name": "ACM",
                            }
                        ],
                        "Count": 1,
                    }
                }
            },
        }
    },
)
async def list_tenants(request: Request):
    """List all active tenants from the domain database.

    Retrieves the current SCD Type 2 rows for every non-deleted tenant
    in ``deltashare.tenants``.  Only the latest version of each tenant
    is returned (expired / soft-deleted rows are excluded).

    **Example success response (200):**

    .. code-block:: json

        {
            "Tenants": [
                {
                    "tenant_id": "550e8400-e29b-41d4-a716-446655440000",
                    "tenant_name": "Azara",
                    "short_name": "AZ",
                    "requestor_email": "admin@jll.com",
                    "executive_team": ["exec1@jll.com"],
                    "configurator_team": ["config1@jll.com"],
                    "source_workspace_urls": ["https://adb-1234567890123456.7.azuredatabricks.net"],
                    "source_workspace_ids": ["1234567890123456"]
                },
                {
                    "tenant_id": "660e8400-e29b-41d4-a716-446655440001",
                    "tenant_name": "Capital Markets",
                    "short_name": "CM",
                    "requestor_email": "cm-admin@jll.com",
                    "executive_team": ["vp-cm@jll.com"],
                    "configurator_team": ["cm-config@jll.com"],
                    "source_workspace_urls": [],
                    "source_workspace_ids": []
                }
            ],
            "Count": 2
        }

    Parameters
    ----------
    request : Request
        FastAPI request; ``app.state.domain_db_pool`` supplies the
        asyncpg connection pool.

    Returns
    -------
    dict
        ``{"Tenants": [...], "Count": int}`` where each element is a
        tenant record dict.
    """
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    repo = TenantRepository(db_pool.pool)
    tenants = await repo.list_all()
    return {"Tenants": tenants, "Count": len(tenants)}


@ROUTER_TENANT.get(
    "/tenants/{tenant_name}",
    summary="Get tenant by name",
    responses={
        status.HTTP_200_OK: {"description": "Tenant record"},
        status.HTTP_404_NOT_FOUND: _TENANT_404,
    },
)
async def get_tenant(request: Request, tenant_name: str):
    """Retrieve a single tenant by name.

    Looks up the current (non-expired) SCD Type 2 row in
    ``deltashare.tenants`` whose ``tenant_name`` matches the path
    parameter.  Returns 404 if no active row exists.

    **Example success response (200):**

    .. code-block:: json

        {
            "tenant_id": "550e8400-e29b-41d4-a716-446655440000",
            "tenant_name": "Azara",
            "short_name": "AZ",
            "requestor_email": "admin@jll.com",
            "executive_team": ["exec1@jll.com"],
            "configurator_team": ["config1@jll.com"],
            "source_workspace_urls": ["https://adb-1234567890123456.7.azuredatabricks.net"],
            "source_workspace_ids": ["1234567890123456"]
        }

    **Example error response (404):**

    .. code-block:: json

        {
            "detail": "Tenant not found: nonexistent-tenant"
        }

    Parameters
    ----------
    request : Request
        FastAPI request providing the database pool via
        ``app.state.domain_db_pool``.
    tenant_name : str
        The unique tenant (business-line) name to look up.

    Returns
    -------
    dict
        The full tenant record as stored in the database.

    Raises
    ------
    HTTPException (404)
        When no active tenant matches *tenant_name*.
    """
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    repo = TenantRepository(db_pool.pool)
    tenant = await repo.get_by_name(tenant_name)
    if not tenant:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Tenant not found: {tenant_name}")
    return tenant


@ROUTER_TENANT.post(
    "/tenants",
    status_code=status.HTTP_201_CREATED,
    summary="Create tenant",
    responses={
        status.HTTP_201_CREATED: {
            "description": "Tenant created",
            "content": {
                "application/json": {
                    "example": {
                        "Message": "Tenant created: acme",
                        "TenantId": "550e8400-e29b-41d4-a716-446655440000",
                    }
                }
            },
        },
        status.HTTP_409_CONFLICT: {
            "description": "Duplicate tenant name",
            "content": {"application/json": {"example": {"detail": "Tenant already exists: acme"}}},
        },
    },
)
async def create_tenant(request: Request, body: CreateTenantRequest):
    """Create a new tenant (business line) in the domain database.

    Inserts a new row into ``deltashare.tenants`` with the fields
    supplied in the request body.  A UUID is generated server-side for
    the ``tenant_id``.  The tenant must be onboarded before any share
    packs can reference it.

    Region-to-workspace mappings are managed separately via
    ``POST /tenants/{name}/regions``.

    **Example request:**

    .. code-block:: json

        {
            "tenant_name": "Azara",
            "short_name": "AZ",
            "requestor_email": "admin@jll.com",
            "executive_team": ["exec1@jll.com", "exec2@jll.com"],
            "configurator_team": ["config1@jll.com"],
            "source_workspace_urls": ["https://adb-1234567890123456.7.azuredatabricks.net"],
            "source_workspace_ids": ["1234567890123456"]
        }

    **Example success response (201):**

    .. code-block:: json

        {
            "Message": "Tenant created: Azara",
            "TenantId": "a1b2c3d4-e5f6-7890-abcd-ef1234567890"
        }

    **Example error response (409):**

    .. code-block:: json

        {
            "detail": "Tenant already exists: Azara"
        }

    Parameters
    ----------
    request : Request
        FastAPI request providing the database pool via
        ``app.state.domain_db_pool``.
    body : CreateTenantRequest
        Tenant fields including ``tenant_name``, ``short_name``,
        ``executive_team``, ``configurator_team``, ``requestor_email``,
        and ``source_workspace_urls``.

    Returns
    -------
    dict
        ``{"Message": "Tenant created: ...", "TenantId": "<uuid>"}``

    Raises
    ------
    HTTPException (409)
        When a tenant with the same name already exists.

    Side Effects
    ------------
    - Inserts a new SCD2 row into ``deltashare.tenants``.
    - Logs the creation event at INFO level.
    """
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    repo = TenantRepository(db_pool.pool)

    tenant_name = body.tenant_name.strip()

    existing = await repo.get_by_name(tenant_name)
    if existing:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=f"Tenant already exists: {tenant_name}")

    tenant_id = uuid4()
    await repo.create_tenant(
        tenant_id=tenant_id,
        tenant_name=tenant_name,
        short_name=body.short_name,
        executive_team=body.executive_team or [],
        configurator_team=body.configurator_team or [],
        requestor_email=body.requestor_email,
        source_workspace_urls=body.source_workspace_urls or [],
        source_workspace_ids=body.source_workspace_ids or [],
        created_by="api",
    )
    logger.info(f"Created tenant: {tenant_name} (tenant_id={tenant_id})")
    return {"Message": f"Tenant created: {tenant_name}", "TenantId": str(tenant_id)}


@ROUTER_TENANT.put(
    "/tenants/{tenant_name}",
    summary="Update tenant fields",
    responses={
        status.HTTP_200_OK: {
            "description": "Updated",
            "content": {"application/json": {"example": {"Message": "Tenant updated: acme"}}},
        },
        status.HTTP_404_NOT_FOUND: _TENANT_404,
    },
)
async def update_tenant(request: Request, tenant_name: str, body: UpdateTenantRequest):
    """Update fields on an existing tenant using SCD Type 2 versioning.

    Expires the current row in ``deltashare.tenants`` and creates a new
    version with the updated fields.  Only fields present (non-None) in
    the request body are changed; omitted fields carry forward from the
    previous version.

    **Example request:**

    .. code-block:: json

        {
            "short_name": "AZR",
            "requestor_email": "new-admin@jll.com",
            "executive_team": ["exec1@jll.com", "exec3@jll.com"],
            "configurator_team": ["config1@jll.com", "config2@jll.com"]
        }

    **Example success response (200):**

    .. code-block:: json

        {
            "Message": "Tenant updated: Azara"
        }

    **Example error response (404):**

    .. code-block:: json

        {
            "detail": "Tenant not found: nonexistent-tenant"
        }

    Parameters
    ----------
    request : Request
        FastAPI request providing the database pool.
    tenant_name : str
        Path parameter identifying the tenant to update.
    body : UpdateTenantRequest
        Fields to update.  ``short_name`` and ``requestor_email``
        overwrite; list fields like ``executive_team`` and
        ``configurator_team`` follow append-only semantics when
        modified through the tenant onboarding flow.

    Returns
    -------
    dict
        ``{"Message": "Tenant updated: ..."}``

    Raises
    ------
    HTTPException (404)
        When no active tenant matches *tenant_name*.

    Side Effects
    ------------
    - Creates a new SCD2 version in ``deltashare.tenants``, expiring
      the previous current row.
    - Logs the update event at INFO level.
    """
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    repo = TenantRepository(db_pool.pool)

    tenant = await repo.get_by_name(tenant_name)
    if not tenant:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Tenant not found: {tenant_name}")

    tenant_id = UUID(str(tenant["tenant_id"]))
    update_fields = {k: v for k, v in body.model_dump(exclude_none=True).items() if k != "updated_by"}
    await repo.update_tenant(
        tenant_id,
        updated_by="api",
        **update_fields,
    )
    logger.info(f"Updated tenant: {tenant_name}")
    return {"Message": f"Tenant updated: {tenant_name}"}


@ROUTER_TENANT.delete(
    "/tenants/{tenant_name}",
    summary="Soft-delete tenant",
    responses={
        status.HTTP_200_OK: {
            "description": "Marked deleted",
            "content": {"application/json": {"example": {"Message": "Tenant deleted: acme"}}},
        },
        status.HTTP_404_NOT_FOUND: _TENANT_404,
    },
)
async def delete_tenant(request: Request, tenant_name: str):
    """Soft-delete a tenant by expiring its current SCD Type 2 row.

    Marks the tenant as deleted by setting the ``valid_to`` timestamp on
    the current row in ``deltashare.tenants``.  Historical versions are
    preserved for audit purposes -- no physical deletion occurs.

    **Example success response (200):**

    .. code-block:: json

        {
            "Message": "Tenant deleted: Azara"
        }

    **Example error response (404):**

    .. code-block:: json

        {
            "detail": "Tenant not found: nonexistent-tenant"
        }

    Parameters
    ----------
    request : Request
        FastAPI request providing the database pool.
    tenant_name : str
        Path parameter identifying the tenant to delete.

    Returns
    -------
    dict
        ``{"Message": "Tenant deleted: ..."}``

    Raises
    ------
    HTTPException (404)
        When no active tenant matches *tenant_name*.

    Side Effects
    ------------
    - Expires the current SCD2 row in ``deltashare.tenants`` with
      ``deleted_by='api'`` and a deletion reason.
    - Logs the soft-delete event at INFO level.
    """
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    repo = TenantRepository(db_pool.pool)

    tenant = await repo.get_by_name(tenant_name)
    if not tenant:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Tenant not found: {tenant_name}")

    tenant_id = UUID(str(tenant["tenant_id"]))
    await repo.soft_delete(tenant_id, deleted_by="api", deletion_reason=f"Deleted via API: {tenant_name}")
    logger.info(f"Soft-deleted tenant: {tenant_name}")
    return {"Message": f"Tenant deleted: {tenant_name}"}


@ROUTER_TENANT.get(
    "/tenants/{tenant_name}/regions",
    summary="List regions for tenant",
    responses={
        status.HTTP_200_OK: {
            "description": "Region rows",
            "content": {
                "application/json": {
                    "example": {
                        "Regions": [
                            {
                                "tenant_region_id": "660e8400-e29b-41d4-a716-446655440001",
                                "region": "AM",
                                "workspace_url": "https://adb-0000000000000000.0.azuredatabricks.net",
                            }
                        ],
                        "Count": 1,
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: _TENANT_404,
    },
)
async def list_tenant_regions(request: Request, tenant_name: str):
    """List all active region mappings for a tenant.

    Returns the current SCD Type 2 rows from
    ``deltashare.tenant_regions`` that belong to the specified tenant.
    Each region row maps a geographic region (AM or EMEA) to a
    Databricks workspace URL used during share pack provisioning.

    **Example success response (200):**

    .. code-block:: json

        {
            "Regions": [
                {
                    "tenant_region_id": "660e8400-e29b-41d4-a716-446655440001",
                    "tenant_id": "550e8400-e29b-41d4-a716-446655440000",
                    "region": "AM",
                    "workspace_url": "https://adb-1234567890123456.7.azuredatabricks.net"
                },
                {
                    "tenant_region_id": "770e8400-e29b-41d4-a716-446655440002",
                    "tenant_id": "550e8400-e29b-41d4-a716-446655440000",
                    "region": "EMEA",
                    "workspace_url": "https://adb-9876543210987654.3.azuredatabricks.net"
                }
            ],
            "Count": 2
        }

    **Example error response (404):**

    .. code-block:: json

        {
            "detail": "Tenant not found: nonexistent-tenant"
        }

    Parameters
    ----------
    request : Request
        FastAPI request providing the database pool.
    tenant_name : str
        Path parameter identifying the parent tenant.

    Returns
    -------
    dict
        ``{"Regions": [...], "Count": int}`` where each element
        contains ``tenant_region_id``, ``region``, and
        ``workspace_url``.

    Raises
    ------
    HTTPException (404)
        When no active tenant matches *tenant_name*.
    """
    from dbrx_api.workflow.db.repository_tenant import TenantRegionRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    tenant_repo = TenantRepository(db_pool.pool)
    region_repo = TenantRegionRepository(db_pool.pool)

    tenant = await tenant_repo.get_by_name(tenant_name)
    if not tenant:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Tenant not found: {tenant_name}")

    tenant_id = UUID(str(tenant["tenant_id"]))
    regions = await region_repo.list_by_tenant(tenant_id)
    return {"Regions": regions, "Count": len(regions)}


@ROUTER_TENANT.post(
    "/tenants/{tenant_name}/regions",
    status_code=status.HTTP_201_CREATED,
    summary="Add tenant region",
    responses={
        status.HTTP_201_CREATED: {
            "description": "Region added",
            "content": {
                "application/json": {
                    "example": {"Message": "Region 'AM' added to tenant 'acme'"},
                }
            },
        },
        status.HTTP_404_NOT_FOUND: _TENANT_404,
        status.HTTP_409_CONFLICT: {
            "description": "Region already defined",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "Region 'AM' already exists for tenant 'acme'. Use PUT to update.",
                    }
                }
            },
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Invalid region or URL",
            "content": {
                "application/json": {
                    "examples": {
                        "region": {"value": {"detail": "region must be 'AM' or 'EMEA'"}},
                        "https": {"value": {"detail": "workspace_url must be a valid HTTPS URL"}},
                    }
                }
            },
        },
    },
)
async def create_tenant_region(request: Request, tenant_name: str, body: CreateTenantRegionRequest):
    """Add a region-to-workspace-URL mapping for a tenant.

    Creates a new row in ``deltashare.tenant_regions`` linking the
    tenant to a Databricks workspace URL for the specified geographic
    region.  Valid regions are ``AM`` and ``EMEA``.  The workspace URL
    must use HTTPS.

    Share pack uploads validate their ``workspace_url`` against the
    whitelisted URL registered here for the tenant's region.  Use
    ``PUT /tenants/{name}/regions/{region}`` to change an existing URL.

    **Example request:**

    .. code-block:: json

        {
            "region": "AM",
            "workspace_url": "https://adb-1234567890123456.7.azuredatabricks.net"
        }

    **Example success response (201):**

    .. code-block:: json

        {
            "Message": "Region 'AM' added to tenant 'Azara'"
        }

    **Example error response (409):**

    .. code-block:: json

        {
            "detail": "Region 'AM' already exists for tenant 'Azara'. Use PUT to update."
        }

    **Example error response (400):**

    .. code-block:: json

        {
            "detail": "region must be 'AM' or 'EMEA'"
        }

    Parameters
    ----------
    request : Request
        FastAPI request providing the database pool.
    tenant_name : str
        Path parameter identifying the parent tenant.
    body : CreateTenantRegionRequest
        Must include ``region`` (AM or EMEA) and ``workspace_url``
        (HTTPS Databricks workspace URL).

    Returns
    -------
    dict
        ``{"Message": "Region '<region>' added to tenant '<name>'"}``

    Raises
    ------
    HTTPException (404)
        When no active tenant matches *tenant_name*.
    HTTPException (400)
        When *region* is not AM/EMEA or *workspace_url* is not HTTPS.
    HTTPException (409)
        When the region already exists for this tenant.

    Side Effects
    ------------
    - Inserts a new SCD2 row into ``deltashare.tenant_regions``.
    - Logs the creation event at INFO level.
    """
    from dbrx_api.workflow.db.repository_tenant import TenantRegionRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    tenant_repo = TenantRepository(db_pool.pool)
    region_repo = TenantRegionRepository(db_pool.pool)

    tenant = await tenant_repo.get_by_name(tenant_name)
    if not tenant:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Tenant not found: {tenant_name}")

    tenant_id = UUID(str(tenant["tenant_id"]))
    region = body.region.strip().upper()
    workspace_url = body.workspace_url.strip()

    if region not in ("AM", "EMEA"):
        raise HTTPException(status_code=400, detail="region must be 'AM' or 'EMEA'")
    if not workspace_url.startswith("https://"):
        raise HTTPException(status_code=400, detail="workspace_url must be a valid HTTPS URL")

    existing = await region_repo.get_by_tenant_and_region(tenant_id, region)
    if existing:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Region '{region}' already exists for tenant '{tenant_name}'. Use PUT to update.",
        )

    await region_repo.create_tenant_region(
        tenant_region_id=uuid4(),
        tenant_id=tenant_id,
        region=region,
        workspace_url=workspace_url,
        created_by="api",
    )
    logger.info(f"Created region '{region}' for tenant '{tenant_name}' → {workspace_url}")
    return {"Message": f"Region '{region}' added to tenant '{tenant_name}'"}


@ROUTER_TENANT.put(
    "/tenants/{tenant_name}/regions/{region}",
    summary="Update region workspace URL",
    responses={
        status.HTTP_200_OK: {
            "description": "Updated",
            "content": {
                "application/json": {"example": {"Message": "Region 'AM' updated for tenant 'acme'"}},
            },
        },
        status.HTTP_404_NOT_FOUND: _REGION_404,
        status.HTTP_400_BAD_REQUEST: {
            "description": "URL must be HTTPS",
            "content": {
                "application/json": {"example": {"detail": "workspace_url must be a valid HTTPS URL"}},
            },
        },
    },
)
async def update_tenant_region(request: Request, tenant_name: str, region: str, body: UpdateTenantRegionRequest):
    """Update the workspace URL for an existing tenant region.

    Replaces the Databricks workspace URL on the specified region row
    in ``deltashare.tenant_regions`` using SCD Type 2 versioning.  The
    new URL must use HTTPS.  Future share pack uploads for this tenant
    and region will validate against the updated URL.

    **Example request:**

    .. code-block:: json

        {
            "workspace_url": "https://adb-9999999999999999.1.azuredatabricks.net"
        }

    **Example success response (200):**

    .. code-block:: json

        {
            "Message": "Region 'AM' updated for tenant 'Azara'"
        }

    **Example error response (404):**

    .. code-block:: json

        {
            "detail": "Region 'EMEA' not found for tenant 'Azara'"
        }

    **Example error response (400):**

    .. code-block:: json

        {
            "detail": "workspace_url must be a valid HTTPS URL"
        }

    Parameters
    ----------
    request : Request
        FastAPI request providing the database pool.
    tenant_name : str
        Path parameter identifying the parent tenant.
    region : str
        Path parameter for the region to update (AM or EMEA,
        case-insensitive).
    body : UpdateTenantRegionRequest
        Must include ``workspace_url`` (the new HTTPS workspace URL).

    Returns
    -------
    dict
        ``{"Message": "Region '<region>' updated for tenant '<name>'"}``

    Raises
    ------
    HTTPException (404)
        When the tenant or the specified region mapping does not exist.
    HTTPException (400)
        When *workspace_url* is not HTTPS.

    Side Effects
    ------------
    - Creates a new SCD2 version in ``deltashare.tenant_regions``,
      expiring the previous row.
    - Logs the update event at INFO level.
    """
    from dbrx_api.workflow.db.repository_tenant import TenantRegionRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    tenant_repo = TenantRepository(db_pool.pool)
    region_repo = TenantRegionRepository(db_pool.pool)

    tenant = await tenant_repo.get_by_name(tenant_name)
    if not tenant:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Tenant not found: {tenant_name}")

    tenant_id = UUID(str(tenant["tenant_id"]))
    region_upper = region.strip().upper()

    existing = await region_repo.get_by_tenant_and_region(tenant_id, region_upper)
    if not existing:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Region '{region_upper}' not found for tenant '{tenant_name}'",
        )

    new_url = body.workspace_url.strip()
    if not new_url.startswith("https://"):
        raise HTTPException(status_code=400, detail="workspace_url must be a valid HTTPS URL")

    region_id = UUID(str(existing["tenant_region_id"]))
    fields = {
        "tenant_id": tenant_id,
        "region": region_upper,
        "workspace_url": new_url,
        "is_deleted": False,
    }
    await region_repo.create_or_update(region_id, fields, "api", "Region workspace_url updated")
    logger.info(f"Updated region '{region_upper}' for tenant '{tenant_name}' → {new_url}")
    return {"Message": f"Region '{region_upper}' updated for tenant '{tenant_name}'"}


@ROUTER_TENANT.delete(
    "/tenants/{tenant_name}/regions/{region}",
    summary="Soft-delete tenant region",
    responses={
        status.HTTP_200_OK: {
            "description": "Region removed",
            "content": {
                "application/json": {"example": {"Message": "Region 'AM' deleted for tenant 'acme'"}},
            },
        },
        status.HTTP_404_NOT_FOUND: _REGION_404,
    },
)
async def delete_tenant_region(request: Request, tenant_name: str, region: str):
    """Soft-delete a tenant region by expiring its current SCD Type 2 row.

    Marks the region mapping as deleted by setting the ``valid_to``
    timestamp on the current row in ``deltashare.tenant_regions``.
    Historical versions are preserved for audit.  After deletion, share
    pack uploads for this tenant and region will no longer find a
    whitelisted workspace URL.

    **Example success response (200):**

    .. code-block:: json

        {
            "Message": "Region 'AM' deleted for tenant 'Azara'"
        }

    **Example error response (404):**

    .. code-block:: json

        {
            "detail": "Region 'EMEA' not found for tenant 'Azara'"
        }

    Parameters
    ----------
    request : Request
        FastAPI request providing the database pool.
    tenant_name : str
        Path parameter identifying the parent tenant.
    region : str
        Path parameter for the region to delete (AM or EMEA,
        case-insensitive).

    Returns
    -------
    dict
        ``{"Message": "Region '<region>' deleted for tenant '<name>'"}``

    Raises
    ------
    HTTPException (404)
        When the tenant or the specified region mapping does not exist.

    Side Effects
    ------------
    - Expires the current SCD2 row in ``deltashare.tenant_regions``
      with ``deleted_by='api'`` and a deletion reason.
    - Logs the soft-delete event at INFO level.
    """
    from dbrx_api.workflow.db.repository_tenant import TenantRegionRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    tenant_repo = TenantRepository(db_pool.pool)
    region_repo = TenantRegionRepository(db_pool.pool)

    tenant = await tenant_repo.get_by_name(tenant_name)
    if not tenant:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Tenant not found: {tenant_name}")

    tenant_id = UUID(str(tenant["tenant_id"]))
    region_upper = region.strip().upper()

    existing = await region_repo.get_by_tenant_and_region(tenant_id, region_upper)
    if not existing:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Region '{region_upper}' not found for tenant '{tenant_name}'",
        )

    region_id = UUID(str(existing["tenant_region_id"]))
    await region_repo.soft_delete(
        region_id, deleted_by="api", deletion_reason=f"Region '{region_upper}' deleted via API"
    )
    logger.info(f"Soft-deleted region '{region_upper}' for tenant '{tenant_name}'")
    return {"Message": f"Region '{region_upper}' deleted for tenant '{tenant_name}'"}


@ROUTER_TENANT.get(
    "/tenants/{tenant_name}/projects",
    summary="List projects for tenant",
    responses={
        status.HTTP_200_OK: {
            "description": "Project rows",
            "content": {
                "application/json": {
                    "example": {
                        "Projects": [
                            {
                                "project_id": "770e8400-e29b-41d4-a716-446655440002",
                                "project_name": "analytics",
                                "tenant_id": "550e8400-e29b-41d4-a716-446655440000",
                            }
                        ],
                        "Count": 1,
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: _TENANT_404,
    },
)
async def list_projects(request: Request, tenant_name: str):
    """List all active projects belonging to a tenant.

    Retrieves the current SCD Type 2 rows from
    ``deltashare.projects`` that are linked to the specified tenant.
    Projects organize share packs and approval workflows under a
    business line.

    **Example success response (200):**

    .. code-block:: json

        {
            "Projects": [
                {
                    "project_id": "770e8400-e29b-41d4-a716-446655440002",
                    "project_name": "analytics",
                    "tenant_id": "550e8400-e29b-41d4-a716-446655440000",
                    "client": "ACME Corp",
                    "approver": ["approver1@jll.com"],
                    "configurator": ["config1@jll.com"],
                    "description": "Analytics data sharing project",
                    "requestor_email": "admin@jll.com"
                },
                {
                    "project_id": "880e8400-e29b-41d4-a716-446655440003",
                    "project_name": "reporting",
                    "tenant_id": "550e8400-e29b-41d4-a716-446655440000",
                    "client": "Beta Inc",
                    "approver": ["approver2@jll.com"],
                    "configurator": ["config2@jll.com"],
                    "description": "Reporting data feeds",
                    "requestor_email": "admin@jll.com"
                }
            ],
            "Count": 2
        }

    **Example error response (404):**

    .. code-block:: json

        {
            "detail": "Tenant not found: nonexistent-tenant"
        }

    Parameters
    ----------
    request : Request
        FastAPI request providing the database pool.
    tenant_name : str
        Path parameter identifying the parent tenant.

    Returns
    -------
    dict
        ``{"Projects": [...], "Count": int}`` where each element is a
        project record dict.

    Raises
    ------
    HTTPException (404)
        When no active tenant matches *tenant_name*.
    """
    from dbrx_api.workflow.db.repository_project import ProjectRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    tenant_repo = TenantRepository(db_pool.pool)
    project_repo = ProjectRepository(db_pool.pool)

    tenant = await tenant_repo.get_by_name(tenant_name)
    if not tenant:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Tenant not found: {tenant_name}")

    tenant_id = UUID(str(tenant["tenant_id"]))
    projects = await project_repo.list_by_tenant(tenant_id)
    return {"Projects": projects, "Count": len(projects)}


@ROUTER_TENANT.get(
    "/tenants/{tenant_name}/projects/{project_name}",
    summary="Get project by name",
    responses={
        status.HTTP_200_OK: {"description": "Project record"},
        status.HTTP_404_NOT_FOUND: _PROJECT_404,
    },
)
async def get_project(request: Request, tenant_name: str, project_name: str):
    """Retrieve a single project by name under a tenant.

    Looks up the current (non-expired) SCD Type 2 row in
    ``deltashare.projects`` matching both the tenant and project name.
    Returns 404 if either the tenant or the project does not exist.

    **Example success response (200):**

    .. code-block:: json

        {
            "project_id": "770e8400-e29b-41d4-a716-446655440002",
            "project_name": "analytics",
            "tenant_id": "550e8400-e29b-41d4-a716-446655440000",
            "client": "ACME Corp",
            "approver": ["approver1@jll.com"],
            "configurator": ["config1@jll.com"],
            "description": "Analytics data sharing project",
            "requestor_email": "admin@jll.com"
        }

    **Example error response (404):**

    .. code-block:: json

        {
            "detail": "Project not found: nonexistent-project"
        }

    Parameters
    ----------
    request : Request
        FastAPI request providing the database pool.
    tenant_name : str
        Path parameter identifying the parent tenant.
    project_name : str
        Path parameter identifying the project to retrieve.

    Returns
    -------
    dict
        The full project record as stored in the database.

    Raises
    ------
    HTTPException (404)
        When the tenant does not exist or when no active project
        matches *project_name* under that tenant.
    """
    from dbrx_api.workflow.db.repository_project import ProjectRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    tenant_repo = TenantRepository(db_pool.pool)
    project_repo = ProjectRepository(db_pool.pool)

    tenant = await tenant_repo.get_by_name(tenant_name)
    if not tenant:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Tenant not found: {tenant_name}")

    tenant_id = UUID(str(tenant["tenant_id"]))
    project = await project_repo.get_by_tenant_and_name(tenant_id, project_name)
    if not project:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Project not found: {project_name}")
    return project


@ROUTER_TENANT.post(
    "/tenants/{tenant_name}/projects",
    status_code=status.HTTP_201_CREATED,
    summary="Create project under tenant",
    responses={
        status.HTTP_201_CREATED: {
            "description": "Created",
            "content": {
                "application/json": {
                    "example": {
                        "Message": "Project created: analytics",
                        "ProjectId": "770e8400-e29b-41d4-a716-446655440002",
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: _TENANT_404,
        status.HTTP_409_CONFLICT: {
            "description": "Duplicate project name",
            "content": {"application/json": {"example": {"detail": "Project already exists: analytics"}}},
        },
    },
)
async def create_project(request: Request, tenant_name: str, body: CreateProjectRequest):
    """Create a new project under a tenant.

    Inserts a new row into ``deltashare.projects`` linked to the
    specified tenant.  A UUID is generated server-side for the
    ``project_id``.  Projects group share packs and approval workflows;
    they can also be auto-created during share pack upload if not
    already present.

    **Example request:**

    .. code-block:: json

        {
            "project_name": "analytics",
            "client": "ACME Corp",
            "approver": ["approver1@jll.com"],
            "configurator": ["config1@jll.com"],
            "description": "Analytics data sharing project",
            "requestor_email": "admin@jll.com"
        }

    **Example success response (201):**

    .. code-block:: json

        {
            "Message": "Project created: analytics",
            "ProjectId": "770e8400-e29b-41d4-a716-446655440002"
        }

    **Example error response (409):**

    .. code-block:: json

        {
            "detail": "Project already exists: analytics"
        }

    Parameters
    ----------
    request : Request
        FastAPI request providing the database pool.
    tenant_name : str
        Path parameter identifying the parent tenant.
    body : CreateProjectRequest
        Project fields including ``project_name``, ``approver``,
        ``configurator``, ``description``, ``client``, and
        ``requestor_email``.

    Returns
    -------
    dict
        ``{"Message": "Project created: ...", "ProjectId": "<uuid>"}``

    Raises
    ------
    HTTPException (404)
        When no active tenant matches *tenant_name*.
    HTTPException (409)
        When a project with the same name already exists under this
        tenant.

    Side Effects
    ------------
    - Inserts a new SCD2 row into ``deltashare.projects``.
    - Logs the creation event at INFO level.
    """
    from dbrx_api.workflow.db.repository_project import ProjectRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    tenant_repo = TenantRepository(db_pool.pool)
    project_repo = ProjectRepository(db_pool.pool)

    tenant = await tenant_repo.get_by_name(tenant_name)
    if not tenant:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Tenant not found: {tenant_name}")

    tenant_id = UUID(str(tenant["tenant_id"]))
    proj_name = body.project_name.strip()

    existing = await project_repo.get_by_tenant_and_name(tenant_id, proj_name)
    if existing:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=f"Project already exists: {proj_name}")

    project_id = uuid4()
    await project_repo.create_project(
        project_id=project_id,
        project_name=proj_name,
        tenant_id=tenant_id,
        approver=body.approver or [],
        configurator=body.configurator or [],
        description=body.description,
        client=body.client,
        requestor_email=body.requestor_email,
        created_by="api",
    )
    logger.info(f"Created project '{proj_name}' for tenant '{tenant_name}'")
    return {"Message": f"Project created: {proj_name}", "ProjectId": str(project_id)}


@ROUTER_TENANT.put(
    "/tenants/{tenant_name}/projects/{project_name}",
    summary="Update project fields",
    responses={
        status.HTTP_200_OK: {
            "description": "Updated",
            "content": {"application/json": {"example": {"Message": "Project updated: analytics"}}},
        },
        status.HTTP_404_NOT_FOUND: _PROJECT_404,
    },
)
async def update_project(request: Request, tenant_name: str, project_name: str, body: UpdateProjectRequest):
    """Update fields on an existing project using SCD Type 2 versioning.

    Expires the current row in ``deltashare.projects`` and creates a
    new version with the updated fields.  Only fields present
    (non-None) in the request body are changed; omitted fields carry
    forward from the previous version.

    Note that ``client`` is immutable after creation when updated
    through the tenant onboarding flow; ``approver`` and
    ``configurator`` follow append-only semantics in that context.

    **Example request:**

    .. code-block:: json

        {
            "approver": ["approver1@jll.com", "approver2@jll.com"],
            "configurator": ["config1@jll.com", "config2@jll.com"],
            "description": "Updated analytics project description"
        }

    **Example success response (200):**

    .. code-block:: json

        {
            "Message": "Project updated: analytics"
        }

    **Example error response (404):**

    .. code-block:: json

        {
            "detail": "Project not found: nonexistent-project"
        }

    Parameters
    ----------
    request : Request
        FastAPI request providing the database pool.
    tenant_name : str
        Path parameter identifying the parent tenant.
    project_name : str
        Path parameter identifying the project to update.
    body : UpdateProjectRequest
        Fields to update on the project record.

    Returns
    -------
    dict
        ``{"Message": "Project updated: ..."}``

    Raises
    ------
    HTTPException (404)
        When the tenant does not exist or when no active project
        matches *project_name* under that tenant.

    Side Effects
    ------------
    - Creates a new SCD2 version in ``deltashare.projects``, expiring
      the previous current row.
    - Logs the update event at INFO level.
    """
    from dbrx_api.workflow.db.repository_project import ProjectRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    tenant_repo = TenantRepository(db_pool.pool)
    project_repo = ProjectRepository(db_pool.pool)

    tenant = await tenant_repo.get_by_name(tenant_name)
    if not tenant:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Tenant not found: {tenant_name}")

    tenant_id = UUID(str(tenant["tenant_id"]))
    project = await project_repo.get_by_tenant_and_name(tenant_id, project_name)
    if not project:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Project not found: {project_name}")

    project_id = UUID(str(project["project_id"]))
    update_fields = {k: v for k, v in body.model_dump(exclude_none=True).items() if k != "updated_by"}
    await project_repo.update_project(
        project_id,
        updated_by="api",
        **update_fields,
    )
    logger.info(f"Updated project '{project_name}' for tenant '{tenant_name}'")
    return {"Message": f"Project updated: {project_name}"}


@ROUTER_TENANT.delete(
    "/tenants/{tenant_name}/projects/{project_name}",
    summary="Soft-delete project",
    responses={
        status.HTTP_200_OK: {
            "description": "Marked deleted",
            "content": {"application/json": {"example": {"Message": "Project deleted: analytics"}}},
        },
        status.HTTP_404_NOT_FOUND: _PROJECT_404,
    },
)
async def delete_project(request: Request, tenant_name: str, project_name: str):
    """Soft-delete a project by expiring its current SCD Type 2 row.

    Marks the project as deleted by setting the ``valid_to`` timestamp
    on the current row in ``deltashare.projects``.  Historical versions
    are preserved for audit purposes -- no physical deletion occurs.

    **Example success response (200):**

    .. code-block:: json

        {
            "Message": "Project deleted: analytics"
        }

    **Example error response (404):**

    .. code-block:: json

        {
            "detail": "Project not found: nonexistent-project"
        }

    Parameters
    ----------
    request : Request
        FastAPI request providing the database pool.
    tenant_name : str
        Path parameter identifying the parent tenant.
    project_name : str
        Path parameter identifying the project to delete.

    Returns
    -------
    dict
        ``{"Message": "Project deleted: ..."}``

    Raises
    ------
    HTTPException (404)
        When the tenant does not exist or when no active project
        matches *project_name* under that tenant.

    Side Effects
    ------------
    - Expires the current SCD2 row in ``deltashare.projects`` with
      ``deleted_by='api'`` and a deletion reason.
    - Logs the soft-delete event at INFO level.
    """
    from dbrx_api.workflow.db.repository_project import ProjectRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    tenant_repo = TenantRepository(db_pool.pool)
    project_repo = ProjectRepository(db_pool.pool)

    tenant = await tenant_repo.get_by_name(tenant_name)
    if not tenant:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Tenant not found: {tenant_name}")

    tenant_id = UUID(str(tenant["tenant_id"]))
    project = await project_repo.get_by_tenant_and_name(tenant_id, project_name)
    if not project:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Project not found: {project_name}")

    project_id = UUID(str(project["project_id"]))
    await project_repo.soft_delete(
        project_id, deleted_by="api", deletion_reason=f"Project '{project_name}' deleted via API"
    )
    logger.info(f"Soft-deleted project '{project_name}' for tenant '{tenant_name}'")
    return {"Message": f"Project deleted: {project_name}"}
