"""
Tenant Management API Routes

CRUD endpoints for tenants, tenant regions, and projects.
"""

from uuid import UUID
from uuid import uuid4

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
from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)

ROUTER_TENANT = APIRouter(tags=["Tenants"])


@ROUTER_TENANT.get("/tenants")
async def list_tenants(request: Request):
    """List all active tenants."""
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    repo = TenantRepository(db_pool.pool)
    tenants = await repo.list_all()
    return {"Tenants": tenants, "Count": len(tenants)}


@ROUTER_TENANT.get("/tenants/{tenant_name}")
async def get_tenant(request: Request, tenant_name: str):
    """Get tenant by name."""
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    db_pool = request.app.state.domain_db_pool
    repo = TenantRepository(db_pool.pool)
    tenant = await repo.get_by_name(tenant_name)
    if not tenant:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Tenant not found: {tenant_name}")
    return tenant


@ROUTER_TENANT.post("/tenants", status_code=status.HTTP_201_CREATED)
async def create_tenant(request: Request, body: CreateTenantRequest):
    """Create a new tenant."""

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


@ROUTER_TENANT.put("/tenants/{tenant_name}")
async def update_tenant(request: Request, tenant_name: str, body: UpdateTenantRequest):
    """Update an existing tenant's fields."""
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


@ROUTER_TENANT.delete("/tenants/{tenant_name}")
async def delete_tenant(request: Request, tenant_name: str):
    """Soft-delete a tenant."""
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


@ROUTER_TENANT.get("/tenants/{tenant_name}/regions")
async def list_tenant_regions(request: Request, tenant_name: str):
    """List all regions for a tenant."""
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


@ROUTER_TENANT.post("/tenants/{tenant_name}/regions", status_code=status.HTTP_201_CREATED)
async def create_tenant_region(request: Request, tenant_name: str, body: CreateTenantRegionRequest):
    """Add a region mapping (workspace_url) to a tenant."""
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


@ROUTER_TENANT.put("/tenants/{tenant_name}/regions/{region}")
async def update_tenant_region(request: Request, tenant_name: str, region: str, body: UpdateTenantRegionRequest):
    """Update a region's workspace_url."""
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


@ROUTER_TENANT.delete("/tenants/{tenant_name}/regions/{region}")
async def delete_tenant_region(request: Request, tenant_name: str, region: str):
    """Soft-delete a region mapping."""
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


@ROUTER_TENANT.get("/tenants/{tenant_name}/projects")
async def list_projects(request: Request, tenant_name: str):
    """List all projects for a tenant."""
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


@ROUTER_TENANT.get("/tenants/{tenant_name}/projects/{project_name}")
async def get_project(request: Request, tenant_name: str, project_name: str):
    """Get a project by tenant and project name."""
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


@ROUTER_TENANT.post("/tenants/{tenant_name}/projects", status_code=status.HTTP_201_CREATED)
async def create_project(request: Request, tenant_name: str, body: CreateProjectRequest):
    """Create a new project under a tenant."""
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


@ROUTER_TENANT.put("/tenants/{tenant_name}/projects/{project_name}")
async def update_project(request: Request, tenant_name: str, project_name: str, body: UpdateProjectRequest):
    """Update a project's fields."""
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


@ROUTER_TENANT.delete("/tenants/{tenant_name}/projects/{project_name}")
async def delete_project(request: Request, tenant_name: str, project_name: str):
    """Soft-delete a project."""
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
