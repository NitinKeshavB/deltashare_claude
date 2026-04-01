"""
Workflow API Response Schemas

Response models for workflow API endpoints (PascalCase fields per existing pattern).
"""

from datetime import datetime
from typing import List
from typing import Optional

from pydantic import BaseModel
from pydantic import Field

# ════════════════════════════════════════════════════════════════════════════
# Share Pack Schemas
# ════════════════════════════════════════════════════════════════════════════


class SharePackUploadResponse(BaseModel):
    """Response after share pack upload."""

    Message: str
    SharePackId: str
    SharePackName: str
    Status: str  # IN_PROGRESS, VALIDATION_FAILED, etc.
    ValidationErrors: List[str] = Field(default_factory=list)
    ValidationWarnings: List[str] = Field(default_factory=list)


class SharePackStatusResponse(BaseModel):
    """Share pack status details."""

    SharePackId: str
    SharePackName: str
    Status: str  # IN_PROGRESS, COMPLETED, FAILED
    Strategy: str  # NEW, UPDATE
    ProvisioningStatus: str
    ErrorMessage: str
    RequestedBy: str
    CreatedAt: datetime
    LastUpdated: datetime


class SharePackHistoryItem(BaseModel):
    """Single version from share pack history."""

    Version: int
    Status: str
    EffectiveFrom: datetime
    EffectiveTo: datetime
    ChangedBy: str
    ChangeReason: str


class SharePackHistoryResponse(BaseModel):
    """Share pack version history."""

    Message: str
    SharePackId: str
    SharePackName: str
    History: List[SharePackHistoryItem]


class SharePackListResponse(BaseModel):
    """List of share packs."""

    Message: str
    Count: int
    SharePacks: List[SharePackStatusResponse]


# ════════════════════════════════════════════════════════════════════════════
# Tenant Schemas
# ════════════════════════════════════════════════════════════════════════════


class CreateTenantRequest(BaseModel):
    """Request body for creating a new tenant."""

    tenant_name: str = Field(..., min_length=1, description="Name of the tenant / business line")
    short_name: Optional[str] = Field(None, description="Short abbreviation for the tenant")
    requestor_email: Optional[str] = Field(None, description="Email of the person requesting tenant creation")
    executive_team: Optional[List[str]] = Field(default_factory=list, description="List of executive team emails")
    configurator_team: Optional[List[str]] = Field(
        default_factory=list, description="List of configurator team emails or AD groups"
    )
    source_workspace_urls: Optional[List[str]] = Field(
        default_factory=list, description="List of source Databricks workspace URLs"
    )
    source_workspace_ids: Optional[List[str]] = Field(
        default_factory=list,
        description="List of source workspace IDs (auto-extracted from URLs if not provided)",
    )


class UpdateTenantRequest(BaseModel):
    """Request body for updating a tenant."""

    short_name: Optional[str] = Field(None, description="Short abbreviation for the tenant")
    requestor_email: Optional[str] = Field(None, description="Email of the requestor")
    executive_team: Optional[List[str]] = Field(None, description="List of executive team emails")
    configurator_team: Optional[List[str]] = Field(None, description="List of configurator team emails or AD groups")
    source_workspace_urls: Optional[List[str]] = Field(None, description="List of source Databricks workspace URLs")
    source_workspace_ids: Optional[List[str]] = Field(None, description="List of source workspace IDs")


class CreateTenantRegionRequest(BaseModel):
    """Request body for creating a tenant region mapping."""

    region: str = Field(..., description="Region code: 'AM' or 'EMEA'")
    workspace_url: str = Field(..., description="Databricks workspace URL (must be HTTPS)")


class UpdateTenantRegionRequest(BaseModel):
    """Request body for updating a tenant region's workspace URL."""

    workspace_url: str = Field(..., description="New Databricks workspace URL (must be HTTPS)")


class CreateProjectRequest(BaseModel):
    """Request body for creating a project under a tenant."""

    project_name: str = Field(..., min_length=1, description="Name of the project")
    description: Optional[str] = Field(None, description="Project description")
    client: Optional[str] = Field(None, description="Client name (immutable after creation)")
    requestor_email: Optional[str] = Field(None, description="Email of the requestor")
    approver: Optional[List[str]] = Field(default_factory=list, description="List of approver emails")
    configurator: Optional[List[str]] = Field(default_factory=list, description="List of configurator emails")


class UpdateProjectRequest(BaseModel):
    """Request body for updating a project."""

    description: Optional[str] = Field(None, description="Project description")
    requestor_email: Optional[str] = Field(None, description="Email of the requestor")
    approver: Optional[List[str]] = Field(None, description="List of approver emails")
    configurator: Optional[List[str]] = Field(None, description="List of configurator emails")


class TenantResponse(BaseModel):
    """Tenant details."""

    TenantId: str
    BusinessLineName: str
    ShortName: Optional[str]
    ExecutiveTeam: List[str]
    ConfiguratorAdGroup: List[str]
    Owner: Optional[str]
    ContactEmail: Optional[str]


class TenantListResponse(BaseModel):
    """List of tenants."""

    Message: str
    Count: int
    Tenants: List[TenantResponse]


# ════════════════════════════════════════════════════════════════════════════
# Health Check Schema
# ════════════════════════════════════════════════════════════════════════════


class WorkflowHealthResponse(BaseModel):
    """Workflow system health check."""

    Message: str
    DatabaseConnected: bool
    QueueConnected: bool
    TablesCount: int
    QueueMessageCount: int = Field(
        0,
        description="Approximate queue depth when QueueConnected is true; 0 if unavailable.",
    )
