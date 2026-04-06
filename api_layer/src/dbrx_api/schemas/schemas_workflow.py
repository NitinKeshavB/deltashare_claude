"""
Workflow API Response Schemas

Response models for workflow API endpoints (PascalCase fields per existing pattern).
"""

from datetime import datetime
from typing import List
from typing import Optional

from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import Field

# ════════════════════════════════════════════════════════════════════════════
# Share Pack Schemas
# ════════════════════════════════════════════════════════════════════════════


class SharePackUploadResponse(BaseModel):
    """Response after share pack upload."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "Message": "Share pack uploaded and queued for provisioning",
                "SharePackId": "sp-a1b2c3d4-5678-9012-ef34-567890abcdef",
                "SharePackName": "acme_corp_q1_data_share",
                "Status": "IN_PROGRESS",
                "ValidationErrors": [],
                "ValidationWarnings": ["Recipient 'acme_external' IP list is empty; access will be unrestricted"],
            }
        }
    )

    Message: str
    SharePackId: str
    SharePackName: str
    Status: str  # IN_PROGRESS, VALIDATION_FAILED, etc.
    ValidationErrors: List[str] = Field(default_factory=list)
    ValidationWarnings: List[str] = Field(default_factory=list)


class SharePackStatusResponse(BaseModel):
    """Share pack status details."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "SharePackId": "sp-a1b2c3d4-5678-9012-ef34-567890abcdef",
                "SharePackName": "acme_corp_q1_data_share",
                "Status": "COMPLETED",
                "Strategy": "NEW",
                "ProvisioningStatus": "All recipients, shares, and pipelines provisioned successfully",
                "ErrorMessage": "",
                "RequestedBy": "john.doe@jll.com",
                "CreatedAt": "2026-03-15T10:30:00Z",
                "LastUpdated": "2026-03-15T10:35:42Z",
            }
        }
    )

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

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "Version": 1,
                "Status": "COMPLETED",
                "EffectiveFrom": "2026-03-15T10:30:00Z",
                "EffectiveTo": "9999-12-31T23:59:59Z",
                "ChangedBy": "john.doe@jll.com",
                "ChangeReason": "Initial provisioning",
            }
        }
    )

    Version: int
    Status: str
    EffectiveFrom: datetime
    EffectiveTo: datetime
    ChangedBy: str
    ChangeReason: str


class SharePackHistoryResponse(BaseModel):
    """Share pack version history."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "Message": "Found 2 versions for share pack",
                "SharePackId": "sp-a1b2c3d4-5678-9012-ef34-567890abcdef",
                "SharePackName": "acme_corp_q1_data_share",
                "History": [
                    {
                        "Version": 1,
                        "Status": "COMPLETED",
                        "EffectiveFrom": "2026-03-15T10:30:00Z",
                        "EffectiveTo": "2026-03-20T14:00:00Z",
                        "ChangedBy": "john.doe@jll.com",
                        "ChangeReason": "Initial provisioning",
                    },
                    {
                        "Version": 2,
                        "Status": "COMPLETED",
                        "EffectiveFrom": "2026-03-20T14:00:00Z",
                        "EffectiveTo": "9999-12-31T23:59:59Z",
                        "ChangedBy": "jane.smith@jll.com",
                        "ChangeReason": "Added new recipient and pipeline",
                    },
                ],
            }
        }
    )

    Message: str
    SharePackId: str
    SharePackName: str
    History: List[SharePackHistoryItem]


class SharePackListResponse(BaseModel):
    """List of share packs."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "Message": "Found 2 share packs",
                "Count": 2,
                "SharePacks": [
                    {
                        "SharePackId": "sp-a1b2c3d4-5678-9012-ef34-567890abcdef",
                        "SharePackName": "acme_corp_q1_data_share",
                        "Status": "COMPLETED",
                        "Strategy": "NEW",
                        "ProvisioningStatus": "All resources provisioned successfully",
                        "ErrorMessage": "",
                        "RequestedBy": "john.doe@jll.com",
                        "CreatedAt": "2026-03-15T10:30:00Z",
                        "LastUpdated": "2026-03-15T10:35:42Z",
                    },
                    {
                        "SharePackId": "sp-e5f6a7b8-1234-5678-cd90-abcdef012345",
                        "SharePackName": "globex_emea_share",
                        "Status": "IN_PROGRESS",
                        "Strategy": "UPDATE",
                        "ProvisioningStatus": "Step 3/5: Provisioning pipelines",
                        "ErrorMessage": "",
                        "RequestedBy": "jane.smith@jll.com",
                        "CreatedAt": "2026-03-20T14:00:00Z",
                        "LastUpdated": "2026-03-20T14:02:15Z",
                    },
                ],
            }
        }
    )

    Message: str
    Count: int
    SharePacks: List[SharePackStatusResponse]


# ════════════════════════════════════════════════════════════════════════════
# Tenant Schemas
# ════════════════════════════════════════════════════════════════════════════


class CreateTenantRequest(BaseModel):
    """Request body for creating a new tenant."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "tenant_name": "Acme Corporation",
                "short_name": "ACME",
                "requestor_email": "john.doe@jll.com",
                "executive_team": ["vp.data@acme.com", "cto@acme.com"],
                "configurator_team": ["data-eng-team@jll.com", "jane.smith@jll.com"],
                "source_workspace_urls": ["https://adb-1234567890123456.7.azuredatabricks.net"],
                "source_workspace_ids": ["1234567890123456"],
            }
        }
    )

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

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "short_name": "ACME-US",
                "requestor_email": "new.owner@jll.com",
                "executive_team": ["new.vp@acme.com"],
                "configurator_team": ["updated-team@jll.com"],
                "source_workspace_urls": ["https://adb-9876543210987654.3.azuredatabricks.net"],
                "source_workspace_ids": ["9876543210987654"],
            }
        }
    )

    short_name: Optional[str] = Field(None, description="Short abbreviation for the tenant")
    requestor_email: Optional[str] = Field(None, description="Email of the requestor")
    executive_team: Optional[List[str]] = Field(None, description="List of executive team emails")
    configurator_team: Optional[List[str]] = Field(None, description="List of configurator team emails or AD groups")
    source_workspace_urls: Optional[List[str]] = Field(None, description="List of source Databricks workspace URLs")
    source_workspace_ids: Optional[List[str]] = Field(None, description="List of source workspace IDs")


class CreateTenantRegionRequest(BaseModel):
    """Request body for creating a tenant region mapping."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "region": "AM",
                "workspace_url": "https://adb-1234567890123456.7.azuredatabricks.net",
            }
        }
    )

    region: str = Field(..., description="Region code: 'AM' or 'EMEA'")
    workspace_url: str = Field(..., description="Databricks workspace URL (must be HTTPS)")


class UpdateTenantRegionRequest(BaseModel):
    """Request body for updating a tenant region's workspace URL."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "workspace_url": "https://adb-9876543210987654.3.azuredatabricks.net",
            }
        }
    )

    workspace_url: str = Field(..., description="New Databricks workspace URL (must be HTTPS)")


class CreateProjectRequest(BaseModel):
    """Request body for creating a project under a tenant."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "project_name": "Q1 Financial Reporting",
                "description": "Quarterly financial data share for Acme Corp analytics team",
                "client": "Acme Corporation",
                "requestor_email": "john.doe@jll.com",
                "approver": ["manager@jll.com", "director@jll.com"],
                "configurator": ["data.engineer@jll.com"],
            }
        }
    )

    project_name: str = Field(..., min_length=1, description="Name of the project")
    description: Optional[str] = Field(None, description="Project description")
    client: Optional[str] = Field(None, description="Client name (immutable after creation)")
    requestor_email: Optional[str] = Field(None, description="Email of the requestor")
    approver: Optional[List[str]] = Field(default_factory=list, description="List of approver emails")
    configurator: Optional[List[str]] = Field(default_factory=list, description="List of configurator emails")


class UpdateProjectRequest(BaseModel):
    """Request body for updating a project."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "description": "Updated project scope to include EMEA regions",
                "requestor_email": "new.lead@jll.com",
                "approver": ["senior.manager@jll.com"],
                "configurator": ["data.engineer@jll.com", "devops@jll.com"],
            }
        }
    )

    description: Optional[str] = Field(None, description="Project description")
    requestor_email: Optional[str] = Field(None, description="Email of the requestor")
    approver: Optional[List[str]] = Field(None, description="List of approver emails")
    configurator: Optional[List[str]] = Field(None, description="List of configurator emails")


class TenantResponse(BaseModel):
    """Tenant details."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "TenantId": "tn-f47ac10b-58cc-4372-a567-0e02b2c3d479",
                "BusinessLineName": "Acme Corporation",
                "ShortName": "ACME",
                "ExecutiveTeam": ["vp.data@acme.com", "cto@acme.com"],
                "ConfiguratorAdGroup": ["data-eng-team@jll.com"],
                "Owner": "john.doe@jll.com",
                "ContactEmail": "deltashare-support@jll.com",
            }
        }
    )

    TenantId: str
    BusinessLineName: str
    ShortName: Optional[str]
    ExecutiveTeam: List[str]
    ConfiguratorAdGroup: List[str]
    Owner: Optional[str]
    ContactEmail: Optional[str]


class TenantListResponse(BaseModel):
    """List of tenants."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "Message": "Found 2 tenants",
                "Count": 2,
                "Tenants": [
                    {
                        "TenantId": "tn-f47ac10b-58cc-4372-a567-0e02b2c3d479",
                        "BusinessLineName": "Acme Corporation",
                        "ShortName": "ACME",
                        "ExecutiveTeam": ["vp.data@acme.com"],
                        "ConfiguratorAdGroup": ["data-eng-team@jll.com"],
                        "Owner": "john.doe@jll.com",
                        "ContactEmail": "deltashare-support@jll.com",
                    },
                    {
                        "TenantId": "tn-b2c3d479-1234-5678-abcd-ef0123456789",
                        "BusinessLineName": "Globex Industries",
                        "ShortName": "GLX",
                        "ExecutiveTeam": ["ceo@globex.com"],
                        "ConfiguratorAdGroup": ["globex-admins@jll.com"],
                        "Owner": "jane.smith@jll.com",
                        "ContactEmail": None,
                    },
                ],
            }
        }
    )

    Message: str
    Count: int
    Tenants: List[TenantResponse]


# ════════════════════════════════════════════════════════════════════════════
# Health Check Schema
# ════════════════════════════════════════════════════════════════════════════


class WorkflowHealthResponse(BaseModel):
    """Workflow system health check."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "Message": "Workflow system is healthy",
                "DatabaseConnected": True,
                "QueueConnected": True,
                "TablesCount": 18,
                "QueueMessageCount": 3,
            }
        }
    )

    Message: str
    DatabaseConnected: bool
    QueueConnected: bool
    TablesCount: int
    QueueMessageCount: int = Field(
        0,
        description="Approximate queue depth when QueueConnected is true; 0 if unavailable.",
    )


class EmailDiagnosticsResponse(BaseModel):
    """Read-only workflow email / notification configuration (no secrets)."""

    Message: str = Field(default="Email diagnostics", description="Summary label for the payload.")
    NotificationsEnabledEffective: bool
    EnableNotificationsEnvUpperSet: bool
    EnableNotificationsEnvLowerSet: bool
    EnableNotificationsEnvAppsettingSet: bool = Field(
        default=False,
        description="True when APPSETTING_ENABLE_NOTIFICATIONS is present in the process environment.",
    )
    EnableNotificationsEnvRaw: Optional[str] = None
    EnableNotificationsEnvEffective: bool
    EnableNotificationsFromSettings: Optional[bool] = None
    SettingsLoadError: Optional[str] = None
    SendgridKeyEnvUpperSet: bool
    SendgridKeyEnvLowerSet: bool
    SendgridKeyEnvAppsettingSet: bool = Field(
        default=False,
        description="True when APPSETTING_SENDGRID_API_KEY is present in the process environment.",
    )
    SendgridKeySettingsConfigured: bool
    SendgridConfiguredEffective: bool
    NotificationFromEmailResolved: str
    QueueClientConfigured: bool
    QueueApproximateMessageCount: int = 0
    WorkflowEnabled: bool
    DomainDbConfigured: bool
    EmailTestEndpointAllowed: bool


class EmailTestRequest(BaseModel):
    """Body for POST /workflow/email/test."""

    ToEmail: str = Field(..., min_length=3, description="Recipient address for the probe email.")


class EmailTestResponse(BaseModel):
    """Result of POST /workflow/email/test."""

    Sent: bool
    Message: str
