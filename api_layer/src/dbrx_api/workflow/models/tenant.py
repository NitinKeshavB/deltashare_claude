"""
Tenant and Tenant Region Models

Database models for tenants (business lines) and their regional workspaces.
"""

from datetime import datetime
from typing import List
from typing import Optional
from uuid import UUID

from pydantic import BaseModel
from pydantic import Field


class Tenant(BaseModel):
    """Tenant database model."""

    record_id: UUID
    tenant_id: UUID
    tenant_name: str
    short_name: Optional[str] = None
    executive_team: List[str] = Field(default_factory=list)  # From JSONB
    configurator_team: List[str] = Field(default_factory=list)  # From JSONB
    requestor_email: Optional[str] = None
    source_workspace_urls: List[str] = Field(default_factory=list)  # From JSONB
    source_workspace_ids: List[str] = Field(default_factory=list)  # Auto-extracted from URLs

    # SCD2 columns
    is_deleted: bool = False
    effective_from: datetime
    effective_to: datetime
    is_current: bool
    version: int
    created_by: str
    change_reason: str = ""

    class Config:
        from_attributes = True


class TenantRegion(BaseModel):
    """Tenant Region (workspace URL mapping) database model."""

    record_id: UUID
    tenant_region_id: UUID
    tenant_id: UUID
    region: str  # AM or EMEA
    workspace_url: str

    # SCD2 columns
    is_deleted: bool = False
    effective_from: datetime
    effective_to: datetime
    is_current: bool
    version: int
    created_by: str
    change_reason: str = ""

    class Config:
        from_attributes = True
