"""
Tenant Repository

Repository for tenant (business line) CRUD operations with SCD Type 2 tracking.
"""

from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from uuid import UUID
from uuid import uuid4

import asyncpg
from dbrx_api.monitoring.structured_log import get_module_logger
from dbrx_api.workflow.db.repository_base import BaseRepository
from dbrx_api.workflow.db.scd2 import _normalize_row

logger = get_module_logger(__name__)


def _ensure_list(val):
    """Normalize to list: None→[], list pass-through, JSON string→parsed list."""
    import json

    if val is None:
        return []
    if isinstance(val, list):
        return val
    if isinstance(val, str):
        try:
            parsed = json.loads(val)
            return parsed if isinstance(parsed, list) else []
        except (json.JSONDecodeError, TypeError, ValueError):
            return []
    return []


class TenantRepository(BaseRepository):
    """Tenant repository with domain-specific queries."""

    def __init__(self, pool: asyncpg.Pool):
        super().__init__(pool, "tenants", "tenant_id")

    @staticmethod
    def _extract_workspace_ids_from_urls(urls: List[str]) -> List[str]:
        """Extract numeric workspace IDs from Databricks workspace URLs.

        E.g., 'https://adb-3328600036097005.5.azuredatabricks.net' → '3328600036097005'
        """
        import re

        ids = []
        for url in urls:
            match = re.search(r"adb-(\d+)", url)
            if match:
                ids.append(match.group(1))
        return ids

    async def create_tenant(
        self,
        tenant_id: UUID,
        tenant_name: str,
        short_name: Optional[str] = None,
        executive_team: Optional[List[str]] = None,
        configurator_team: Optional[List[str]] = None,
        requestor_email: Optional[str] = None,
        source_workspace_urls: Optional[List[str]] = None,
        source_workspace_ids: Optional[List[str]] = None,
        created_by: str = "workflow_system",
    ) -> UUID:
        """Create a new tenant. Auto-extracts workspace IDs from URLs."""
        _urls = source_workspace_urls or []
        _ids = source_workspace_ids or self._extract_workspace_ids_from_urls(_urls)

        fields = {
            "tenant_name": tenant_name,
            "short_name": short_name,
            "executive_team": executive_team or [],
            "configurator_team": configurator_team or [],
            "requestor_email": requestor_email,
            "source_workspace_urls": _urls,
            "source_workspace_ids": _ids,
            "is_deleted": False,
        }

        return await self.create_or_update(tenant_id, fields, created_by, "Initial creation")

    async def update_tenant(
        self,
        tenant_id: UUID,
        updated_by: str = "workflow_system",
        **kwargs,
    ) -> UUID:
        """Update an existing tenant's mutable fields.

        Only provided (non-None) kwargs are updated; others are carried forward.

        Returns:
            record_id (UUID) of new version
        """
        current = await self.get_current(tenant_id)
        if not current:
            raise ValueError(f"Tenant {tenant_id} not found")

        fields = {
            "tenant_name": kwargs.get("tenant_name") or current.get("tenant_name", ""),
            "short_name": kwargs.get("short_name") or current.get("short_name"),
            "executive_team": _ensure_list(kwargs["executive_team"])
            if "executive_team" in kwargs
            else _ensure_list(current.get("executive_team")),
            "configurator_team": _ensure_list(kwargs["configurator_team"])
            if "configurator_team" in kwargs
            else _ensure_list(current.get("configurator_team")),
            "requestor_email": kwargs.get("requestor_email") or current.get("requestor_email"),
            "source_workspace_urls": _ensure_list(kwargs["source_workspace_urls"])
            if "source_workspace_urls" in kwargs
            else _ensure_list(current.get("source_workspace_urls")),
            "source_workspace_ids": _ensure_list(
                kwargs.get("source_workspace_ids")
                or self._extract_workspace_ids_from_urls(kwargs["source_workspace_urls"])
            )
            if "source_workspace_urls" in kwargs
            else (
                _ensure_list(kwargs["source_workspace_ids"])
                if "source_workspace_ids" in kwargs
                else _ensure_list(current.get("source_workspace_ids"))
            ),
            "tenant_pack_id": kwargs.get("tenant_pack_id") or current.get("tenant_pack_id"),
            "is_deleted": False,
        }

        return await self.create_or_update(tenant_id, fields, updated_by, kwargs.get("change_reason", "Updated"))

    async def get_by_name(
        self,
        tenant_name: str,
    ) -> Optional[Dict[str, Any]]:
        """
        Get tenant by name.

        Args:
            tenant_name: Tenant name

        Returns:
            Tenant dict or None if not found
        """
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE LOWER(tenant_name) = LOWER($1) AND is_current = true AND is_deleted = false
                """,
                tenant_name,
            )
            return _normalize_row(dict(row)) if row else None

    async def get_by_name_locked(
        self,
        conn,
        tenant_name: str,
    ) -> Optional[Dict[str, Any]]:
        """Get tenant by name with FOR UPDATE row lock.

        Must be called within an active transaction. The lock is held
        until the transaction commits/rolls back, preventing concurrent
        read-modify-write races on the same tenant.
        """
        row = await conn.fetchrow(
            f"""
            SELECT * FROM deltashare.{self.table}
            WHERE LOWER(tenant_name) = LOWER($1) AND is_current = true AND is_deleted = false
            FOR UPDATE
            """,
            tenant_name,
        )
        return _normalize_row(dict(row)) if row else None

    async def get_or_create_by_name(
        self,
        tenant_name: str,
        created_by: str = "workflow_system",
        **kwargs,
    ) -> Dict[str, Any]:
        """
        Get tenant by name, or create if doesn't exist.

        Args:
            tenant_name: Tenant name
            created_by: Who is creating (if needed)
            **kwargs: Additional fields for creation (short_name, executive_team, etc.)

        Returns:
            Tenant dict
        """
        tenant = await self.get_by_name(tenant_name)
        if tenant:
            return tenant

        # Check for soft-deleted tenant with same name — reuse tenant_id
        async with self.pool.acquire() as conn:
            deleted_row = await conn.fetchrow(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE LOWER(tenant_name) = LOWER($1) AND is_current = true AND is_deleted = true
                """,
                tenant_name,
            )

        if deleted_row:
            # Reuse the existing tenant_id — un-delete by creating new active version
            tenant_id = UUID(str(deleted_row["tenant_id"]))
            logger.info(f"Reusing soft-deleted tenant_id {tenant_id} for '{tenant_name}'")
        else:
            tenant_id = uuid4()

        await self.create_tenant(
            tenant_id,
            tenant_name,
            created_by=created_by,
            **kwargs,
        )

        # Return newly created tenant
        return await self.get_current(tenant_id)

    async def list_all(self) -> List[Dict[str, Any]]:
        """List all active (non-deleted) tenants."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE is_current = true AND is_deleted = false
                ORDER BY tenant_name
                """
            )
            return [_normalize_row(dict(row)) for row in rows]


class TenantRegionRepository(BaseRepository):
    """Tenant region repository (workspace URL mappings)."""

    def __init__(self, pool: asyncpg.Pool):
        super().__init__(pool, "tenant_regions", "tenant_region_id")

    async def create_tenant_region(
        self,
        tenant_region_id: UUID,
        tenant_id: UUID,
        region: str,
        workspace_url: str,
        created_by: str = "workflow_system",
    ) -> UUID:
        """
        Create a new tenant region mapping.

        Args:
            tenant_region_id: Unique identifier
            tenant_id: Parent tenant ID
            region: Region code (AM, EMEA)
            workspace_url: Databricks workspace URL
            created_by: Who is creating this mapping

        Returns:
            record_id (UUID) of created version
        """
        fields = {
            "tenant_id": tenant_id,
            "region": region.upper(),
            "workspace_url": workspace_url,
            "is_deleted": False,
        }

        return await self.create_or_update(tenant_region_id, fields, created_by, "Initial creation")

    async def get_by_tenant_and_region(
        self,
        tenant_id: UUID,
        region: str,
    ) -> Optional[Dict[str, Any]]:
        """
        Get tenant region by tenant ID and region.

        Args:
            tenant_id: Tenant ID
            region: Region code (AM, EMEA)

        Returns:
            Tenant region dict or None if not found
        """
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE tenant_id = $1 AND region = $2 AND is_current = true AND is_deleted = false
                """,
                tenant_id,
                region.upper(),
            )
            return _normalize_row(dict(row)) if row else None

    async def list_by_tenant(
        self,
        tenant_id: UUID,
    ) -> List[Dict[str, Any]]:
        """
        Get all regions for a tenant.

        Args:
            tenant_id: Tenant ID

        Returns:
            List of tenant region dicts
        """
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE tenant_id = $1 AND is_current = true AND is_deleted = false
                ORDER BY region
                """,
                tenant_id,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def get_tenant_by_workspace_url(self, workspace_url: str) -> Optional[Dict[str, Any]]:
        """Look up tenant by workspace URL via tenant_regions.

        Args:
            workspace_url: Databricks workspace URL (trailing slash insensitive)

        Returns:
            Tenant dict or None if no tenant owns this workspace URL.
        """
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT t.* FROM deltashare.tenants t
                JOIN deltashare.tenant_regions tr ON tr.tenant_id = t.tenant_id
                  AND tr.is_current = true AND tr.is_deleted = false
                WHERE LOWER(RTRIM(tr.workspace_url, '/')) = LOWER(RTRIM($1, '/'))
                  AND t.is_current = true AND t.is_deleted = false
                LIMIT 1
                """,
                workspace_url.strip().rstrip("/"),
            )
            return _normalize_row(dict(row)) if row else None
