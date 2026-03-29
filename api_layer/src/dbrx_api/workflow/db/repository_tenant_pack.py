"""
Tenant Pack Repository.

Repository for tenant onboarding pack tracking with SCD Type 2.
"""

from typing import Optional
from uuid import UUID

import asyncpg
from dbrx_api.workflow.db.repository_base import BaseRepository
from dbrx_api.workflow.db.scd2 import _normalize_row


class TenantPackRepository(BaseRepository):
    """Tenant pack repository — tracks tenant onboarding uploads."""

    def __init__(self, pool: asyncpg.Pool):
        super().__init__(pool, "tenant_packs", "tenant_pack_id")

    async def create_from_config(
        self,
        tenant_pack_id: UUID,
        requested_by: str,
        config: dict,
        file_format: str = "yaml",
        original_filename: Optional[str] = None,
        created_by: str = "workflow_system",
    ) -> UUID:
        """Create a new tenant pack record (IN_PROGRESS)."""
        fields = {
            "requested_by": requested_by,
            "tenant_pack_status": "IN_PROGRESS",
            "config": config,  # JSONB — codec encoder uses default=str
            "file_format": file_format,
            "original_filename": original_filename,
            "is_deleted": False,
        }
        return await self.create_or_update(tenant_pack_id, fields, created_by, "Tenant pack uploaded")

    async def update_status(
        self,
        tenant_pack_id: UUID,
        status: str,
        tenant_id: Optional[UUID] = None,
        regions_created: int = 0,
        projects_created: int = 0,
        projects_updated: int = 0,
        error_message: str = "",
        updated_by: str = "workflow_system",
    ) -> UUID:
        """Update tenant pack status after processing."""
        current = await self.get_current(tenant_pack_id)
        if not current:
            raise ValueError(f"TenantPack {tenant_pack_id} not found")

        fields = {
            k: v
            for k, v in current.items()
            if k
            not in (
                "record_id",
                "tenant_pack_id",
                "effective_from",
                "effective_to",
                "is_current",
                "version",
                "created_by",
                "change_reason",
            )
        }
        fields["tenant_pack_status"] = status
        fields["error_message"] = error_message
        fields["regions_created"] = regions_created
        fields["projects_created"] = projects_created
        fields["projects_updated"] = projects_updated
        if tenant_id:
            fields["tenant_id"] = tenant_id

        return await self.create_or_update(tenant_pack_id, fields, updated_by, f"Status updated to {status}")

    async def patch_email_outcome(
        self,
        tenant_pack_id: UUID,
        email_notes: str,
        updated_by: str = "email_notifier",
    ) -> UUID:
        """Patch email delivery notes without overwriting counts, status, or tenant_id."""
        current = await self.get_current(tenant_pack_id)
        if not current:
            return None
        fields = {
            k: v
            for k, v in current.items()
            if k
            not in (
                "record_id",
                "tenant_pack_id",
                "effective_from",
                "effective_to",
                "is_current",
                "version",
                "created_by",
                "change_reason",
            )
        }
        fields["error_message"] = str(email_notes) if email_notes else ""
        return await self.create_or_update(
            tenant_pack_id, fields, updated_by, f"Email outcome: {str(email_notes)[:80]}"
        )

    async def get_by_tenant(self, tenant_id: UUID) -> list:
        """List all tenant packs for a tenant."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE tenant_id = $1 AND is_current = true AND is_deleted = false
                ORDER BY effective_from DESC
                """,
                tenant_id,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_status(self, status: str, limit: int = 100) -> list:
        """List tenant packs by status."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE tenant_pack_status = $1 AND is_current = true AND is_deleted = false
                ORDER BY effective_from DESC
                LIMIT $2
                """,
                status,
                limit,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_stale_in_progress(self, stale_minutes: int = 5) -> list:
        """Find IN_PROGRESS tenant packs older than stale_minutes.

        These are likely stuck due to a failed status update and need cleanup.
        """
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE tenant_pack_status = 'IN_PROGRESS'
                  AND is_current = true
                  AND is_deleted = false
                  AND effective_from < NOW() - INTERVAL '1 minute' * $1
                ORDER BY effective_from ASC
                """,
                stale_minutes,
            )
            return [_normalize_row(dict(row)) for row in rows]
