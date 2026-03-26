"""
Request Repository

Repository for request CRUD operations with SCD Type 2 tracking.
"""

from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from uuid import UUID

import asyncpg
from dbrx_api.workflow.db.repository_base import BaseRepository
from dbrx_api.workflow.db.scd2 import _normalize_row


class RequestRepository(BaseRepository):
    """Request repository with domain-specific queries."""

    def __init__(self, pool: asyncpg.Pool):
        super().__init__(pool, "requests", "request_id")

    async def create_request(
        self,
        request_id: UUID,
        project_id: UUID,
        share_pack_id: UUID,
        requested_by: str,
        service_now_ticket: Optional[str] = None,
        approver_status: str = "approved",
        request_type: str = "NEW",
        request_description: str = "",
        created_by: str = "workflow_system",
    ) -> UUID:
        """Create a new request record linked to a project and share pack."""
        fields = {
            "project_id": project_id,
            "share_pack_id": share_pack_id,
            "requested_by": requested_by,
            "service_now_ticket": service_now_ticket or "",
            "request_description": request_description or "",
            "status": "IN_PROGRESS",
            "request_type": request_type.upper(),
            "approver_status": approver_status.lower(),
            "is_deleted": False,
        }

        return await self.create_or_update(request_id, fields, created_by, "Request created on share pack upload")

    async def get_by_share_pack_id(
        self,
        share_pack_id: UUID,
    ) -> Optional[Dict[str, Any]]:
        """Get request by share_pack_id."""
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE share_pack_id = $1 AND is_current = true AND is_deleted = false
                """,
                share_pack_id,
            )
            return _normalize_row(dict(row)) if row else None

    async def update_status(
        self,
        request_id: UUID,
        new_status: str,
        updated_by: str = "workflow_system",
        approved_by: Optional[str] = None,
    ) -> UUID:
        """Update request status (e.g., IN_PROGRESS → COMPLETED)."""
        current = await self.get_current(request_id)
        if not current:
            raise ValueError(f"Request {request_id} not found")

        fields = {
            k: v
            for k, v in current.items()
            if k
            not in (
                "record_id",
                "request_id",
                "effective_from",
                "effective_to",
                "is_current",
                "version",
                "created_by",
                "change_reason",
            )
        }
        fields["status"] = new_status
        if approved_by:
            fields["approved_by"] = approved_by

        return await self.create_or_update(request_id, fields, updated_by, f"Status updated to {new_status}")

    async def list_by_project(
        self,
        project_id: UUID,
    ) -> List[Dict[str, Any]]:
        """List all active requests for a project."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE project_id = $1 AND is_current = true AND is_deleted = false
                ORDER BY effective_from DESC
                """,
                project_id,
            )
            return [_normalize_row(dict(row)) for row in rows]
