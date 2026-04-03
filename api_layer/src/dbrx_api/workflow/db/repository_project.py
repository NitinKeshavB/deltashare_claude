"""
Project Repository

Repository for project CRUD operations with SCD Type 2 tracking.
"""

from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from uuid import UUID
from uuid import uuid4

import asyncpg
from dbrx_api.monitoring.structured_log import get_class_logger
from dbrx_api.workflow.db.repository_base import BaseRepository
from dbrx_api.workflow.db.scd2 import _normalize_row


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


class ProjectRepository(BaseRepository):
    """Project repository with domain-specific queries."""

    logger = get_class_logger(__name__, "ProjectRepository")

    def __init__(self, pool: asyncpg.Pool):
        super().__init__(pool, "projects", "project_id")

    async def create_project(
        self,
        project_id: UUID,
        project_name: str,
        tenant_id: UUID,
        approver: Optional[List[str]] = None,
        configurator: Optional[List[str]] = None,
        description: Optional[str] = None,
        client: Optional[str] = None,
        requestor_email: Optional[str] = None,
        created_by: str = "workflow_system",
    ) -> UUID:
        """
        Create a new project.

        Args:
            project_id: Unique project identifier
            project_name: Project name
            tenant_id: Parent tenant ID
            approver: List of approver emails/groups
            configurator: List of configurator emails/groups
            description: Project description
            client: Client name
            requestor_email: Requestor email
            created_by: Who is creating this project

        Returns:
            record_id (UUID) of created version
        """
        fields = {
            "project_name": project_name,
            "tenant_id": tenant_id,
            "approver": approver or [],
            "configurator": configurator or [],
            "description": description or "",
            "client": client,
            "requestor_email": requestor_email,
            "is_deleted": False,
        }

        return await self.create_or_update(project_id, fields, created_by, "Initial creation")

    async def update_project(
        self,
        project_id: UUID,
        updated_by: str = "workflow_system",
        **kwargs,
    ) -> UUID:
        """Update an existing project's mutable fields. Non-None kwargs override existing values."""
        current = await self.get_current(project_id)
        if not current:
            raise ValueError(f"Project {project_id} not found")

        fields = {
            "project_name": kwargs.get("project_name") or current.get("project_name", ""),
            "tenant_id": current.get("tenant_id"),
            "approver": _ensure_list(kwargs["approver"])
            if "approver" in kwargs
            else _ensure_list(current.get("approver")),
            "configurator": _ensure_list(kwargs["configurator"])
            if "configurator" in kwargs
            else _ensure_list(current.get("configurator")),
            "description": kwargs.get("description") if "description" in kwargs else current.get("description", ""),
            "client": kwargs.get("client") if "client" in kwargs else current.get("client"),
            "requestor_email": kwargs.get("requestor_email")
            if "requestor_email" in kwargs
            else current.get("requestor_email"),
            "is_deleted": False,
        }

        return await self.create_or_update(project_id, fields, updated_by, kwargs.get("change_reason", "Updated"))

    async def get_by_tenant_and_name(
        self,
        tenant_id: UUID,
        project_name: str,
    ) -> Optional[Dict[str, Any]]:
        """
        Get project by tenant ID and project name.

        Args:
            tenant_id: Tenant ID
            project_name: Project name

        Returns:
            Project dict or None if not found
        """
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE tenant_id = $1 AND project_name = $2 AND is_current = true AND is_deleted = false
                """,
                tenant_id,
                project_name,
            )
            return _normalize_row(dict(row)) if row else None

    async def list_by_tenant(
        self,
        tenant_id: UUID,
    ) -> List[Dict[str, Any]]:
        """
        Get all projects for a tenant.

        Args:
            tenant_id: Tenant ID

        Returns:
            List of project dicts
        """
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE tenant_id = $1 AND is_current = true AND is_deleted = false
                ORDER BY project_name
                """,
                tenant_id,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def get_or_create_by_tenant_and_name(
        self,
        tenant_id: UUID,
        project_name: str,
        created_by: str = "workflow_system",
        **kwargs,
    ) -> Dict[str, Any]:
        """
        Get project by tenant and name, or create if doesn't exist.

        Args:
            tenant_id: Tenant ID
            project_name: Project name
            created_by: Who is creating (if needed)
            **kwargs: Additional fields for creation (approver, configurator)

        Returns:
            Project dict
        """
        project = await self.get_by_tenant_and_name(tenant_id, project_name)
        if project:
            return project

        # Check for soft-deleted project with same name — reuse project_id
        async with self.pool.acquire() as conn:
            deleted_row = await conn.fetchrow(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE tenant_id = $1 AND project_name = $2 AND is_current = true AND is_deleted = true
                """,
                tenant_id,
                project_name,
            )

        if deleted_row:
            project_id = UUID(str(deleted_row["project_id"]))
            self.logger.info(f"Reusing soft-deleted project_id {project_id} for '{project_name}'")
        else:
            project_id = uuid4()

        await self.create_project(
            project_id,
            project_name,
            tenant_id,
            created_by=created_by,
            **kwargs,
        )

        # Return newly created project
        return await self.get_current(project_id)
