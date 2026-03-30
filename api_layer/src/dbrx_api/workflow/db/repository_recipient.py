"""
Recipient Repository

Repository for Delta Share recipient CRUD operations with SCD Type 2 tracking.
"""

from datetime import datetime
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from uuid import UUID
from uuid import uuid4

import asyncpg
from dbrx_api.workflow.db.repository_base import BaseRepository
from dbrx_api.workflow.db.scd2 import _normalize_row


def _normalize_json_data(data: Any) -> Any:
    """
    Normalize data for consistent JSON serialization.

    - Sorts lists to prevent order-based false positives
    - Sorts dict keys (json.dumps does this with sort_keys=True)
    - Removes duplicates from lists

    Args:
        data: Data to normalize (list, dict, or other)

    Returns:
        Normalized data
    """
    if isinstance(data, list):
        # Sort and deduplicate list (preserve strings, numbers, etc.)
        try:
            # Remove duplicates while preserving order, then sort
            unique_items = list(dict.fromkeys(data))
            return sorted(unique_items)
        except TypeError:
            # If items aren't comparable (mixed types), just deduplicate
            return list(dict.fromkeys(data))
    elif isinstance(data, dict):
        # Recursively normalize nested structures
        return {k: _normalize_json_data(v) for k, v in data.items()}
    else:
        return data


class RecipientRepository(BaseRepository):
    """Recipient repository with domain-specific queries."""

    def __init__(self, pool: asyncpg.Pool):
        super().__init__(pool, "recipients", "recipient_id")

    async def create_from_config(
        self,
        recipient_id: UUID,
        share_pack_id: UUID,
        recipient_name: str,
        databricks_recipient_id: str,
        recipient_contact_email: str,
        recipient_type: str,
        recipient_databricks_org: Optional[str] = None,
        ip_access_list: Optional[List[str]] = None,
        token_expiry_days: int = 30,
        token_rotation_enabled: bool = False,
        token_expires_on: Optional[datetime] = None,
        description: Optional[str] = None,
        created_by: str = "orchestrator",
    ) -> UUID:
        """
        Create a new recipient from provisioning.

        Args:
            recipient_id: Unique identifier
            share_pack_id: Parent share pack ID
            recipient_name: Recipient display name
            databricks_recipient_id: Databricks recipient ID from SDK
            recipient_contact_email: Contact email
            recipient_type: D2D or D2O
            recipient_databricks_org: Databricks org (D2D only)
            ip_access_list: IP allowlist (D2O only)
            token_expiry_days: Token expiry in days (indicates rotation interval)
            token_rotation_enabled: Enable token rotation
            token_expires_on: Absolute token expiration timestamp (D2O only)
            description: Recipient description/comment
            created_by: Who is creating

        Returns:
            record_id (UUID) of created version
        """

        existing = await self.list_by_recipient_name(recipient_name)
        if existing:
            recipient_id = existing[0]["recipient_id"]
        else:
            deleted = await self.list_by_recipient_name(recipient_name, include_deleted=True)
            if deleted:
                recipient_id = deleted[0]["recipient_id"]

        fields = {
            "share_pack_id": share_pack_id,
            "recipient_name": recipient_name,
            "recipient_databricks_id": databricks_recipient_id,
            "recipient_contact_email": recipient_contact_email,
            "recipient_type": recipient_type,
            "recipient_databricks_org": recipient_databricks_org,
            "client_ip_addresses": _normalize_json_data(ip_access_list or []),
            "token_expiry_days": token_expiry_days,
            "token_rotation": token_rotation_enabled,
            "token_expires_on": token_expires_on,
            "description": description or "",
            "is_deleted": False,
            "request_source": "share_pack",
        }

        return await self.create_or_update(recipient_id, fields, created_by, "Provisioned from share pack")

    async def upsert_from_config(
        self,
        share_pack_id: UUID,
        recipient_name: str,
        databricks_recipient_id: str,
        recipient_contact_email: str,
        recipient_type: str,
        recipient_databricks_org: Optional[str] = None,
        ip_access_list: Optional[List[str]] = None,
        token_expiry_days: int = 30,
        token_rotation_enabled: bool = False,
        token_expires_on: Optional[datetime] = None,
        description: Optional[str] = None,
        created_by: str = "orchestrator",
        recipient_id: Optional[UUID] = None,
    ) -> UUID:
        """
        Create or update a recipient in the data model (SCD2 + audit trail).

        Args:
            share_pack_id: Parent share pack ID
            recipient_name: Recipient display name
            databricks_recipient_id: Databricks recipient ID/name from SDK
            recipient_contact_email: Contact email
            recipient_type: D2D or D2O
            recipient_databricks_org: Databricks org (D2D only)
            ip_access_list: IP allowlist (D2O only)
            token_expiry_days: Token expiry in days (indicates rotation interval)
            token_rotation_enabled: Enable token rotation
            token_expires_on: Absolute token expiration timestamp (D2O only)
            description: Recipient description/comment
            created_by: Who is creating/updating
            recipient_id: If provided, use this business key; else resolve by share_pack_id + recipient_name

        Returns:
            recipient_id (business key) used for the record
        """

        if recipient_id is None:
            existing_list = await self.list_by_share_pack(share_pack_id)
            match = next(
                (r for r in existing_list if (r.get("recipient_name") or "").lower() == recipient_name.lower()), None
            )
            if not match:
                all_records = await self.list_by_recipient_name(recipient_name)
                match = all_records[0] if all_records else None
            if not match:
                deleted_records = await self.list_by_recipient_name(recipient_name, include_deleted=True)
                match = deleted_records[0] if deleted_records else None
            recipient_id = match["recipient_id"] if match else uuid4()
            is_update = match is not None
        else:
            is_update = await self.exists(recipient_id)

        change_reason = "Updated from share pack provisioning" if is_update else "Provisioned from share pack"
        # Preserve canonical name from DB when updating an existing row
        _canonical_name = match.get("recipient_name", recipient_name) if match else recipient_name

        fields = {
            "share_pack_id": share_pack_id,
            "recipient_name": _canonical_name,
            "recipient_databricks_id": databricks_recipient_id,
            "recipient_contact_email": recipient_contact_email,
            "recipient_type": recipient_type,
            "recipient_databricks_org": recipient_databricks_org,
            "client_ip_addresses": _normalize_json_data(ip_access_list or []),
            "token_expiry_days": token_expiry_days,
            "token_rotation": token_rotation_enabled,
            "token_expires_on": token_expires_on,
            "description": description or "",
            "is_deleted": False,
            "request_source": "share_pack",
        }

        await self.create_or_update(recipient_id, fields, created_by, change_reason)
        return recipient_id

    async def create_or_upsert_from_api(
        self,
        recipient_name: str,
        databricks_recipient_id: str,
        recipient_type: str,
        recipient_contact_email: Optional[str] = None,
        recipient_databricks_org: Optional[str] = None,
        ip_access_list: Optional[List[str]] = None,
        description: Optional[str] = None,
        created_by: str = "api",
        request_source: str = "api",
        token_expiry_days: Optional[int] = None,
        token_rotation_enabled: Optional[bool] = None,
        token_expires_on: Optional[datetime] = None,
    ) -> UUID:
        """
        Create or update a recipient record from API, YAML, or sync.

        If a current record exists with this recipient_name, upsert it; otherwise create new.
        Token fields are carried forward from the existing DB record when the caller
        does not provide explicit overrides (None).

        Args:
            recipient_name: Recipient display name
            databricks_recipient_id: Databricks recipient ID
            recipient_type: D2D or D2O
            recipient_contact_email: Contact email
            recipient_databricks_org: Databricks org (D2D)
            ip_access_list: IP allowlist (D2O)
            description: Recipient description
            created_by: Who triggered this (api, orchestrator, sync)
            request_source: Origin: api, share_pack, sync
            token_expiry_days: Override token_expiry_days (None = carry forward)
            token_rotation_enabled: Override token_rotation (None = carry forward)
            token_expires_on: Override token_expires_on (None = carry forward)

        Returns:
            recipient_id (business key)
        """
        import json

        existing_list = await self.list_by_recipient_name(recipient_name)
        if existing_list:
            prev = existing_list[0]
            recipient_id = prev["recipient_id"]
            # Preserve canonical name from DB (not the API caller's casing)
            recipient_name = prev.get("recipient_name", recipient_name)
            change_reason = f"Updated via {request_source}"
            _expiry = token_expiry_days if token_expiry_days is not None else (prev.get("token_expiry_days") or 0)
            _rotation = (
                token_rotation_enabled if token_rotation_enabled is not None else prev.get("token_rotation", False)
            )
            _expires_on = token_expires_on if token_expires_on is not None else prev.get("token_expires_on")
            _share_pack_id = prev.get("share_pack_id")
            _contact_email = (
                recipient_contact_email
                if recipient_contact_email is not None
                else (prev.get("recipient_contact_email") or "")
            )
            _dbrx_org = (
                recipient_databricks_org
                if recipient_databricks_org is not None
                else (prev.get("recipient_databricks_org") or "")
            )
            _description = description if description is not None else (prev.get("description") or "")
            _ip_list = (
                ip_access_list
                if ip_access_list is not None
                else (
                    json.loads(prev.get("client_ip_addresses") or "[]")
                    if isinstance(prev.get("client_ip_addresses"), str)
                    else (prev.get("client_ip_addresses") or [])
                )
            )
        else:
            recipient_id = uuid4()
            change_reason = f"Created via {request_source}"
            _expiry = token_expiry_days if token_expiry_days is not None else 0
            _rotation = token_rotation_enabled if token_rotation_enabled is not None else False
            _expires_on = token_expires_on
            _share_pack_id = None
            _contact_email = recipient_contact_email or ""
            _dbrx_org = recipient_databricks_org or ""
            _description = description or ""
            _ip_list = ip_access_list or []

        fields = {
            "share_pack_id": _share_pack_id,
            "recipient_name": recipient_name,
            "recipient_databricks_id": databricks_recipient_id,
            "recipient_contact_email": _contact_email,
            "recipient_type": recipient_type,
            "recipient_databricks_org": _dbrx_org,
            "client_ip_addresses": _normalize_json_data(_ip_list),
            "token_expiry_days": _expiry,
            "token_rotation": _rotation,
            "token_expires_on": _expires_on,
            "description": _description,
            "is_deleted": False,
            "request_source": request_source,
        }

        await self.create_or_update(recipient_id, fields, created_by, change_reason)
        return recipient_id

    async def list_by_share_pack(
        self,
        share_pack_id: UUID,
    ) -> List[Dict[str, Any]]:
        """
        Get all recipients for a share pack.

        Args:
            share_pack_id: Share pack ID

        Returns:
            List of recipient dicts
        """
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE share_pack_id = $1 AND is_current = true AND is_deleted = false
                ORDER BY recipient_name
                """,
                share_pack_id,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_recipient_name(
        self,
        recipient_name: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Get all current recipient records with this name (across all share packs).

        Used when deleting a recipient via API to soft-delete all DB rows for that name.

        Args:
            recipient_name: Recipient name (e.g. from Databricks)
            include_deleted: If True, include soft-deleted records (default: False)

        Returns:
            List of recipient dicts (each has recipient_id, share_pack_id, etc.)
        """
        deleted_filter = "" if include_deleted else "AND is_deleted = false"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE LOWER(recipient_name) = LOWER($1) AND is_current = true {deleted_filter}
                ORDER BY share_pack_id
                """,
                recipient_name,
            )
            return [_normalize_row(dict(row)) for row in rows]
