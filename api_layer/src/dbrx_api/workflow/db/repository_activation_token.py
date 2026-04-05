"""
Recipient Activation Token Repository

Repository for D2O recipient token lifecycle tracking with SCD Type 2.
Tracks activation URLs, token generation, expiry, and rotation history.
"""

from datetime import datetime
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


class RecipientActivationTokenRepository(BaseRepository):
    """Repository for D2O recipient activation token lifecycle."""

    logger = get_class_logger(__name__, "RecipientActivationTokenRepository")

    def __init__(self, pool: asyncpg.Pool):
        super().__init__(pool, "recipient_activation_tokens", "activation_token_id")

    async def record_token(
        self,
        recipient_id: UUID,
        recipient_name: str,
        activation_url: Optional[str] = None,
        token_generated_at: Optional[datetime] = None,
        token_expiry_in_days: Optional[int] = None,
        token_expiry_in_databricks: Optional[datetime] = None,
        old_token_expires_at: Optional[datetime] = None,
        token_status: str = "ACTIVE",
        databricks_token_id: Optional[str] = None,
        activated: bool = False,
        request_source: str = "share_pack",
        created_by: str = "orchestrator",
        change_reason: str = "Token generated",
        activation_token_id: Optional[UUID] = None,
    ) -> UUID:
        """Record a new token event (create, rotate, extend) for a D2O recipient.

        If an active token record already exists for this recipient, the SCD2 layer
        will expire it and create a new version -- preserving full history.

        Args:
            recipient_id: Business key from recipients table
            recipient_name: Recipient name (denormalized for easy lookup)
            activation_url: Activation URL from Databricks (None after download)
            token_generated_at: When Databricks generated the token
            token_expiry_in_days: Token expiry from YAML config (rotation interval)
            token_expiry_in_databricks: Absolute expiry from Databricks (synced daily)
            old_token_expires_at: When the previous (rotated-out) token expires.
                Only set on ACTIVE records created during rotation.
            token_status: ACTIVE, EXPIRED, ROTATED, REVOKED
            databricks_token_id: RecipientTokenInfo.id from Databricks
            activated: Whether recipient has downloaded the credential file
            request_source: share_pack, api, or sync
            created_by: Who triggered this token event
            change_reason: Why this version was created

        Returns:
            record_id of the created/updated version
        """
        if activation_token_id is None:
            existing = await self.list_by_recipient_name(recipient_name)
            if existing:
                activation_token_id = existing[0]["activation_token_id"]
            else:
                activation_token_id = uuid4()

        fields = {
            "recipient_id": recipient_id,
            "recipient_name": recipient_name,
            "activation_url": activation_url,
            "token_generated_at": token_generated_at,
            "token_expiry_in_days": token_expiry_in_days,
            "token_expiry_in_databricks": token_expiry_in_databricks,
            "old_token_expires_at": old_token_expires_at,
            "token_status": token_status,
            "databricks_token_id": databricks_token_id,
            "activated": activated,
            "request_source": request_source,
            "is_deleted": False,
        }

        return await self.create_or_update(
            activation_token_id,
            fields,
            created_by,
            change_reason,
        )

    async def mark_email_sent(self, recipient_name: str) -> bool:
        """Mark the current activation token record as emailed.

        Uses recipient_name (always available) rather than activation_token_id
        to avoid UUID mismatch issues between record_id and entity key.

        Returns:
            True if a row was updated, False if no matching row found.
        """
        async with self.pool.acquire() as conn:
            result = await conn.execute(
                """
                UPDATE deltashare.recipient_activation_tokens
                SET email_sent = true, emailed_at = NOW()
                WHERE LOWER(recipient_name) = LOWER($1) AND is_current = true AND is_deleted = false
                """,
                recipient_name,
            )
            rows = int(result.split(" ")[-1]) if isinstance(result, str) else 0
            return rows > 0

    async def update_databricks_expiry(
        self,
        recipient_name: str,
        token_expiry_in_databricks: Optional[datetime],
        activated: bool = False,
        token_status: str = "ACTIVE",
        created_by: str = "sync_job",
    ) -> Optional[UUID]:
        """
        Update token_expiry_in_databricks from the daily sync job.

        Reads the current record and creates a new SCD2 version only if the
        Databricks expiry or activation status has actually changed.

        Args:
            recipient_name: Recipient name
            token_expiry_in_databricks: Expiry from Databricks (epoch ms -> datetime)
            activated: Whether the activation URL has been accessed
            token_status: Current token status
            created_by: Sync job identifier

        Returns:
            record_id if updated, None if not found
        """
        existing = await self.list_by_recipient_name(recipient_name)
        if not existing:
            self.logger.warning(f"No activation token record found for recipient '{recipient_name}' during sync")
            return None

        current = existing[0]
        activation_token_id = current["activation_token_id"]

        fields = {
            "recipient_id": current["recipient_id"],
            "recipient_name": recipient_name,
            "activation_url": current.get("activation_url"),
            "token_generated_at": current.get("token_generated_at"),
            "token_expiry_in_days": current.get("token_expiry_in_days"),
            "token_expiry_in_databricks": token_expiry_in_databricks,
            "old_token_expires_at": current.get("old_token_expires_at"),
            "token_status": token_status,
            "databricks_token_id": current.get("databricks_token_id"),
            "activated": activated,
            "request_source": "sync",
            "is_deleted": False,
        }

        return await self.create_or_update(
            activation_token_id,
            fields,
            created_by,
            "Synced from Databricks",
        )

    async def mark_rotated(
        self,
        recipient_name: str,
        created_by: str = "orchestrator",
        old_token_expires_at: Optional[datetime] = None,
    ) -> Optional[UUID]:
        """Mark the current token as ROTATED before recording a new one.

        Args:
            recipient_name: Recipient name
            created_by: Who is performing the rotation
            old_token_expires_at: When the old token actually expires (after
                ``existing_token_expire_in_seconds`` from the rotation call).
                Stored both in ``token_expiry_in_databricks`` (overriding the
                previous value) and ``old_token_expires_at`` for explicit
                visibility.

        Returns:
            record_id if updated, None if not found
        """
        existing = await self.list_by_recipient_name(recipient_name)
        if not existing:
            return None

        current = existing[0]
        activation_token_id = current["activation_token_id"]

        _expiry = (
            old_token_expires_at if old_token_expires_at is not None else current.get("token_expiry_in_databricks")
        )

        fields = {
            "recipient_id": current["recipient_id"],
            "recipient_name": recipient_name,
            "activation_url": None,
            "token_generated_at": current.get("token_generated_at"),
            "token_expiry_in_days": current.get("token_expiry_in_days"),
            "token_expiry_in_databricks": _expiry,
            "old_token_expires_at": old_token_expires_at,
            "token_status": "ROTATED",
            "databricks_token_id": current.get("databricks_token_id"),
            "activated": current.get("activated", False),
            "request_source": current.get("request_source"),
            "is_deleted": False,
        }

        return await self.create_or_update(
            activation_token_id,
            fields,
            created_by,
            "Token rotated — new token issued",
        )

    async def mark_revoked(
        self,
        recipient_name: str,
        created_by: str = "orchestrator",
        change_reason: str = "Recipient deleted — token revoked",
    ) -> Optional[UUID]:
        """Mark the current token as REVOKED when the recipient is deleted.

        Args:
            recipient_name: Recipient name
            created_by: Who triggered the revocation
            change_reason: Reason for revocation

        Returns:
            record_id if updated, None if no active token found
        """
        existing = await self.list_by_recipient_name(recipient_name)
        if not existing:
            return None

        current = existing[0]
        activation_token_id = current["activation_token_id"]

        fields = {
            "recipient_id": current["recipient_id"],
            "recipient_name": recipient_name,
            "activation_url": None,
            "token_generated_at": current.get("token_generated_at"),
            "token_expiry_in_days": current.get("token_expiry_in_days"),
            "token_expiry_in_databricks": current.get("token_expiry_in_databricks"),
            "old_token_expires_at": current.get("old_token_expires_at"),
            "token_status": "REVOKED",
            "databricks_token_id": current.get("databricks_token_id"),
            "activated": current.get("activated", False),
            "request_source": current.get("request_source"),
            "is_deleted": True,
        }

        return await self.create_or_update(
            activation_token_id,
            fields,
            created_by,
            change_reason,
        )

    async def list_by_recipient_name(
        self,
        recipient_name: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Get current activation token records for a recipient name.

        Args:
            recipient_name: Recipient name
            include_deleted: Include soft-deleted records

        Returns:
            List of token record dicts (usually 0 or 1 for current)
        """
        deleted_filter = "" if include_deleted else "AND is_deleted = false"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE LOWER(recipient_name) = LOWER($1) AND is_current = true {deleted_filter}
                ORDER BY effective_from DESC
                """,
                recipient_name,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_recipient_id(
        self,
        recipient_id: UUID,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Get current activation token records by recipient_id.

        Args:
            recipient_id: Recipient business key
            include_deleted: Include soft-deleted records

        Returns:
            List of token record dicts
        """
        deleted_filter = "" if include_deleted else "AND is_deleted = false"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE recipient_id = $1 AND is_current = true {deleted_filter}
                ORDER BY effective_from DESC
                """,
                recipient_id,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_expiring_soon(
        self,
        days_threshold: int = 30,
    ) -> List[Dict[str, Any]]:
        """
        Get all active tokens expiring within the given threshold.

        Useful for client notification workflows.

        Args:
            days_threshold: Number of days to look ahead

        Returns:
            List of token records expiring soon
        """
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE is_current = true
                  AND is_deleted = false
                  AND token_status = 'ACTIVE'
                  AND token_expiry_in_databricks IS NOT NULL
                  AND token_expiry_in_databricks <= NOW() + ($1 || ' days')::INTERVAL
                ORDER BY token_expiry_in_databricks ASC
                """,
                str(days_threshold),
            )
            return [_normalize_row(dict(row)) for row in rows]
