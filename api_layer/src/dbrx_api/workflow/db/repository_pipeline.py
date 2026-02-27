"""
Pipeline Repository

Repository for Databricks pipeline CRUD operations with SCD Type 2 tracking.
"""

import json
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


class PipelineRepository(BaseRepository):
    """Pipeline repository with domain-specific queries."""

    def __init__(self, pool: asyncpg.Pool):
        super().__init__(pool, "pipelines", "pipeline_id")

    async def create_from_config(
        self,
        pipeline_id: UUID,
        share_id: UUID,
        share_pack_id: UUID,
        pipeline_name: str,
        databricks_pipeline_id: str,
        asset_name: str,
        source_table: str,
        target_table: str,
        scd_type: str = "2",
        key_columns: str = "",
        schedule_type: str = "CRON",
        cron_expression: str = "",
        timezone: str = "UTC",
        serverless: bool = False,
        tags: Dict[str, str] = None,
        notification_emails: List[str] = None,
        created_by: str = "orchestrator",
    ) -> UUID:
        """Create a new pipeline from provisioning.

        When multiple shares reference the same Databricks pipeline, each share
        gets its own independent DB row (distinct pipeline_id).  This ensures
        SCD2 versioning is scoped per-share and deleting one share's record
        does not expire the other share's active row.
        """
        # Look for an existing active record with the SAME share_id.
        # Only reuse pipeline_id when the share matches — a different share
        # referencing the same pipeline_name gets its own independent row.
        existing = await self.list_by_pipeline_name(pipeline_name)
        if existing:
            same_share = [r for r in existing if r.get("share_id") == share_id]
            if same_share:
                pipeline_id = same_share[0]["pipeline_id"]
            # else: different share → keep caller's pipeline_id (new independent entry)
        else:
            # Also check soft-deleted records for the same share_id.
            deleted = await self.list_by_pipeline_name(pipeline_name, include_deleted=True)
            if deleted:
                same_share_deleted = [r for r in deleted if r.get("share_id") == share_id]
                if same_share_deleted:
                    pipeline_id = same_share_deleted[0]["pipeline_id"]
            # else: no matching record → keep caller's pipeline_id

        fields = {
            "share_id": share_id,
            "share_pack_id": share_pack_id,
            "pipeline_name": pipeline_name,
            "databricks_pipeline_id": databricks_pipeline_id,
            "asset_name": asset_name,
            "source_table": source_table,
            "target_table": target_table,
            "scd_type": scd_type,
            "key_columns": key_columns,
            "schedule_type": schedule_type,
            "cron_expression": cron_expression,
            "cron_timezone": timezone,
            "serverless": serverless,
            "tags": json.dumps(_normalize_json_data(tags or {})),
            "notification_list": json.dumps(_normalize_json_data(notification_emails or [])),
            "is_deleted": False,
            "request_source": "share_pack",
        }

        return await self.create_or_update(pipeline_id, fields, created_by, "Provisioned from share pack")

    async def upsert_from_config(
        self,
        share_id: UUID,
        share_pack_id: UUID,
        pipeline_name: str,
        databricks_pipeline_id: str,
        asset_name: str,
        source_table: str,
        target_table: str,
        scd_type: str = "2",
        key_columns: str = "",
        schedule_type: str = "CRON",
        cron_expression: str = "",
        timezone: str = "UTC",
        serverless: bool = False,
        tags: Optional[Dict[str, str]] = None,
        notification_emails: Optional[List[str]] = None,
        created_by: str = "orchestrator",
        pipeline_id: Optional[UUID] = None,
    ) -> UUID:
        """Create or update a pipeline in the data model (SCD2 + audit trail).

        When resolving pipeline_id, we always match by share_id so that
        different shares referencing the same pipeline_name get independent
        DB rows (distinct pipeline_id values).
        """
        if pipeline_id is None:
            # First: try current share pack, matching BOTH pipeline_name and share_id.
            existing_list = await self.list_by_share_pack(share_pack_id)
            match = next(
                (
                    r
                    for r in existing_list
                    if r.get("pipeline_name") == pipeline_name and r.get("share_id") == share_id
                ),
                None,
            )
            if not match:
                # Fallback: search across ALL share packs by name, still scoped to same share_id.
                all_records = await self.list_by_pipeline_name(pipeline_name)
                same_share = [r for r in all_records if r.get("share_id") == share_id]
                match = same_share[0] if same_share else None
            if not match:
                # Final fallback: check soft-deleted records for the same share_id.
                deleted_records = await self.list_by_pipeline_name(pipeline_name, include_deleted=True)
                same_share_deleted = [r for r in deleted_records if r.get("share_id") == share_id]
                match = same_share_deleted[0] if same_share_deleted else None
            pipeline_id = match["pipeline_id"] if match else uuid4()
            is_update = match is not None
        else:
            is_update = await self.exists(pipeline_id)
        change_reason = "Updated from share pack provisioning" if is_update else "Provisioned from share pack"
        fields = {
            "share_id": share_id,
            "share_pack_id": share_pack_id,
            "pipeline_name": pipeline_name,
            "databricks_pipeline_id": databricks_pipeline_id,
            "asset_name": asset_name,
            "source_table": source_table,
            "target_table": target_table,
            "scd_type": scd_type,
            "key_columns": key_columns,
            "schedule_type": schedule_type,
            "cron_expression": cron_expression,
            "cron_timezone": timezone,
            "serverless": serverless,
            "tags": json.dumps(_normalize_json_data(tags or {})),
            "notification_list": json.dumps(_normalize_json_data(notification_emails or [])),
            "is_deleted": False,
            "request_source": "share_pack",
        }
        return await self.create_or_update(pipeline_id, fields, created_by, change_reason)

    async def list_by_pipeline_name(
        self,
        pipeline_name: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """Get all current pipeline records with this pipeline_name (any share_pack_id or NULL)."""
        deleted_filter = "" if include_deleted else "AND is_deleted = false"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.pipelines
                WHERE pipeline_name = $1 AND is_current = true {deleted_filter}
                ORDER BY share_pack_id NULLS LAST
                """,
                pipeline_name,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def create_or_upsert_from_api(
        self,
        pipeline_name: str,
        databricks_pipeline_id: str,
        asset_name: str = "",
        source_table: str = "",
        target_table: str = "",
        schedule_type: str = "CRON",
        cron_expression: str = "",
        timezone: str = "UTC",
        serverless: bool = False,
        key_columns: str = "",
        scd_type: str = "2",
        tags: Optional[Dict[str, str]] = None,
        notification_emails: Optional[List[str]] = None,
        created_by: str = "api",
    ) -> UUID:
        """
        Create or update a pipeline record from direct API/APIM.

        When tags or notification_emails are provided, they replace the stored values.
        This is used after any Databricks pipeline mutation to keep the DB in sync.
        """
        existing_list = await self.list_by_pipeline_name(pipeline_name)
        if existing_list:
            pipeline_id = existing_list[0]["pipeline_id"]
            change_reason = "Updated via API"
            # Preserve share_pack_id and share_id from existing record (not available from Databricks API)
            existing_share_pack_id = existing_list[0].get("share_pack_id")
            existing_share_id = existing_list[0].get("share_id")
            # Preserve schedule fields from existing record when not provided
            existing_schedule_type = existing_list[0].get("schedule_type", "CRON") or "CRON"
            existing_cron = existing_list[0].get("cron_expression", "") or ""
            existing_tz = existing_list[0].get("cron_timezone", "UTC") or "UTC"
        else:
            pipeline_id = uuid4()
            change_reason = "Created via API"
            existing_share_pack_id = None
            existing_share_id = None
            existing_schedule_type = "CRON"
            existing_cron = ""
            existing_tz = "UTC"

        asset = asset_name or pipeline_name
        source = source_table or pipeline_name
        target = target_table or pipeline_name

        fields: Dict[str, Any] = {
            "share_pack_id": existing_share_pack_id,
            "share_id": existing_share_id,
            "pipeline_name": pipeline_name,
            "databricks_pipeline_id": databricks_pipeline_id,
            "asset_name": asset,
            "source_table": source,
            "target_table": target,
            "scd_type": scd_type,
            "key_columns": key_columns,
            "schedule_type": schedule_type or existing_schedule_type,
            "cron_expression": cron_expression or existing_cron,
            "cron_timezone": timezone or existing_tz,
            "serverless": serverless,
            "tags": json.dumps(_normalize_json_data(tags or {})),
            "notification_list": json.dumps(_normalize_json_data(notification_emails or [])),
            "is_deleted": False,
            "request_source": "api",
        }
        return await self.create_or_update(pipeline_id, fields, created_by, change_reason)

    async def update_schedule_from_api(
        self,
        pipeline_name: str,
        databricks_job_id: str,
        cron_expression: Optional[str] = None,
        timezone_str: Optional[str] = None,
        created_by: str = "api",
    ) -> None:
        """
        Update schedule fields on an API-created pipeline (share_pack_id IS NULL, request_source=api).
        No-op if no such pipeline exists. Used after schedule create/update via direct API.
        """
        existing_list = await self.list_by_pipeline_name(pipeline_name)
        api_rows = [r for r in existing_list if r.get("request_source") == "api"]
        if not api_rows:
            return
        pipeline_id = api_rows[0][self.entity_id_col]
        current = await self.get_current(pipeline_id)
        if not current:
            return
        scd2_columns = {
            "record_id",
            "effective_from",
            "effective_to",
            "is_current",
            "version",
            "created_by",
            "change_reason",
            self.entity_id_col,
        }
        fields = {k: v for k, v in current.items() if k not in scd2_columns}
        fields["databricks_job_id"] = databricks_job_id
        if cron_expression is not None:
            fields["cron_expression"] = cron_expression
        if timezone_str is not None:
            fields.pop("timezone", None)
            fields["cron_timezone"] = timezone_str
        await self.create_or_update(
            pipeline_id,
            fields,
            created_by,
            "Schedule updated via API",
        )

    async def list_by_share_pack(
        self,
        share_pack_id: UUID,
    ) -> List[Dict[str, Any]]:
        """Get all pipelines for a share pack."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE share_pack_id = $1 AND is_current = true AND is_deleted = false
                ORDER BY pipeline_name
                """,
                share_pack_id,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_share_id(
        self,
        share_id: UUID,
    ) -> List[Dict[str, Any]]:
        """Get all active pipelines for a given share_id (any share pack)."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE share_id = $1 AND is_current = true AND is_deleted = false
                ORDER BY pipeline_name
                """,
                share_id,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_share_name(
        self,
        share_name: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Get all active pipelines associated with a share, looked up by share name.

        Uses a subquery that matches against ALL historical share_ids for the
        given share_name so that pipelines with stale share_id references
        (from previous provisioning runs before share UUID reuse was enforced)
        are still found.
        """
        deleted_filter = "" if include_deleted else "AND p.is_deleted = false"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT p.* FROM deltashare.{self.table} p
                WHERE p.share_id IN (
                    SELECT DISTINCT share_id FROM deltashare.shares
                    WHERE share_name = $1
                )
                AND p.is_current = true {deleted_filter}
                ORDER BY p.pipeline_name
                """,
                share_name,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_databricks_pipeline_id(
        self,
        databricks_pipeline_id: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Get all current pipeline records for a Databricks pipeline ID.

        Used to check if multiple database records reference the same
        Databricks pipeline (shared pipeline scenario).

        Args:
            databricks_pipeline_id: The Databricks pipeline ID
            include_deleted: Include soft-deleted records

        Returns:
            List of pipeline records
        """
        async with self.pool.acquire() as conn:
            deleted_filter = "" if include_deleted else "AND is_deleted = false"
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE databricks_pipeline_id = $1
                  AND is_current = true
                  {deleted_filter}
                ORDER BY pipeline_name
                """,
                databricks_pipeline_id,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_source_table(
        self,
        source_table: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """Get all current pipeline records for a source table.

        Used for pre-flight validation to detect if a pipeline already exists
        for a given source asset (across all shares).
        """
        async with self.pool.acquire() as conn:
            deleted_filter = "" if include_deleted else "AND is_deleted = false"
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE source_table = $1
                  AND is_current = true
                  {deleted_filter}
                ORDER BY pipeline_name
                """,
                source_table,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_target_table(
        self,
        target_table: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """Get all current pipeline records for a target table.

        Used for pre-flight validation to detect if a pipeline already writes
        to the same target asset (across all shares).
        """
        async with self.pool.acquire() as conn:
            deleted_filter = "" if include_deleted else "AND is_deleted = false"
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE target_table = $1
                  AND is_current = true
                  {deleted_filter}
                ORDER BY pipeline_name
                """,
                target_table,
            )
            return [_normalize_row(dict(row)) for row in rows]
