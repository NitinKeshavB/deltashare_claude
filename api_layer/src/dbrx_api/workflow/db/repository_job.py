"""
Job Repository

Repository for Databricks job CRUD operations with SCD Type 2 tracking.
Mirrors PipelineRepository pattern for consistency.
"""

from datetime import datetime
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Union
from uuid import UUID
from uuid import uuid4

import asyncpg
from dbrx_api.workflow.db.repository_base import BaseRepository
from dbrx_api.workflow.db.scd2 import _normalize_row

NotificationData = Union[List[str], Dict[str, List[str]], None]


def _normalize_json_data(data: Any) -> Any:
    """Normalize data for consistent JSON serialization."""
    if isinstance(data, list):
        try:
            unique_items = list(dict.fromkeys(data))
            return sorted(unique_items)
        except TypeError:
            return list(dict.fromkeys(data))
    elif isinstance(data, dict):
        return {k: _normalize_json_data(v) for k, v in data.items()}
    else:
        return data


class JobRepository(BaseRepository):
    """Job repository with domain-specific queries."""

    def __init__(self, pool: asyncpg.Pool):
        super().__init__(pool, "jobs", "job_id")

    async def create_from_config(
        self,
        job_id: UUID,
        share_id: UUID,
        share_pack_id: UUID,
        job_name: str,
        databricks_job_id: str,
        source_asset: str,
        target_asset: str,
        job_type: str,
        load_strategy: str,
        key_columns: str = "",
        watermark_column: str = "",
        schedule_type: Optional[str] = None,
        cron_expression: str = "",
        cron_timezone: str = "UTC",
        serverless: bool = True,
        cluster_config: Optional[Dict[str, Any]] = None,
        tags: Optional[Dict[str, str]] = None,
        notification_list: NotificationData = None,
        source_schema: Optional[str] = None,
        initial_run_status: Optional[str] = None,
        initial_run_at: Optional[str] = None,
        initial_run_error: Optional[str] = None,
        previous_job_name: Optional[str] = None,
        previous_databricks_job_id: Optional[str] = None,
        previous_load_strategy: Optional[str] = None,
        upgrade_reason: Optional[str] = None,
        created_by: str = "orchestrator",
        change_reason: str = "Provisioned from share pack",
    ) -> UUID:
        """Create a new job from provisioning.

        When multiple shares reference the same Databricks job, each share
        gets its own independent DB row (distinct job_id). This mirrors
        pipeline cross-share behavior.
        """
        existing = await self.list_by_job_name(job_name)
        if existing:
            same_share = [r for r in existing if r.get("share_id") == share_id]
            if same_share:
                job_id = same_share[0]["job_id"]
        else:
            deleted = await self.list_by_job_name(job_name, include_deleted=True)
            if deleted:
                same_share_deleted = [r for r in deleted if r.get("share_id") == share_id]
                if same_share_deleted:
                    job_id = same_share_deleted[0]["job_id"]

        _notif_default: Any = {} if notification_list is None else notification_list
        fields: Dict[str, Any] = {
            "share_id": share_id,
            "share_pack_id": share_pack_id,
            "job_name": job_name,
            "databricks_job_id": databricks_job_id or "",
            "source_asset": source_asset,
            "target_asset": target_asset,
            "source_schema": source_schema,
            "job_type": job_type,
            "load_strategy": load_strategy,
            "key_columns": key_columns or "",
            "watermark_column": watermark_column or "",
            "schedule_type": schedule_type,
            "cron_expression": cron_expression or "",
            "cron_timezone": cron_timezone or "UTC",
            "serverless": serverless,
            "cluster_config": _normalize_json_data(cluster_config) if cluster_config else None,
            "tags": _normalize_json_data(tags or {}),
            "notification_list": _normalize_json_data(_notif_default),
            "initial_run_status": initial_run_status,
            "initial_run_at": initial_run_at,
            "initial_run_error": initial_run_error,
            "previous_job_name": previous_job_name,
            "previous_databricks_job_id": previous_databricks_job_id,
            "previous_load_strategy": previous_load_strategy,
            "upgrade_reason": upgrade_reason,
            "is_deleted": False,
            "request_source": "share_pack",
        }

        return await self.create_or_update(job_id, fields, created_by, change_reason)

    async def find_job_row_for_share_and_name(
        self,
        share_id: UUID,
        share_pack_id: UUID,
        job_name: str,
    ) -> Optional[Dict[str, Any]]:
        """Return current job row for this ``share_id`` + ``job_name``, or soft-deleted for revive.

        Used so upserts never use another share's ``job_id`` when several rows share the same
        ``source_asset`` (cross-share reuse).
        """
        if not job_name:
            return None
        pack_rows = await self.list_by_share_pack(share_pack_id)
        for row in pack_rows:
            if (row.get("job_name") or "").lower() == job_name.lower() and row.get("share_id") == share_id:
                return row
        by_name = await self.list_by_job_name(job_name)
        same_share = [r for r in by_name if r.get("share_id") == share_id]
        if same_share:
            return same_share[0]
        deleted = await self.list_by_job_name(job_name, include_deleted=True)
        same_deleted = [r for r in deleted if r.get("share_id") == share_id]
        return same_deleted[0] if same_deleted else None

    async def upsert_from_config(
        self,
        share_id: UUID,
        share_pack_id: UUID,
        job_name: str,
        databricks_job_id: str,
        source_asset: str,
        target_asset: str,
        job_type: str,
        load_strategy: str,
        key_columns: str = "",
        watermark_column: str = "",
        schedule_type: Optional[str] = None,
        cron_expression: str = "",
        cron_timezone: str = "UTC",
        serverless: bool = True,
        cluster_config: Optional[Dict[str, Any]] = None,
        tags: Optional[Dict[str, str]] = None,
        notification_list: NotificationData = None,
        source_schema: Optional[str] = None,
        initial_run_status: Optional[str] = None,
        initial_run_at: Optional[str] = None,
        initial_run_error: Optional[str] = None,
        previous_job_name: Optional[str] = None,
        previous_databricks_job_id: Optional[str] = None,
        previous_load_strategy: Optional[str] = None,
        upgrade_reason: Optional[str] = None,
        created_by: str = "orchestrator",
        job_id: Optional[UUID] = None,
        skip_if_unchanged: bool = True,
    ) -> UUID:
        """Create or update a job in the data model (SCD2 + audit trail).

        Resolves job_id by matching share_id so that different shares
        referencing the same job_name get independent DB rows.

        Args:
            skip_if_unchanged: When False, always insert a new SCD2 version even if
                field values match the current row (used after share-pack UPDATE runs).
        """
        resolved = await self.find_job_row_for_share_and_name(share_id, share_pack_id, job_name)
        if resolved:
            job_id = resolved["job_id"]
            is_update = True
        elif job_id is None:
            job_id = uuid4()
            is_update = False
        else:
            is_update = await self.exists(job_id)
        change_reason = "Updated from share pack provisioning" if is_update else "Provisioned from share pack"
        _notif_default: Any = {} if notification_list is None else notification_list
        fields: Dict[str, Any] = {
            "share_id": share_id,
            "share_pack_id": share_pack_id,
            "job_name": job_name,
            "databricks_job_id": databricks_job_id or "",
            "source_asset": source_asset,
            "target_asset": target_asset,
            "source_schema": source_schema,
            "job_type": job_type,
            "load_strategy": load_strategy,
            "key_columns": key_columns or "",
            "watermark_column": watermark_column or "",
            "schedule_type": schedule_type,
            "cron_expression": cron_expression or "",
            "cron_timezone": cron_timezone or "UTC",
            "serverless": serverless,
            "cluster_config": _normalize_json_data(cluster_config) if cluster_config else None,
            "tags": _normalize_json_data(tags or {}),
            "notification_list": _normalize_json_data(_notif_default),
            "initial_run_status": initial_run_status,
            "initial_run_at": initial_run_at,
            "initial_run_error": initial_run_error,
            "previous_job_name": previous_job_name,
            "previous_databricks_job_id": previous_databricks_job_id,
            "previous_load_strategy": previous_load_strategy,
            "upgrade_reason": upgrade_reason,
            "is_deleted": False,
            "request_source": "share_pack",
        }
        return await self.create_or_update(
            job_id,
            fields,
            created_by,
            change_reason,
            skip_if_unchanged=skip_if_unchanged,
        )

    async def update_initial_run_status_in_place(
        self,
        job_id: UUID,
        status: str,
        run_at: Optional[datetime] = None,
        initial_run_error: Optional[str] = None,
    ) -> None:
        """Update initial-run outcome columns without creating a new SCD2 version.

        Used after polling so provisioning does not expire/insert solely to reflect
        COMPLETED/FAILED. Config changes still go through ``upsert_from_config``.
        """
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                UPDATE deltashare.jobs
                SET initial_run_status = $1,
                    initial_run_at = $2,
                    initial_run_error = $3
                WHERE job_id = $4
                  AND is_current = true
                  AND is_deleted = false
                """,
                status,
                run_at,
                initial_run_error,
                job_id,
            )

    # ── API sync methods ──────────────────────────────────────────────────

    async def create_or_upsert_from_api(
        self,
        job_name: str,
        databricks_job_id: str,
        source_asset: str,
        target_asset: str,
        job_type: str,
        load_strategy: str,
        key_columns: Optional[str] = None,
        watermark_column: Optional[str] = None,
        schedule_type: Optional[str] = None,
        cron_expression: Optional[str] = None,
        cron_timezone: Optional[str] = None,
        serverless: Optional[bool] = None,
        cluster_config: Optional[Dict[str, Any]] = None,
        tags: Optional[Dict[str, str]] = None,
        notification_list: NotificationData = None,
        source_schema: Optional[str] = None,
        created_by: str = "api",
    ) -> UUID:
        """Create or update a job record from direct API call.

        All optional parameters use None = "not provided, carry forward from existing".
        Explicit values (including empty string, empty dict, False) overwrite.
        """
        existing_list = await self.list_by_job_name(job_name)
        if existing_list:
            # Prefer row matching databricks_job_id (handles cross-share duplicates)
            prev = next(
                (r for r in existing_list if str(r.get("databricks_job_id", "")) == str(databricks_job_id)),
                existing_list[0],
            )
            job_id = prev["job_id"]
            change_reason = "Updated via API"
        else:
            prev = {}
            job_id = uuid4()
            change_reason = "Created via API"

        # Carry forward: None means "not provided" → use existing DB value or default
        _key_cols = key_columns if key_columns is not None else (prev.get("key_columns") or "")
        _watermark = watermark_column if watermark_column is not None else (prev.get("watermark_column") or "")
        _sched = schedule_type if schedule_type is not None else prev.get("schedule_type")
        _cron = cron_expression if cron_expression is not None else (prev.get("cron_expression") or "")
        _tz = cron_timezone if cron_timezone is not None else (prev.get("cron_timezone") or "UTC")
        _serverless = serverless if serverless is not None else prev.get("serverless", True)
        _cluster = _normalize_json_data(cluster_config) if cluster_config is not None else prev.get("cluster_config")
        _src_schema = source_schema if source_schema is not None else prev.get("source_schema")
        if tags is not None:
            _tags = _normalize_json_data(tags)
        else:
            _tags = prev.get("tags") or _normalize_json_data({})
        if notification_list is not None:
            _notif = _normalize_json_data(notification_list)
        else:
            _notif = prev.get("notification_list") or _normalize_json_data({})

        fields: Dict[str, Any] = {
            "share_pack_id": prev.get("share_pack_id"),
            "share_id": prev.get("share_id"),
            "job_name": job_name,
            "databricks_job_id": databricks_job_id,
            "source_asset": source_asset,
            "target_asset": target_asset,
            "source_schema": _src_schema,
            "job_type": job_type,
            "load_strategy": load_strategy,
            "key_columns": _key_cols,
            "watermark_column": _watermark,
            "schedule_type": _sched,
            "cron_expression": _cron,
            "cron_timezone": _tz,
            "serverless": _serverless,
            "cluster_config": _cluster,
            "tags": _tags,
            "notification_list": _notif,
            # Carry forward upgrade/initial-run columns
            "initial_run_status": prev.get("initial_run_status"),
            "initial_run_at": prev.get("initial_run_at"),
            "initial_run_error": prev.get("initial_run_error"),
            "previous_job_name": prev.get("previous_job_name"),
            "previous_databricks_job_id": prev.get("previous_databricks_job_id"),
            "previous_load_strategy": prev.get("previous_load_strategy"),
            "upgrade_reason": prev.get("upgrade_reason"),
            "is_deleted": False,
            "request_source": "api",
        }
        return await self.create_or_update(job_id, fields, created_by, change_reason)

    async def update_schedule_from_api(
        self,
        job_name: str,
        databricks_job_id: str,
        cron_expression: Optional[str] = None,
        cron_timezone: Optional[str] = None,
        schedule_type: Optional[str] = None,
        notification_list: Optional[Dict[str, Any]] = None,
        tags: Optional[Dict[str, str]] = None,
        created_by: str = "api",
    ) -> None:
        """Update schedule/notification fields after job API changes.

        All optional params use None = carry-forward from existing DB row.
        """
        existing_list = await self.list_by_job_name(job_name)
        if not existing_list:
            return
        # Prefer row matching databricks_job_id
        prev = next(
            (r for r in existing_list if str(r.get("databricks_job_id", "")) == str(databricks_job_id)),
            existing_list[0],
        )
        job_id = prev[self.entity_id_col]
        current = await self.get_current(job_id)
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
        if cron_timezone is not None:
            fields["cron_timezone"] = cron_timezone
        if schedule_type is not None:
            fields["schedule_type"] = schedule_type
        if notification_list is not None:
            fields["notification_list"] = _normalize_json_data(notification_list)
        if tags is not None:
            fields["tags"] = _normalize_json_data(tags)
        await self.create_or_update(
            job_id,
            fields,
            created_by,
            "Schedule updated via API",
        )

    # ── Query methods ────────────────────────────────────────────────────

    async def list_by_job_name(
        self,
        job_name: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """Get all current job records with this job_name."""
        deleted_filter = "" if include_deleted else "AND is_deleted = false"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.jobs
                WHERE LOWER(job_name) = LOWER($1) AND is_current = true {deleted_filter}
                ORDER BY share_pack_id NULLS LAST
                """,
                job_name,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_job_name_pattern(
        self,
        pattern: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """Get all job records matching a LIKE pattern (for version suffix detection)."""
        deleted_filter = "" if include_deleted else "AND is_deleted = false"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.jobs
                WHERE job_name LIKE $1 AND is_current = true {deleted_filter}
                ORDER BY job_name
                """,
                pattern,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_source_asset(
        self,
        source_asset: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """Get all current job records for a source asset."""
        deleted_filter = "" if include_deleted else "AND is_deleted = false"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.jobs
                WHERE source_asset = $1 AND is_current = true {deleted_filter}
                ORDER BY job_name
                """,
                source_asset,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_source_schema(
        self,
        source_schema: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """Get all current job records expanded from a schema."""
        deleted_filter = "" if include_deleted else "AND is_deleted = false"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.jobs
                WHERE source_schema = $1 AND is_current = true {deleted_filter}
                ORDER BY job_name
                """,
                source_schema,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_target_asset(
        self,
        target_asset: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """Get all current job records for a target asset."""
        deleted_filter = "" if include_deleted else "AND is_deleted = false"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.jobs
                WHERE target_asset = $1 AND is_current = true {deleted_filter}
                ORDER BY job_name
                """,
                target_asset,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_active_by_target_asset_with_share_name(
        self,
        target_asset: str,
    ) -> List[Dict[str, Any]]:
        """Get active job records for a target asset, enriched with share_name via JOIN."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT j.*, s.share_name
                FROM deltashare.jobs j
                LEFT JOIN deltashare.shares s
                    ON s.share_id = j.share_id AND s.is_current = true AND s.is_deleted = false
                WHERE j.target_asset = $1
                  AND j.is_current = true
                  AND j.is_deleted = false
                ORDER BY j.job_name
                """,
                target_asset,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_databricks_job_id(
        self,
        databricks_job_id: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """Get all current job records for a Databricks job ID (cross-share check)."""
        deleted_filter = "" if include_deleted else "AND is_deleted = false"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.jobs
                WHERE databricks_job_id = $1 AND is_current = true {deleted_filter}
                ORDER BY job_name
                """,
                databricks_job_id,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_share_pack(
        self,
        share_pack_id: UUID,
    ) -> List[Dict[str, Any]]:
        """Get all jobs for a share pack."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT * FROM deltashare.jobs
                WHERE share_pack_id = $1 AND is_current = true AND is_deleted = false
                ORDER BY job_name
                """,
                share_pack_id,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_share_id(
        self,
        share_id: UUID,
    ) -> List[Dict[str, Any]]:
        """Get all active jobs for a given share_id."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT * FROM deltashare.jobs
                WHERE share_id = $1 AND is_current = true AND is_deleted = false
                ORDER BY job_name
                """,
                share_id,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def list_by_share_name(
        self,
        share_name: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """Get all active jobs associated with a share, looked up by share name."""
        deleted_filter = "" if include_deleted else "AND j.is_deleted = false"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT j.* FROM deltashare.jobs j
                WHERE j.share_id IN (
                    SELECT DISTINCT share_id FROM deltashare.shares
                    WHERE LOWER(share_name) = LOWER($1)
                      AND is_current = true
                      AND is_deleted = false
                )
                AND j.is_current = true {deleted_filter}
                ORDER BY j.job_name
                """,
                share_name,
            )
            return [_normalize_row(dict(row)) for row in rows]
