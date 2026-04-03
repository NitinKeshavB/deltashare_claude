"""
Pipeline Repository

Repository for Databricks pipeline CRUD operations with SCD Type 2 tracking.
"""

from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Union
from uuid import UUID
from uuid import uuid4

import asyncpg
from dbrx_api.workflow.db.pipeline_notification_structured import NOTIFICATION_STRUCTURED_KEYS
from dbrx_api.workflow.db.repository_base import BaseRepository
from dbrx_api.workflow.db.scd2 import _normalize_row

NotificationData = Union[List[str], Dict[str, List[str]], None]


def _normalize_schedule_notification_list_for_db(data: NotificationData) -> Any:
    """Normalize ``notification_list`` from job/schedule snapshots; keeps ``on_start``."""
    if data is None:
        return _normalize_json_data({})
    if isinstance(data, list):
        return _normalize_json_data(data)
    if isinstance(data, dict):
        structured = {k: list(data.get(k) or []) for k in NOTIFICATION_STRUCTURED_KEYS}
        return _normalize_json_data(structured)
    return _normalize_json_data(data)


def _normalize_notification_list_for_db(data: NotificationData) -> Any:
    """Sanitize ``on_*`` payloads for ``notification_list`` (includes ``on_start`` when present)."""
    from dbrx_api.workflow.db.pipeline_notification_structured import notification_list_for_pipeline_db

    if data is None:
        return _normalize_json_data({})
    sanitized = notification_list_for_pipeline_db(data)
    if sanitized is None:
        return _normalize_json_data({})
    return _normalize_json_data(sanitized)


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
        source_table: str,
        target_table: str,
        scd_type: str = "2",
        key_columns: str = "",
        schedule_type: str = "CRON",
        cron_expression: str = "",
        timezone: str = "UTC",
        serverless: bool = False,
        cluster_config: Optional[Dict[str, Any]] = None,
        tags: Dict[str, str] = None,
        notification_emails: NotificationData = None,
        created_by: str = "orchestrator",
        databricks_job_id: Optional[str] = None,
        pre_continuous_serverless: Optional[bool] = None,
        pre_continuous_cluster_config: Optional[Dict[str, Any]] = None,
    ) -> UUID:
        """Create a new pipeline from provisioning.

        When multiple shares reference the same Databricks pipeline, each share
        gets its own independent DB row (distinct pipeline_id).  This ensures
        SCD2 versioning is scoped per-share and deleting one share's record
        does not expire the other share's active row.
        """
        existing = await self.list_by_pipeline_name(pipeline_name)
        if existing:
            same_share = [r for r in existing if r.get("share_id") == share_id]
            if same_share:
                pipeline_id = same_share[0]["pipeline_id"]
        else:
            deleted = await self.list_by_pipeline_name(pipeline_name, include_deleted=True)
            if deleted:
                same_share_deleted = [r for r in deleted if r.get("share_id") == share_id]
                if same_share_deleted:
                    pipeline_id = same_share_deleted[0]["pipeline_id"]

        _notif_default: Any = {} if notification_emails is None else notification_emails
        fields: Dict[str, Any] = {
            "share_id": share_id,
            "share_pack_id": share_pack_id,
            "pipeline_name": pipeline_name,
            "databricks_pipeline_id": databricks_pipeline_id,
            "databricks_job_id": databricks_job_id or "",
            "source_table": source_table,
            "target_table": target_table,
            "scd_type": scd_type,
            "key_columns": key_columns,
            "schedule_type": schedule_type,
            "cron_expression": cron_expression,
            "cron_timezone": timezone,
            "serverless": serverless,
            "cluster_config": _normalize_json_data(cluster_config) if cluster_config else None,
            "tags": _normalize_json_data(tags or {}),
            "notification_list": _normalize_notification_list_for_db(_notif_default),
            "is_deleted": False,
            "request_source": "share_pack",
        }
        # Preserve continuous API snapshot on share-pack updates (SCD2 INSERT only lists these if present).
        current_row = await self.get_current(pipeline_id)
        if current_row:
            fields["pre_continuous_serverless"] = current_row.get("pre_continuous_serverless")
            fields["pre_continuous_cluster_config"] = current_row.get("pre_continuous_cluster_config")
        elif pre_continuous_serverless is not None or pre_continuous_cluster_config is not None:
            if pre_continuous_serverless is not None:
                fields["pre_continuous_serverless"] = pre_continuous_serverless
            if pre_continuous_cluster_config is not None:
                fields["pre_continuous_cluster_config"] = _normalize_json_data(pre_continuous_cluster_config)

        return await self.create_or_update(pipeline_id, fields, created_by, "Provisioned from share pack")

    async def upsert_from_config(
        self,
        share_id: UUID,
        share_pack_id: UUID,
        pipeline_name: str,
        databricks_pipeline_id: str,
        source_table: str,
        target_table: str,
        scd_type: str = "2",
        key_columns: str = "",
        schedule_type: str = "CRON",
        cron_expression: str = "",
        timezone: str = "UTC",
        serverless: bool = False,
        cluster_config: Optional[Dict[str, Any]] = None,
        tags: Optional[Dict[str, str]] = None,
        notification_emails: NotificationData = None,
        created_by: str = "orchestrator",
        pipeline_id: Optional[UUID] = None,
        databricks_job_id: Optional[str] = None,
        change_reason: Optional[str] = None,
    ) -> UUID:
        """Create or update a pipeline in the data model (SCD2 + audit trail).

        When resolving pipeline_id, we always match by share_id so that
        different shares referencing the same pipeline_name get independent
        DB rows (distinct pipeline_id values).
        """
        if pipeline_id is None:
            existing_list = await self.list_by_share_pack(share_pack_id)
            match = next(
                (
                    r
                    for r in existing_list
                    if (r.get("pipeline_name") or "").lower() == pipeline_name.lower()
                    and r.get("share_id") == share_id
                ),
                None,
            )
            if not match:
                all_records = await self.list_by_pipeline_name(pipeline_name)
                same_share = [r for r in all_records if r.get("share_id") == share_id]
                match = same_share[0] if same_share else None
            if not match:
                deleted_records = await self.list_by_pipeline_name(pipeline_name, include_deleted=True)
                same_share_deleted = [r for r in deleted_records if r.get("share_id") == share_id]
                match = same_share_deleted[0] if same_share_deleted else None
            pipeline_id = match["pipeline_id"] if match else uuid4()
            is_update = match is not None
        else:
            is_update = await self.exists(pipeline_id)
        resolved_change_reason = (
            change_reason
            if change_reason is not None
            else ("Updated from share pack provisioning" if is_update else "Provisioned from share pack")
        )
        _notif_default: Any = {} if notification_emails is None else notification_emails
        fields: Dict[str, Any] = {
            "share_id": share_id,
            "share_pack_id": share_pack_id,
            "pipeline_name": pipeline_name,
            "databricks_pipeline_id": databricks_pipeline_id,
            "databricks_job_id": databricks_job_id or "",
            "source_table": source_table,
            "target_table": target_table,
            "scd_type": scd_type,
            "key_columns": key_columns,
            "schedule_type": schedule_type,
            "cron_expression": cron_expression,
            "cron_timezone": timezone,
            "serverless": serverless,
            "cluster_config": _normalize_json_data(cluster_config) if cluster_config else None,
            "tags": _normalize_json_data(tags or {}),
            "notification_list": _normalize_notification_list_for_db(_notif_default),
            "is_deleted": False,
            "request_source": "share_pack",
        }
        if is_update:
            current_row = await self.get_current(pipeline_id)
            if current_row:
                fields["pre_continuous_serverless"] = current_row.get("pre_continuous_serverless")
                fields["pre_continuous_cluster_config"] = current_row.get("pre_continuous_cluster_config")

        return await self.create_or_update(pipeline_id, fields, created_by, resolved_change_reason)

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
                WHERE LOWER(pipeline_name) = LOWER($1) AND is_current = true {deleted_filter}
                ORDER BY share_pack_id NULLS LAST
                """,
                pipeline_name,
            )
            return [_normalize_row(dict(row)) for row in rows]

    async def is_share_pack_managed(
        self,
        pipeline_name: str,
        databricks_pipeline_id: Optional[str] = None,
    ) -> bool:
        """True when the workflow DB row for this pipeline is tied to a share pack.

        API-created pipelines have ``share_pack_id`` NULL; provisioned share packs set it.
        """
        rows = await self.list_by_pipeline_name(pipeline_name)
        if not rows:
            return False
        row: Dict[str, Any] = rows[0]
        if databricks_pipeline_id:
            for r in rows:
                rid = r.get("databricks_pipeline_id")
                if rid is not None and str(rid).strip() == str(databricks_pipeline_id).strip():
                    row = r
                    break
        return row.get("share_pack_id") is not None

    async def create_or_upsert_from_api(
        self,
        pipeline_name: str,
        databricks_pipeline_id: str,
        source_table: Optional[str] = None,
        target_table: Optional[str] = None,
        schedule_type: Optional[str] = None,
        cron_expression: Optional[str] = None,
        timezone: Optional[str] = None,
        serverless: Optional[bool] = None,
        cluster_config: Optional[Dict[str, Any]] = None,
        key_columns: Optional[str] = None,
        scd_type: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None,
        notification_emails: NotificationData = None,
        created_by: str = "api",
    ) -> UUID:
        """Create or update a pipeline record from direct API/APIM.

        All optional parameters use None = "not provided, carry forward from existing".
        Explicit values (including empty string, empty dict, False) overwrite.
        This is used after any Databricks pipeline mutation to keep the DB in sync.
        """
        existing_list = await self.list_by_pipeline_name(pipeline_name)
        if existing_list:
            # Prefer row matching databricks_pipeline_id to handle duplicates correctly
            prev = next(
                (r for r in existing_list if str(r.get("databricks_pipeline_id", "")) == str(databricks_pipeline_id)),
                existing_list[0],
            )
            pipeline_id = prev["pipeline_id"]
            # Preserve canonical name from DB (not the API caller's casing)
            pipeline_name = prev.get("pipeline_name", pipeline_name)
            change_reason = "Updated via API"
        else:
            prev = {}
            pipeline_id = uuid4()
            change_reason = "Created via API"

        # Carry forward: None means "not provided" → use existing DB value or default.
        _source = source_table if source_table is not None else (prev.get("source_table") or pipeline_name)
        _target = target_table if target_table is not None else (prev.get("target_table") or pipeline_name)
        _scd = scd_type if scd_type is not None else (prev.get("scd_type") or "2")
        _keys = key_columns if key_columns is not None else (prev.get("key_columns") or "")
        _sched = schedule_type if schedule_type is not None else (prev.get("schedule_type") or "CRON")
        _cron = cron_expression if cron_expression is not None else (prev.get("cron_expression") or "")
        _tz = timezone if timezone is not None else (prev.get("cron_timezone") or "UTC")
        _serverless = serverless if serverless is not None else prev.get("serverless", False)
        _cluster = _normalize_json_data(cluster_config) if cluster_config is not None else prev.get("cluster_config")
        if tags is not None:
            _tags = _normalize_json_data(tags)
        else:
            _tags_prev = prev.get("tags")
            _tags = _normalize_json_data(_tags_prev) if _tags_prev is not None else _normalize_json_data({})
        _notif_src: NotificationData = (
            notification_emails if notification_emails is not None else prev.get("notification_list")
        )
        _notif = _normalize_notification_list_for_db(_notif_src)

        fields: Dict[str, Any] = {
            "share_pack_id": prev.get("share_pack_id"),
            "share_id": prev.get("share_id"),
            "pipeline_name": pipeline_name,
            "databricks_pipeline_id": databricks_pipeline_id,
            "databricks_job_id": prev.get("databricks_job_id"),
            "source_table": _source,
            "target_table": _target,
            "scd_type": _scd,
            "key_columns": _keys,
            "schedule_type": _sched,
            "cron_expression": _cron,
            "cron_timezone": _tz,
            "serverless": _serverless,
            "cluster_config": _cluster,
            "tags": _tags,
            "notification_list": _notif,
            "pre_continuous_serverless": prev.get("pre_continuous_serverless"),
            "pre_continuous_cluster_config": prev.get("pre_continuous_cluster_config"),
            "is_deleted": False,
            "request_source": "api",
        }
        return await self.create_or_update(pipeline_id, fields, created_by, change_reason)

    async def get_pre_continuous_snapshot(
        self,
        pipeline_name: str,
    ) -> tuple[Optional[bool], Optional[Dict[str, Any]]]:
        """Return snapshot (serverless, cluster_config) saved before continuous=true; (None, None) if no row."""
        existing_list = await self.list_by_pipeline_name(pipeline_name)
        if not existing_list:
            return None, None
        row = existing_list[0]
        srv: Optional[bool] = row.get("pre_continuous_serverless")
        cc_raw = row.get("pre_continuous_cluster_config")
        if cc_raw is None:
            return srv, None
        if isinstance(cc_raw, dict):
            return srv, cc_raw
        return srv, dict(cc_raw) if hasattr(cc_raw, "keys") else None

    async def save_pre_continuous_snapshot(
        self,
        pipeline_name: str,
        pre_serverless: bool,
        pre_cluster_config: Optional[Dict[str, Any]],
        created_by: str,
    ) -> UUID:
        """Persist compute model before switching pipeline to continuous (API flow)."""
        existing_list = await self.list_by_pipeline_name(pipeline_name)
        if not existing_list:
            raise ValueError(f"No workflow DB row for pipeline '{pipeline_name}'")
        row0 = existing_list[0]
        pipeline_id = row0["pipeline_id"]
        current = await self.get_current(pipeline_id)
        if not current:
            raise ValueError(f"No current version for pipeline '{pipeline_name}'")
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
        fields["pre_continuous_serverless"] = pre_serverless
        if pre_serverless:
            fields["pre_continuous_cluster_config"] = None
        else:
            fields["pre_continuous_cluster_config"] = (
                _normalize_json_data(pre_cluster_config) if pre_cluster_config else None
            )
        return await self.create_or_update(
            pipeline_id,
            fields,
            created_by,
            "Save pre-continuous compute snapshot (API)",
        )

    async def clear_pre_continuous_snapshot(self, pipeline_name: str, created_by: str) -> None:
        """Clear snapshot after restoring compute (continuous=false API flow)."""
        existing_list = await self.list_by_pipeline_name(pipeline_name)
        if not existing_list:
            return
        row0 = existing_list[0]
        pipeline_id = row0["pipeline_id"]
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
        fields["pre_continuous_serverless"] = None
        fields["pre_continuous_cluster_config"] = None
        await self.create_or_update(
            pipeline_id,
            fields,
            created_by,
            "Clear pre-continuous compute snapshot (API)",
        )

    async def update_schedule_from_api(
        self,
        pipeline_name: str,
        databricks_job_id: str,
        cron_expression: Optional[str] = None,
        timezone_str: Optional[str] = None,
        schedule_type: Optional[str] = None,
        notification_list: Optional[Dict[str, Any]] = None,
        tags: Optional[Dict[str, str]] = None,
        created_by: str = "api",
    ) -> None:
        """Update schedule fields after schedule API or Databricks schedule changes.

        Applies to any pipeline row with this name (API- or share-pack–created).
        All optional params use None = carry-forward from existing DB row.
        """
        existing_list = await self.list_by_pipeline_name(pipeline_name)
        if not existing_list:
            return
        pipeline_id = existing_list[0][self.entity_id_col]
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
        if schedule_type is not None:
            fields["schedule_type"] = schedule_type
        if notification_list is not None:
            fields["notification_list"] = _normalize_schedule_notification_list_for_db(notification_list)
        if tags is not None:
            fields["tags"] = _normalize_json_data(tags)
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
                    WHERE LOWER(share_name) = LOWER($1)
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

    async def list_by_target_table(
        self,
        target_table: str,
        include_deleted: bool = False,
    ) -> List[Dict[str, Any]]:
        """Get current pipeline records for this target (case-insensitive full FQN or short name).

        Used for pre-flight validation to detect if another pipeline already writes
        to the same target asset (across all shares).
        """
        deleted_filter = "" if include_deleted else "AND is_deleted = false"
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT * FROM deltashare.{self.table}
                WHERE LOWER(target_table) = LOWER($1)
                  AND is_current = true
                  {deleted_filter}
                ORDER BY pipeline_name
                """,
                target_table,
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
