"""
Job Configuration Models

Pydantic models for Databricks Jobs integration in share pack YAML/Excel.
Jobs provide merge incremental (SCD1/SCD2) and full refresh sync mechanisms
for tables, views, and entire schemas — complementing DLT pipelines.
"""

from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Union

from dbrx_api.jobs.email_notification_types import normalize_email_notification_types
from dbrx_api.jobs.email_notification_types import normalize_notification_dict_keys
from pydantic import BaseModel
from pydantic import Field
from pydantic import field_validator
from pydantic import model_validator


def _normalize_scd_type(v: str) -> str:
    """Normalize scd_type value: '1' -> 'scd1', '2' -> 'scd2', 'full_refresh' -> 'full_refresh'."""
    v = v.strip().lower()
    if v == "1" or v == "scd1":
        return "scd1"
    if v == "2" or v == "scd2":
        return "scd2"
    if v == "full_refresh":
        return "full_refresh"
    raise ValueError(f"scd_type must be '1', '2', or 'full_refresh', got '{v}'")


# ════════════════════════════════════════════════════════════════════════════
# Object Override (per-object config within schema-level jobs)
# ════════════════════════════════════════════════════════════════════════════


class ObjectOverride(BaseModel):
    """Per-object config override within a schema-level job.

    When source_asset is 2-tier (schema), all objects default to full_refresh.
    Use object_overrides to specify incremental config for specific objects.
    """

    name: str  # 3-tier: catalog.schema.table
    scd_type: str = Field(..., alias="load_strategy")  # 1 | 2 | full_refresh (accepts load_strategy too)

    class Config:
        populate_by_name = True  # Allow both 'scd_type' and 'load_strategy'

    key_columns: Optional[str] = None  # Comma-separated (required for scd1/scd2)
    watermark_column: Optional[str] = None  # sequence_by column (required for scd1/scd2)

    @field_validator("name")
    @classmethod
    def validate_name_is_3_tier(cls, v: str) -> str:
        """Object override name must be a 3-tier fully qualified name."""
        v = v.strip()
        parts = v.split(".")
        if len(parts) != 3:
            raise ValueError(
                f"Object override name '{v}' must be 3-tier (catalog.schema.table), " f"got {len(parts)} part(s)"
            )
        if any(not p.strip() for p in parts):
            raise ValueError(f"Object override name '{v}' contains empty segment(s)")
        return v

    @field_validator("scd_type")
    @classmethod
    def validate_scd_type(cls, v: str) -> str:
        """Validate and normalize scd_type value."""
        return _normalize_scd_type(v)

    @model_validator(mode="after")
    def validate_keys_for_incremental(self):
        """key_columns and watermark_column required for scd1/scd2."""
        if self.scd_type in ("scd1", "scd2"):
            if not self.key_columns or not self.key_columns.strip():
                raise ValueError(f"Object override '{self.name}': key_columns required for scd_type='{self.scd_type}'")
            if not self.watermark_column or not self.watermark_column.strip():
                raise ValueError(
                    f"Object override '{self.name}': watermark_column required for scd_type='{self.scd_type}'"
                )
        return self


# ════════════════════════════════════════════════════════════════════════════
# Job Configuration
# ════════════════════════════════════════════════════════════════════════════


class JobConfig(BaseModel):
    """Job configuration for a share — mirrors PipelineConfig structure.

    Supports:
    - 3-tier source_asset (table/view): merge incremental or full refresh
    - 2-tier source_asset (schema): auto-discover all objects, full refresh by default
    - object_overrides: per-object incremental config within schema-level jobs
    - reuse: attach an existing Databricks job (no modifications)
    """

    job_name_prefix: str  # Job name = {prefix}_{schema}_{object_name}
    source_asset: Optional[str] = None  # 2-tier (schema) or 3-tier (table/view)
    target_asset: Optional[str] = None  # Override target table name (defaults to last part of source)
    description: Optional[str] = Field(default="", alias="comment")  # Job description (accepts both)
    scd_type: Optional[str] = Field(
        default=None, alias="load_strategy"
    )  # 1 | 2 | full_refresh (accepts load_strategy too)
    key_columns: Optional[str] = None  # Comma-separated (required for scd_type 1/2)
    watermark_column: Optional[str] = None  # sequence_by column (required for scd_type 1/2)
    object_overrides: List[ObjectOverride] = Field(default_factory=list)  # Per-object config for schema jobs

    # Schedule (same format as PipelineConfig)
    schedule: Optional[Union["CronSchedule", str, Dict[str, Any]]] = None  # noqa: F821

    # Notifications — APPEND-ONLY: merges with existing, never replaces
    notification: List[str] = Field(default_factory=list)  # Email/AD group list
    notification_type: List[str] = Field(default_factory=lambda: ["failure", "success"])
    notification_to_add: Optional[Union[List[str], Dict[str, List[str]]]] = Field(
        default=None,
        description="Emails to append. List (uses notification_type) or dict: {on_success: [...]}",
    )
    notification_to_remove: Optional[Union[List[str], Dict[str, List[str]]]] = Field(
        default=None,
        description="Emails to remove. List (uses notification_type) or dict: {on_failure: [...]}",
    )

    # Tags — APPEND-ONLY: merges with existing, never replaces
    tags: Dict[str, str] = Field(default_factory=dict)  # Key-value tags
    tags_to_remove: List[str] = Field(default_factory=list)  # Explicit tag key removal (UPDATE)

    # Compute
    serverless: bool = True  # Use serverless compute (default: True)
    cluster_config: Optional[Dict[str, Any]] = None  # Cluster config when serverless=False

    # Target overrides (fall back to share-level delta_share config)
    ext_catalog_name: Optional[str] = None  # Override target catalog
    ext_schema_name: Optional[str] = None  # Override target schema

    # Reuse existing job
    reuse: bool = False  # Attach existing Databricks job to this share (no modifications)

    class Config:
        populate_by_name = True  # Allow both 'description' and 'comment'

    @field_validator("job_name_prefix")
    @classmethod
    def validate_job_name_prefix(cls, v: str) -> str:
        """Validate job name prefix is not empty."""
        if not v or not v.strip():
            raise ValueError("job_name_prefix cannot be empty")
        return v.strip()

    @field_validator("source_asset")
    @classmethod
    def validate_source_asset(cls, v: Optional[str]) -> Optional[str]:
        """Validate source_asset is 2-tier or 3-tier."""
        if v is None:
            return None
        v = v.strip()
        if not v:
            raise ValueError("source_asset cannot be empty string")
        parts = v.split(".")
        if len(parts) < 2 or len(parts) > 3:
            raise ValueError(
                f"source_asset '{v}' must be 2-tier (catalog.schema) or "
                f"3-tier (catalog.schema.table), got {len(parts)} part(s)"
            )
        if any(not p.strip() for p in parts):
            raise ValueError(f"source_asset '{v}' contains empty segment(s)")
        return v

    @field_validator("scd_type")
    @classmethod
    def validate_scd_type(cls, v: Optional[str]) -> Optional[str]:
        """Validate and normalize scd_type if provided."""
        if v is None:
            return None
        return _normalize_scd_type(v)

    @model_validator(mode="after")
    def normalize_notification_type_values(self) -> "JobConfig":
        """Normalize ``notification_type`` to ``on_*`` (runs for defaults and user input)."""
        try:
            normalized = normalize_email_notification_types(self.notification_type)
        except ValueError as exc:
            raise ValueError(str(exc)) from exc
        self.notification_type = normalized
        return self

    @field_validator("notification_to_add")
    @classmethod
    def validate_notification_to_add(
        cls, v: Optional[Union[List[str], Dict[str, List[str]]]]
    ) -> Optional[Union[List[str], Dict[str, List[str]]]]:
        """Validate notification_to_add. Accepts list or dict keyed by event type (short or on_* keys)."""
        if v is None:
            return v
        if isinstance(v, dict):
            try:
                return normalize_notification_dict_keys(v)
            except ValueError as exc:
                raise ValueError(str(exc)) from exc
        return v

    @field_validator("notification_to_remove")
    @classmethod
    def validate_notification_to_remove(
        cls, v: Optional[Union[List[str], Dict[str, List[str]]]]
    ) -> Optional[Union[List[str], Dict[str, List[str]]]]:
        """Validate notification_to_remove. Accepts list or dict keyed by event type (short or on_* keys)."""
        if v is None:
            return v
        if isinstance(v, dict):
            try:
                return normalize_notification_dict_keys(v)
            except ValueError as exc:
                raise ValueError(str(exc)) from exc
        return v

    @field_validator("schedule")
    @classmethod
    def validate_schedule(
        cls, v: Optional[Union[Any, str, Dict[str, Any]]]
    ) -> Optional[Union[Any, str, Dict[str, Any]]]:
        """Validate schedule format — supports CronSchedule dict or action dict."""
        if v is None:
            return v
        if isinstance(v, str):
            raise ValueError(
                f"Jobs do not support continuous mode (got schedule='{v}'). "
                "Use a cron schedule dict: {cron: '...', timezone: '...'}"
            )
        if isinstance(v, dict):
            # Allow {cron: "...", timezone: "..."} or {action: "remove"|"pause"}
            if "action" in v:
                action = str(v["action"]).strip().lower()
                if action not in ("remove", "pause"):
                    raise ValueError(f"Invalid schedule.action '{action}'. Only 'remove' or 'pause' is supported.")
            elif "cron" not in v:
                raise ValueError("Schedule dict must contain 'cron' key or 'action' key")
        return v

    @model_validator(mode="after")
    def validate_reuse_relaxes_all(self) -> "JobConfig":
        """When reuse=True, skip all other validations — job config comes from Databricks."""
        if self.reuse:
            return self

        # Auto-detect scd_type
        if self.source_asset:
            is_schema = len(self.source_asset.split(".")) == 2

            if is_schema:
                # Schema-level: default to full_refresh (object_overrides handle per-object)
                if self.scd_type is None:
                    self.scd_type = "full_refresh"
            else:
                # 3-tier: auto-detect based on keys/watermark presence
                if self.scd_type is None:
                    if self.key_columns and self.watermark_column:
                        # Has keys + watermark but no explicit scd_type: default to scd1
                        self.scd_type = "scd1"
                    else:
                        self.scd_type = "full_refresh"

        return self

    @model_validator(mode="after")
    def validate_incremental_requires_keys_and_watermark(self) -> "JobConfig":
        """scd1/scd2 require both key_columns and watermark_column."""
        if self.reuse:
            return self

        if self.scd_type in ("scd1", "scd2"):
            if not self.key_columns or not self.key_columns.strip():
                raise ValueError(f"Job '{self.job_name_prefix}': key_columns required for scd_type='{self.scd_type}'")
            if not self.watermark_column or not self.watermark_column.strip():
                raise ValueError(
                    f"Job '{self.job_name_prefix}': watermark_column required for scd_type='{self.scd_type}'"
                )
        return self

    @model_validator(mode="after")
    def validate_object_overrides_for_schema_only(self) -> "JobConfig":
        """object_overrides only allowed when source_asset is 2-tier (schema)."""
        if self.reuse:
            return self

        if self.object_overrides and self.source_asset:
            parts = self.source_asset.split(".")
            if len(parts) != 2:
                raise ValueError(
                    f"Job '{self.job_name_prefix}': object_overrides only allowed when "
                    f"source_asset is 2-tier (schema), got 3-tier '{self.source_asset}'"
                )
            # Validate each override name starts with the schema prefix
            prefix = self.source_asset + "."
            for override in self.object_overrides:
                if not override.name.startswith(prefix):
                    raise ValueError(
                        f"Job '{self.job_name_prefix}': object_override '{override.name}' "
                        f"must be within schema '{self.source_asset}' "
                        f"(expected prefix '{prefix}')"
                    )
        return self

    @model_validator(mode="after")
    def validate_source_asset_required_unless_reuse(self) -> "JobConfig":
        """source_asset is required unless reuse=True."""
        if self.reuse:
            return self
        if self.source_asset is None:
            raise ValueError(
                f"Job '{self.job_name_prefix}': source_asset is required. "
                "Use 2-tier (catalog.schema) for schema-level or "
                "3-tier (catalog.schema.table) for object-level."
            )
        return self

    @model_validator(mode="after")
    def auto_populate_cluster_defaults(self) -> "JobConfig":
        """Auto-populate cluster_config with defaults when serverless=False."""
        if self.reuse:
            return self
        if not self.serverless and self.cluster_config is None:
            self.cluster_config = {
                "spark_version": "15.4.x-scala2.12",
                "node_type_id": "Standard_D4s_v3",
                "driver_node_type_id": "Standard_D4s_v3",
                "autoscale": {"min_workers": 1, "max_workers": 5},
            }
        return self
