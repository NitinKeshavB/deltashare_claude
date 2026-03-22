"""
Share Pack Configuration Models

Pydantic models matching the canonical YAML structure from WORKFLOW_MVP_PLAN.md Section 1.
These models are used for both YAML and Excel parsing.
"""

from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Union

from pydantic import BaseModel
from pydantic import Field
from pydantic import field_validator
from pydantic import model_validator

# ════════════════════════════════════════════════════════════════════════════
# Metadata Section
# ════════════════════════════════════════════════════════════════════════════


class SharePackMetadata(BaseModel):
    """Share pack metadata (tenant, project, request context)."""

    # ── Required fields (must be in every share pack YAML) ──────────────
    requestor: str  # Email of person submitting
    business_line: str = Field(alias="tenant")  # Must match onboarded tenant_name; accepts 'tenant' or 'business_line'
    delta_share_region: str  # AM or EMEA (must match onboarded region)
    workspace_url: str  # Must match registered tenant_region workspace_url
    servicenow_ticket: str = Field(alias="servicenow")  # ServiceNow ticket
    approver_status: str = "approved"  # approved | declined | request_more_info | pending
    strategy: str = "NEW"  # NEW | UPDATE | DELETE

    # ── Optional fields (auto-populated from tenant/project DB if omitted) ─
    project_name: Optional[str] = None  # Resolves to project under tenant
    description: Optional[str] = None  # Share pack description
    client: Optional[str] = None  # Client name
    configurator: Optional[str] = None  # AD group or emails (from project if omitted)
    approver: Optional[str] = None  # AD group or emails (from project if omitted)
    executive_team: Optional[str] = None  # AD group or emails (from tenant if omitted)
    contact_email: Optional[str] = None  # Defaults to requestor if omitted
    version: str = "1.0"
    last_updated: Optional[str] = None

    class Config:
        populate_by_name = True  # Allow both 'servicenow_ticket' and 'servicenow'

    @field_validator("workspace_url")
    @classmethod
    def validate_workspace_url(cls, v: str) -> str:
        """Validate workspace URL is HTTPS."""
        if not v.startswith("https://"):
            raise ValueError("workspace_url must be a valid HTTPS URL")
        return v.strip().rstrip("/")

    @field_validator("delta_share_region")
    @classmethod
    def validate_region(cls, v: str) -> str:
        """Validate region is AM or EMEA."""
        v_upper = v.upper()
        if v_upper not in ("AM", "EMEA"):
            raise ValueError("delta_share_region must be AM or EMEA")
        return v_upper

    @field_validator("strategy")
    @classmethod
    def validate_strategy(cls, v: Optional[str]) -> str:
        """Validate strategy is NEW, UPDATE, or DELETE. Default NEW when omitted or empty."""
        if not v or not str(v).strip():
            return "NEW"
        v_upper = str(v).strip().upper()
        if v_upper not in ("NEW", "UPDATE", "DELETE"):
            raise ValueError("strategy must be NEW, UPDATE, or DELETE")
        return v_upper

    @field_validator("approver_status")
    @classmethod
    def validate_approver_status(cls, v: str) -> str:
        """Validate approver status."""
        v_lower = v.lower()
        if v_lower not in ("approved", "declined", "request_more_info", "pending"):
            raise ValueError("approver_status must be approved, declined, request_more_info, or pending")
        return v_lower

    @field_validator("project_name", "description", "client")
    @classmethod
    def validate_optional_string_fields(cls, v: Optional[str], info) -> Optional[str]:
        """Strip and validate length for optional metadata fields; empty string becomes None."""
        if v is None:
            return None
        s = str(v).strip()
        if not s:
            return None
        field_name = info.field_name
        max_len = {"project_name": 255, "description": 2000, "client": 255}.get(field_name, 500)
        if len(s) > max_len:
            raise ValueError(f"{field_name} must be at most {max_len} characters (got {len(s)})")
        return s

    @field_validator("requestor", "contact_email", "configurator", "approver", "executive_team")
    @classmethod
    def validate_email_or_ad_group(cls, v: str, info) -> str:
        """
        Comprehensive validation for email addresses or AD group names.

        Accepts:
        - Valid email addresses (user@domain.com)
        - AD group names (may or may not contain @)
        - Comma-separated values of the above
        """
        import re

        if not v or not v.strip():
            raise ValueError(f"{info.field_name} cannot be empty")

        # Handle comma-separated values
        entries = [entry.strip() for entry in v.split(",")]

        for entry in entries:
            if not entry:
                raise ValueError(f"{info.field_name} contains empty value in comma-separated list")

            # If it contains @, validate as email
            if "@" in entry:
                # Email validation
                try:
                    local, domain = entry.rsplit("@", 1)
                except ValueError:
                    raise ValueError(f"Invalid email format in {info.field_name}: {entry}")

                if not local or not domain:
                    raise ValueError(f"Invalid email format (empty local or domain) in {info.field_name}: {entry}")

                # Check domain has at least one dot
                if "." not in domain:
                    raise ValueError(f"Invalid email domain (missing .) in {info.field_name}: {entry}")

                # Check TLD is at least 2 characters
                tld = domain.rsplit(".", 1)[-1]
                if len(tld) < 2:
                    raise ValueError(f"Invalid email TLD (too short) in {info.field_name}: {entry}")

                # Validate common email provider domains to catch typos
                common_providers = {
                    "gmail": "gmail.com",
                    "yahoo": "yahoo.com",
                    "ymail": "ymail.com",
                    "outlook": "outlook.com",
                    "hotmail": "hotmail.com",
                }

                domain_lower = domain.lower()
                for provider, expected_domain in common_providers.items():
                    if domain_lower.startswith(provider + ".") and domain_lower != expected_domain:
                        raise ValueError(
                            f"Invalid email domain in {info.field_name}: {entry} "
                            f"(did you mean {local}@{expected_domain}?)"
                        )

                # Validate local part (before @) contains only valid characters
                if not re.match(r"^[a-zA-Z0-9._+-]+$", local):
                    raise ValueError(f"Invalid email local part in {info.field_name}: {entry}")

            else:
                # AD group name validation (no @ symbol)
                # AD groups can contain letters, numbers, hyphens, underscores, spaces, dots
                if not re.match(r"^[a-zA-Z0-9._\s-]+$", entry):
                    raise ValueError(
                        f"Invalid AD group name in {info.field_name}: {entry} "
                        f"(must contain only letters, numbers, dots, hyphens, underscores, spaces)"
                    )

                # Must be at least 2 characters
                if len(entry) < 2:
                    raise ValueError(f"AD group name too short in {info.field_name}: {entry}")

        return v

    @field_validator("servicenow_ticket")
    @classmethod
    def validate_servicenow_ticket(cls, v: str) -> str:
        """Validate ServiceNow ticket is provided."""
        if not v or not v.strip():
            raise ValueError("ServiceNow ticket number or link is required")
        return v.strip()


# ════════════════════════════════════════════════════════════════════════════
# Recipient Section
# ════════════════════════════════════════════════════════════════════════════


class RecipientConfig(BaseModel):
    """Recipient configuration (D2D or D2O)."""

    name: str  # Unique recipient name
    type: str  # D2D or D2O
    recipient: Optional[
        str
    ] = None  # Recipient email (optional, for identification only, not used as point of contact)
    description: Optional[str] = Field(
        default="", alias="comment"
    )  # Recipient description/comment (accepts both 'description' and 'comment')
    recipient_databricks_org: str = ""  # Databricks org/metastore ID (required for D2D)

    # IP Management - Two approaches (D2O only):
    # Approach 1: Declarative - specify complete desired state (for UPDATE strategy)
    recipient_ips: List[str] = Field(default_factory=list)  # Complete list of IPs that should exist

    # Approach 2: Explicit - specify incremental changes (for NEW strategy and UPDATE strategy)
    recipient_ips_to_add: List[str] = Field(default_factory=list)  # IPs to add (incremental)
    recipient_ips_to_remove: List[str] = Field(default_factory=list)  # IPs to remove (incremental)

    token_expiry: Optional[int] = None  # D2O only. None = not specified, 0 = expire immediately, >0 = custom value
    token_expiry_unit: Optional[str] = None  # "seconds", "minutes", "hours", or "days" (default: days)
    token_rotation: Optional[bool] = None  # None = not specified, True = rotate, False = no rotation

    class Config:
        populate_by_name = True  # Allow both 'description' and 'comment' to populate the field

    @field_validator("type")
    @classmethod
    def validate_type(cls, v: str) -> str:
        """Validate recipient type is D2D or D2O."""
        v_upper = v.upper()
        if v_upper not in ("D2D", "D2O"):
            raise ValueError("type must be D2D or D2O")
        return v_upper

    @field_validator("recipient")
    @classmethod
    def validate_recipient_email(cls, v: str) -> str:
        """Validate recipient email."""
        if "@" not in v:
            raise ValueError(f"Invalid recipient email: {v}")
        return v

    @field_validator("token_expiry")
    @classmethod
    def validate_token_expiry(cls, v: Optional[int]) -> Optional[int]:
        """Validate token expiry is non-negative."""
        if v is not None and v < 0:
            raise ValueError("token_expiry must be non-negative (0 = expire immediately, >0 = custom expiry)")
        return v

    @field_validator("token_expiry_unit")
    @classmethod
    def validate_token_expiry_unit(cls, v: Optional[str]) -> Optional[str]:
        """Validate token expiry unit."""
        if v is None:
            return v
        allowed = ("seconds", "minutes", "hours", "days")
        v_lower = v.strip().lower()
        if v_lower not in allowed:
            raise ValueError(f"token_expiry_unit must be one of {allowed}, got '{v}'")
        return v_lower

    @model_validator(mode="after")
    def validate_d2d_requirements(self):
        """D2D recipients must have recipient_databricks_org, D2O must not."""
        if self.type == "D2D":
            if not self.recipient_databricks_org:
                raise ValueError(f"D2D recipient '{self.name}' requires recipient_databricks_org")
            if self.recipient_ips:
                raise ValueError(f"D2D recipient '{self.name}' cannot have recipient_ips")
        elif self.type == "D2O":
            if self.recipient_databricks_org:
                raise ValueError(f"D2O recipient '{self.name}' cannot have recipient_databricks_org")
        return self

    @model_validator(mode="after")
    def validate_ip_lists_no_overlap(self):
        """Validate that recipient_ips_to_add and recipient_ips_to_remove do not overlap."""
        if not self.recipient_ips_to_add or not self.recipient_ips_to_remove:
            # No overlap possible if either list is empty
            return self

        # Normalize IPs (strip whitespace, lowercase)
        ips_to_add = {ip.strip().lower() for ip in self.recipient_ips_to_add if ip.strip()}
        ips_to_remove = {ip.strip().lower() for ip in self.recipient_ips_to_remove if ip.strip()}

        # Find overlapping IPs
        overlapping_ips = ips_to_add & ips_to_remove

        if overlapping_ips:
            overlapping_list = sorted(overlapping_ips)
            raise ValueError(
                f"Recipient '{self.name}': Same IP address(es) cannot be in both "
                f"'recipient_ips_to_add' and 'recipient_ips_to_remove'.\n"
                f"  Conflicting IPs: {', '.join(overlapping_list)}\n\n"
                f"Please choose one action per IP:\n"
                f"  - To ADD an IP: include it ONLY in 'recipient_ips_to_add'\n"
                f"  - To REMOVE an IP: include it ONLY in 'recipient_ips_to_remove'\n\n"
                f"You cannot add and remove the same IP in a single operation."
            )

        return self


# ════════════════════════════════════════════════════════════════════════════
# Share Section
# ════════════════════════════════════════════════════════════════════════════


class DeltaShareConfig(BaseModel):
    """Target workspace configuration for pipelines."""

    ext_catalog_name: str  # Target catalog name
    ext_schema_name: str  # Target schema name
    prefix_assetname: str = Field(
        default="",
        description="Optional prefix for derived job/pipeline target table names (e.g. ds_)",
    )
    tags: List[str] = Field(default_factory=list)  # Tags for target tables

    @field_validator("ext_catalog_name", "ext_schema_name")
    @classmethod
    def validate_not_empty(cls, v: str) -> str:
        """Validate catalog and schema names are not empty."""
        if not v or not v.strip():
            raise ValueError("Catalog and schema names cannot be empty")
        return v.strip()

    @field_validator("prefix_assetname")
    @classmethod
    def validate_prefix_assetname(cls, v: str) -> str:
        """Normalize prefix (strip); empty string means no prefix."""
        if v is None:
            return ""
        return str(v).strip()


class CronSchedule(BaseModel):
    """Cron-based schedule configuration."""

    cron: str
    timezone: str = "UTC"

    @field_validator("cron")
    @classmethod
    def validate_cron(cls, v: str) -> str:
        """Basic cron expression validation (5 or 6 fields)."""
        parts = v.strip().split()
        if len(parts) not in (5, 6):
            raise ValueError(f"Invalid cron expression: {v} (expected 5 or 6 fields)")
        return v.strip()


class PipelineConfig(BaseModel):
    """Pipeline configuration for a share."""

    name_prefix: str  # Pipeline name = {prefix}_{asset_name}
    source_asset: Optional[
        str
    ] = None  # Which share_asset this pipeline processes (catalog.schema.table) - OPTIONAL for v1.0 compatibility
    target_asset: Optional[
        str
    ] = None  # Target table name for the pipeline (catalog.schema.table) - used as pipelines.target_table
    description: Optional[str] = Field(default="", alias="comment")  # Pipeline/schedule description (accepts both)
    schedule: Optional[Union[CronSchedule, str, Dict[str, Any]]] = None
    notification: List[str] = Field(default_factory=list)  # Email/AD group list
    notification_type: List[str] = Field(
        default_factory=lambda: ["start", "failure", "success"],
    )
    notification_to_add: Optional[Union[List[str], Dict[str, List[str]]]] = Field(
        default=None,
        description="Emails to append. List (uses notification_type) or dict: {on_success: [...]}",
    )
    notification_to_remove: Optional[Union[List[str], Dict[str, List[str]]]] = Field(
        default=None,
        description="Emails to remove. List (uses notification_type) or dict: {on_failure: [...]}",
    )
    tags: Dict[str, str] = Field(default_factory=dict)  # Key-value tags
    serverless: bool = True  # Use serverless compute (default: True)
    continuous: bool = False  # Run pipeline in continuous mode (serverless only)
    cluster_config: Optional[Dict[str, Any]] = None  # Cluster config when serverless=False
    scd_type: str = "2"  # "1", "2", or "full_refresh"
    key_columns: str = ""  # Comma-separated (required for SCD2)
    ext_catalog_name: Optional[str] = None  # Override target catalog (falls back to delta_share config)
    ext_schema_name: Optional[str] = None  # Override target schema (falls back to delta_share config)
    reuse: bool = False  # Attach an existing Databricks pipeline to this share (no modifications)
    full_refresh: bool = False  # Trigger a full refresh after pipeline update (UPDATE strategy only)

    class Config:
        populate_by_name = True  # Allow both 'description' and 'comment'

    @model_validator(mode="after")
    def validate_continuous_requires_serverless(self) -> "PipelineConfig":
        """Continuous mode is only supported on serverless pipelines."""
        if self.continuous and not self.serverless:
            raise ValueError(
                "continuous=True requires serverless=True. " "Cluster pipelines do not support continuous mode."
            )
        return self

    @model_validator(mode="after")
    def validate_reuse_relaxes_schedule(self) -> "PipelineConfig":
        """When reuse=True, schedule/notification/compute fields are ignored (pipeline already exists)."""
        if self.reuse:
            return self
        return self

    @field_validator("notification_type")
    @classmethod
    def validate_notification_type(cls, v: List[str]) -> List[str]:
        """Validate notification types are valid event types."""
        allowed = {"start", "failure", "success"}
        invalid = [t for t in v if t not in allowed]
        if invalid:
            raise ValueError(f"Invalid notification_type(s): {invalid}. Allowed: {sorted(allowed)}")
        return v

    @field_validator("notification_to_add")
    @classmethod
    def validate_notification_to_add(
        cls, v: Optional[Union[List[str], Dict[str, List[str]]]]
    ) -> Optional[Union[List[str], Dict[str, List[str]]]]:
        """Validate notification_to_add. Accepts list or dict keyed by event type."""
        if v is None:
            return v
        if isinstance(v, dict):
            allowed_keys = {"on_failure", "on_start", "on_success"}
            invalid = [k for k in v if k not in allowed_keys]
            if invalid:
                raise ValueError(f"Invalid notification_to_add key(s): {invalid}. Allowed: {sorted(allowed_keys)}")
        return v

    @field_validator("notification_to_remove")
    @classmethod
    def validate_notification_to_remove(
        cls, v: Optional[Union[List[str], Dict[str, List[str]]]]
    ) -> Optional[Union[List[str], Dict[str, List[str]]]]:
        """Validate notification_to_remove. Accepts list or dict keyed by event type."""
        if v is None:
            return v
        if isinstance(v, dict):
            allowed_keys = {"on_failure", "on_start", "on_success"}
            invalid = [k for k in v if k not in allowed_keys]
            if invalid:
                raise ValueError(f"Invalid notification_to_remove key(s): {invalid}. Allowed: {sorted(allowed_keys)}")
        return v

    @field_validator("name_prefix")
    @classmethod
    def validate_name_prefix(cls, v: str) -> str:
        """Validate name prefix is not empty."""
        if not v or not v.strip():
            raise ValueError("name_prefix cannot be empty")
        return v.strip()

    @field_validator("scd_type")
    @classmethod
    def validate_scd_type(cls, v: str) -> str:
        """Validate SCD type is valid."""
        if v not in ("1", "2", "full_refresh"):
            raise ValueError("scd_type must be '1', '2', or 'full_refresh'")
        return v

    @field_validator("schedule")
    @classmethod
    def validate_schedule(
        cls, v: Union[CronSchedule, str, Dict[str, Any]]
    ) -> Union[CronSchedule, str, Dict[str, Any]]:
        """Validate schedule format - supports v1.0 (dict) and v2.0 (CronSchedule/str) formats."""
        if isinstance(v, str):
            # Must be "continuous"
            if v.lower() != "continuous":
                raise ValueError(f"String schedule must be 'continuous', got: {v}")
        elif isinstance(v, dict):
            # v1.0 format: {asset_name: {cron: "...", timezone: "..."}} or {asset_name: "continuous"}
            # OR v2.0 format: {cron: "...", timezone: "..."}
            # Accept both for backwards compatibility
            pass
        elif not isinstance(v, CronSchedule):
            raise ValueError("Schedule must be CronSchedule object, dict, or 'continuous'")
        return v

    @field_validator("source_asset")
    @classmethod
    def validate_source_asset(cls, v: Optional[str]) -> Optional[str]:
        """Validate source_asset is not empty if provided."""
        if v is not None and (not v or not v.strip()):
            raise ValueError("source_asset cannot be empty string")
        return v.strip() if v else None

    @model_validator(mode="after")
    def migrate_v1_to_v2_and_validate(self):
        """
        Backwards compatibility: Extract source_asset from v1.0 schedule format if missing.

        v1.0 format: schedule = {asset_name: {cron: "...", timezone: "..."}}
        v2.0 format: source_asset = "catalog.schema.table", schedule = {cron: "...", timezone: "..."}
        """
        # If source_asset is missing, try to extract from old v1.0 schedule format
        if self.source_asset is None:
            if isinstance(self.schedule, dict):
                # Check if this is v1.0 format: schedule has asset name as key
                schedule_keys = list(self.schedule.keys())

                # v1.0 format: exactly one key that looks like an asset name (contains dots or is a table name)
                # v2.0 format: keys are "cron" and "timezone"
                if len(schedule_keys) == 1 and schedule_keys[0] not in ["cron", "timezone"]:
                    # v1.0 format detected
                    asset_name = schedule_keys[0]
                    schedule_value = self.schedule[asset_name]

                    self.source_asset = asset_name

                    # Migrate schedule to v2.0 format
                    if isinstance(schedule_value, str):
                        # {asset_name: "continuous"}
                        self.schedule = schedule_value
                    elif isinstance(schedule_value, dict):
                        # {asset_name: {cron: "...", timezone: "..."}}
                        self.schedule = schedule_value

                    from loguru import logger

                    logger.warning(
                        f"[MIGRATION] Pipeline '{self.name_prefix}': Migrated v1.0 schedule format. "
                        f"Extracted source_asset='{self.source_asset}' from schedule. "
                        f"Please update to v2.0 format (explicit source_asset field)."
                    )
                elif "cron" in schedule_keys or "timezone" in schedule_keys:
                    # v2.0 format but source_asset is missing
                    raise ValueError(
                        f"Pipeline '{self.name_prefix}': v2.0 format detected but source_asset is missing. "
                        f"Please add explicit source_asset field."
                    )

        # reuse: true — all fields are auto-populated from DB at runtime;
        # skip strict validation that would force the user to duplicate config.
        if self.reuse:
            return self

        # Validate that source_asset is now set
        if self.source_asset is None:
            raise ValueError(
                f"Pipeline '{self.name_prefix}': source_asset is required. "
                f"Use v2.0 format with explicit source_asset field."
            )

        # Validate key_columns for SCD2
        if self.scd_type == "2" and not self.key_columns:
            raise ValueError("key_columns required for scd_type='2'")

        # Auto-populate cluster_config with defaults when serverless=False
        if not self.serverless and self.cluster_config is None:
            self.cluster_config = {
                "label": "dltshr",
                "node_type_id": "Standard_D4s_v3",
                "autoscale": {"min_workers": 1, "max_workers": 5, "mode": "ENHANCED"},
            }

        return self


class ShareConfig(BaseModel):
    """Share configuration with assets, recipients, and pipelines."""

    name: str  # Share name
    description: Optional[str] = Field(default="", alias="comment")  # Share description/comment (accepts both)

    # Share Asset Management - Two approaches:
    # Approach 1: Declarative - specify complete desired state (for UPDATE strategy)
    share_assets: List[str] = Field(default_factory=list)  # Complete list of assets that should be in share

    # Approach 2: Explicit - specify incremental changes (for NEW strategy and UPDATE strategy)
    share_assets_to_add: List[str] = Field(default_factory=list)  # Assets to add to share
    share_assets_to_remove: List[str] = Field(default_factory=list)  # Assets to remove from share

    # Target-based removal (UPDATE only): Remove specific pipeline targets by 3-tier name.
    # Use when a source feeds multiple pipelines with different targets; removes only the
    # specified target's pipeline without affecting siblings.
    target_assets_to_remove: List[str] = Field(
        default_factory=list,
        description="3-tier target names (ext_catalog.ext_schema.target_table) to remove",
    )

    # Recipient Management - Two approaches:
    # Approach 1: Declarative - specify complete desired state (for UPDATE strategy)
    recipients: List[str] = Field(default_factory=list)  # Complete list of recipients that should be attached

    # Approach 2: Explicit - specify incremental changes (for NEW strategy and UPDATE strategy)
    recipients_to_add: List[str] = Field(default_factory=list)  # Recipients to add to share
    recipients_to_remove: List[str] = Field(default_factory=list)  # Recipients to remove from share

    delta_share: Optional[
        DeltaShareConfig
    ] = None  # Target workspace config (required when pipelines or jobs present; optional if neither)
    pipelines: List[PipelineConfig] = Field(default_factory=list)  # Pipeline configs
    jobs: List["JobConfig"] = Field(default_factory=list)  # Job configs (mutually exclusive with pipelines per asset)
    delete_all: bool = False  # Required for 2-tier schema removal in share_assets_to_remove

    class Config:
        populate_by_name = True  # Allow both 'description' and 'comment'

    @field_validator("name")
    @classmethod
    def validate_name(cls, v: str) -> str:
        """Validate share name is not empty."""
        if not v or not v.strip():
            raise ValueError("share name cannot be empty")
        return v.strip()

    @field_validator("share_assets", "share_assets_to_add", "share_assets_to_remove")
    @classmethod
    def validate_asset_qualified_names(cls, v: List[str]) -> List[str]:
        """Validate that each asset is a 2-tier (catalog.schema) or 3-tier (catalog.schema.table) name."""
        validated: List[str] = []
        for asset in v:
            name = str(asset).strip()
            if not name:
                raise ValueError("share asset names must not be empty")
            parts = name.split(".")
            if len(parts) < 2 or len(parts) > 3:
                raise ValueError(
                    f"Invalid asset '{name}': must be 2-tier (catalog.schema) "
                    f"or 3-tier (catalog.schema.table), got {len(parts)} part(s)"
                )
            if any(not p.strip() for p in parts):
                raise ValueError(f"Invalid asset '{name}': contains empty segment(s)")
            validated.append(name)
        return validated

    @field_validator("target_assets_to_remove")
    @classmethod
    def validate_target_assets_to_remove(cls, v: List[str]) -> List[str]:
        """Validate that each target asset is a 3-tier name (ext_catalog.ext_schema.target_table)."""
        validated: List[str] = []
        for asset in v:
            name = str(asset).strip()
            if not name:
                raise ValueError("target_assets_to_remove must not contain empty strings")
            parts = name.split(".")
            if len(parts) != 3:
                raise ValueError(
                    f"Invalid target asset '{name}': target_assets_to_remove requires "
                    f"3-tier names (ext_catalog.ext_schema.target_table), got {len(parts)} part(s)"
                )
            if any(not p.strip() for p in parts):
                raise ValueError(f"Invalid target asset '{name}': contains empty segment(s)")
            validated.append(name)
        return validated

    @model_validator(mode="after")
    def validate_recipient_lists_no_overlap(self):
        """
        Validate that recipient lists do not have logical conflicts.

        Checks:
        1. recipients_to_add vs recipients_to_remove (explicit approach conflict)
        2. recipients vs recipients_to_remove (declarative vs explicit conflict)
        """
        # Check 1: Explicit approach conflict (recipients_to_add vs recipients_to_remove)
        if self.recipients_to_add and self.recipients_to_remove:
            # Normalize recipient names (strip whitespace, lowercase for comparison)
            recipients_to_add = {name.strip().lower() for name in self.recipients_to_add if name.strip()}
            recipients_to_remove = {name.strip().lower() for name in self.recipients_to_remove if name.strip()}

            # Find overlapping recipients
            overlapping_recipients = recipients_to_add & recipients_to_remove

            if overlapping_recipients:
                overlapping_list = sorted(overlapping_recipients)
                raise ValueError(
                    f"Share '{self.name}': Same recipient(s) cannot be in both "
                    f"'recipients_to_add' and 'recipients_to_remove'.\n"
                    f"  Conflicting recipients: {', '.join(overlapping_list)}\n\n"
                    f"Please choose one action per recipient:\n"
                    f"  - To ADD a recipient: include it ONLY in 'recipients_to_add'\n"
                    f"  - To REMOVE a recipient: include it ONLY in 'recipients_to_remove'\n\n"
                    f"You cannot add and remove the same recipient in a single operation."
                )

        # Check 2: Declarative vs explicit conflict (recipients vs recipients_to_remove)
        if self.recipients and self.recipients_to_remove:
            # Normalize recipient names
            recipients_declarative = {name.strip().lower() for name in self.recipients if name.strip()}
            recipients_to_remove = {name.strip().lower() for name in self.recipients_to_remove if name.strip()}

            # Find conflicting recipients
            conflicting_recipients = recipients_declarative & recipients_to_remove

            if conflicting_recipients:
                conflicting_list = sorted(conflicting_recipients)
                raise ValueError(
                    f"Share '{self.name}': Same recipient(s) cannot be in both "
                    f"'recipients' (declarative) and 'recipients_to_remove' (explicit).\n"
                    f"  Conflicting recipients: {', '.join(conflicting_list)}\n\n"
                    f"This is a logical conflict:\n"
                    f"  - 'recipients' declares: \"The share SHOULD HAVE these recipients\"\n"
                    f"  - 'recipients_to_remove' says: \"REMOVE these recipients from the share\"\n\n"
                    f"Please choose one approach:\n"
                    f"  - DECLARATIVE: Use 'recipients' to specify the complete desired state (remove conflicting recipient from this list to delete it)\n"
                    f"  - EXPLICIT: Use 'recipients_to_add' and 'recipients_to_remove' for incremental changes (don't use 'recipients' field)"
                )

        return self

    @model_validator(mode="after")
    def validate_share_asset_lists_no_overlap(self):
        """
        Validate that share asset lists do not have logical conflicts.

        Checks:
        1. share_assets_to_add vs share_assets_to_remove (explicit approach conflict)
        2. share_assets vs share_assets_to_remove (declarative vs explicit conflict)
        """
        # Check 1: Explicit approach conflict (share_assets_to_add vs share_assets_to_remove)
        if self.share_assets_to_add and self.share_assets_to_remove:
            # Normalize asset names (strip whitespace, lowercase for comparison)
            assets_to_add = {asset.strip().lower() for asset in self.share_assets_to_add if asset.strip()}
            assets_to_remove = {asset.strip().lower() for asset in self.share_assets_to_remove if asset.strip()}

            # Find overlapping assets
            overlapping_assets = assets_to_add & assets_to_remove

            if overlapping_assets:
                overlapping_list = sorted(overlapping_assets)
                raise ValueError(
                    f"Share '{self.name}': Same asset(s) cannot be in both "
                    f"'share_assets_to_add' and 'share_assets_to_remove'.\n"
                    f"  Conflicting assets: {', '.join(overlapping_list)}\n\n"
                    f"Please choose one action per asset:\n"
                    f"  - To ADD an asset: include it ONLY in 'share_assets_to_add'\n"
                    f"  - To REMOVE an asset: include it ONLY in 'share_assets_to_remove'\n\n"
                    f"You cannot add and remove the same asset in a single operation."
                )

        # Check 2: Declarative vs explicit conflict (share_assets vs share_assets_to_remove)
        if self.share_assets and self.share_assets_to_remove:
            # Normalize asset names
            assets_declarative = {asset.strip().lower() for asset in self.share_assets if asset.strip()}
            assets_to_remove = {asset.strip().lower() for asset in self.share_assets_to_remove if asset.strip()}

            # Find conflicting assets
            conflicting_assets = assets_declarative & assets_to_remove

            if conflicting_assets:
                conflicting_list = sorted(conflicting_assets)
                raise ValueError(
                    f"Share '{self.name}': Same asset(s) cannot be in both "
                    f"'share_assets' (declarative) and 'share_assets_to_remove' (explicit).\n"
                    f"  Conflicting assets: {', '.join(conflicting_list)}\n\n"
                    f"This is a logical conflict:\n"
                    f"  - 'share_assets' declares: \"The share SHOULD HAVE these assets\"\n"
                    f"  - 'share_assets_to_remove' says: \"REMOVE these assets from the share\"\n\n"
                    f"Please choose one approach:\n"
                    f"  - DECLARATIVE: Use 'share_assets' to specify the complete desired state (remove conflicting asset from this list to delete it)\n"
                    f"  - EXPLICIT: Use 'share_assets_to_add' and 'share_assets_to_remove' for incremental changes (don't use 'share_assets' field)"
                )

        return self

    @model_validator(mode="after")
    def validate_no_overlapping_sync_sources(self):
        """Ensure no source_asset is covered by BOTH a pipeline and a job.

        Handles 2-tier vs 3-tier normalization:
        - 2-tier schema jobs expand to all 3-tier objects in that schema
        - A pipeline targeting catalog.schema.table overlaps with a job
          targeting catalog.schema (2-tier) if that table is in the schema
        - Full expansion happens at upload validation; here we check static overlaps.
        """
        if not self.pipelines or not self.jobs:
            return self

        pipeline_assets = {p.source_asset.lower() for p in self.pipelines if p.source_asset}
        job_assets = set()
        job_schemas = set()
        for j in self.jobs:
            if j.source_asset:
                sa = j.source_asset.lower()
                job_assets.add(sa)
                if len(sa.split(".")) == 2:
                    job_schemas.add(sa)

        # Check direct 3-tier overlaps
        overlap = pipeline_assets & job_assets

        # Check 2-tier job schema covering a 3-tier pipeline asset
        for pa in pipeline_assets:
            for js in job_schemas:
                if pa.startswith(js + "."):
                    overlap.add(pa)

        # Check 2-tier pipeline covering a 3-tier job asset (unlikely but defensive)
        pipeline_schemas = set()
        for p in self.pipelines:
            if p.source_asset and len(p.source_asset.split(".")) == 2:
                pipeline_schemas.add(p.source_asset.lower())
        for ja in job_assets:
            for ps in pipeline_schemas:
                if ja.startswith(ps + "."):
                    overlap.add(ja)

        if overlap:
            raise ValueError(
                f"Share '{self.name}': Source asset(s) cannot be synced by both a pipeline "
                f"and a job: {sorted(overlap)}. Each asset must use exactly one sync mechanism.\n\n"
                f"Move conflicting assets to either the 'pipelines' section or the 'jobs' section, not both."
            )

        return self


# ════════════════════════════════════════════════════════════════════════════
# Main Share Pack Model
# ════════════════════════════════════════════════════════════════════════════


class SharePackConfig(BaseModel):
    """Complete share pack configuration.

    This is the top-level model that represents the entire YAML/Excel file.
    You can pass recipients alone, shares alone, or schedules alone (shares with pipeline schedules).
    """

    metadata: SharePackMetadata
    recipient: List[RecipientConfig] = Field(default_factory=list)
    share: List[ShareConfig] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_has_recipients_or_shares(self):
        """At least one of recipient or share section must be non-empty."""
        if not self.recipient and not self.share:
            raise ValueError(
                "Share pack must contain at least one of: 'recipient' or 'share'. "
                "You can pass recipients alone, shares alone, or schedules alone (shares with pipelines)."
            )
        return self

    @model_validator(mode="after")
    def validate_recipient_references(self):
        """Intentional no-op: recipient existence is validated at provisioning time.

        Full validation requires async DB and Databricks API calls that cannot
        run inside a synchronous Pydantic validator.  The 3-tier check is
        performed in ``provisioning.py`` / ``provisioning_update.py`` Step 3:

        1. YAML ``recipient`` section (immediate, no I/O)
        2. Database ``RecipientRepository.list_by_recipient_name`` (previously provisioned)
        3. Databricks ``get_recipients`` SDK call (live workspace lookup)

        If the recipient is not found in any tier the orchestrator raises a
        ``ValueError`` with remediation instructions before any shares are
        created or modified.
        """
        return self

    @model_validator(mode="after")
    def validate_unique_names(self):
        """Ensure recipient and share names are unique."""
        if self.recipient:
            recipient_names = [r.name for r in self.recipient]
            if len(recipient_names) != len(set(recipient_names)):
                duplicates = {name for name in recipient_names if recipient_names.count(name) > 1}
                raise ValueError(f"Duplicate recipient names: {duplicates}")
        if self.share:
            share_names = [s.name for s in self.share]
            if len(share_names) != len(set(share_names)):
                duplicates = {name for name in share_names if share_names.count(name) > 1}
                raise ValueError(f"Duplicate share names: {duplicates}")
        return self


# ════════════════════════════════════════════════════════════════════════════
# Forward Reference Resolution
# ════════════════════════════════════════════════════════════════════════════
# JobConfig is defined in a separate module to keep models focused.
# We import it here and rebuild ShareConfig so Pydantic resolves the
# forward reference in jobs: List["JobConfig"].

from dbrx_api.workflow.models.job import JobConfig  # noqa: E402

ShareConfig.model_rebuild()
