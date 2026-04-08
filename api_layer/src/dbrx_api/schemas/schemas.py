####################################
# --- Request/response schemas --- #
####################################

import re
from datetime import datetime
from typing import Dict
from typing import List
from typing import Optional

from databricks.sdk.service.sharing import RecipientInfo
from databricks.sdk.service.sharing import ShareInfo
from dbrx_api.jobs.email_notification_types import normalize_email_notification_types
from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import Field
from pydantic import field_validator
from pydantic import model_validator


# read (cRud)
class RecipientMetadata(BaseModel):
    """Metadata for a recipient."""

    name: str
    auth_type: str
    created_at: datetime

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "name": "acme-corp-recipient",
                "auth_type": "DATABRICKS",
                "created_at": "2025-01-15T10:30:00Z",
            }
        }
    )


# read (cRud)
class GetRecipientsResponse(BaseModel):
    """Response model for listing recipients."""

    Message: str
    Recipient: List[RecipientInfo]

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "Message": "Recipients retrieved successfully",
                "Recipient": [
                    {
                        "name": "acme-corp-d2d",
                        "authentication_type": "DATABRICKS",
                        "data_recipient_global_metastore_id": "aws:us-east-1:abcd-1234-efgh-5678",
                    }
                ],
            }
        }
    )


class GetSharesResponse(BaseModel):
    """Response model for listing shares."""

    Message: str
    Share: List[ShareInfo]

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "Message": "Shares retrieved successfully",
                "Share": [
                    {
                        "name": "analytics-share",
                        "comment": "Shared analytics data for downstream consumers",
                    }
                ],
            }
        }
    )


# read (cRud)
class GetRecipientsQueryParams(BaseModel):
    """Query parameters for listing recipients."""

    prefix: Optional[str] = None
    page_size: Optional[int] = 100

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "prefix": "acme",
                "page_size": 50,
            }
        }
    )

    @field_validator("page_size")
    @classmethod
    def validate_page_size(cls, v):
        """Validate that page_size is greater than 0."""
        if v is not None and v <= 0:
            raise ValueError("page_size must be greater than 0")
        return v


class GetSharesQueryParams(BaseModel):
    """Query parameters for listing shares."""

    prefix: Optional[str] = None
    page_size: Optional[int] = 100

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "prefix": "analytics",
                "page_size": 50,
            }
        }
    )

    @field_validator("page_size")
    @classmethod
    def validate_page_size(cls, v):
        """Validate that page_size is greater than 0."""
        if v is not None and v <= 0:
            raise ValueError("page_size must be greater than 0")
        return v


class GetPipelinesQueryParams(BaseModel):
    """Query parameters for listing pipelines."""

    search_string: Optional[str] = None
    page_size: Optional[int] = 100

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "search_string": "citibike",
                "page_size": 25,
            }
        }
    )

    @field_validator("page_size")
    @classmethod
    def validate_page_size(cls, v):
        """Validate that page_size is greater than 0."""
        if v is not None and v <= 0:
            raise ValueError("page_size must be greater than 0")
        return v


class CreateCatalogRequest(BaseModel):
    """Request model for creating a Unity Catalog."""

    comment: Optional[str] = Field(
        default="Catalog created via Delta Share API",
        description="Optional comment for the catalog",
    )

    external_location: Optional[str] = Field(
        default=None,
        description="Optional external location name for the catalog. "
        "This should reference an existing external location created by administrators. "
        "If not provided, Unity Catalog will use default storage if enabled.",
    )

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "comment": "My Delta Share catalog for team analytics",
                "external_location": "my_external_location",
            }
        }
    )


class AddDataObjectsRequest(BaseModel):
    """Request model for adding data objects to a share."""

    tables: Optional[List[str]] = []
    views: Optional[List[str]] = []
    schemas: Optional[List[str]] = []

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "tables": ["catalog.schema.table1", "catalog.schema.table2"],
                "views": ["catalog.schema.view1"],
                "schemas": ["catalog.schema"],
            }
        }
    )


# delete (cruD)
class DeleteRecipientResponse(BaseModel):
    """Response model for deleting a recipient."""

    message: str
    status_code: int

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "message": "Recipient 'acme-corp-recipient' deleted successfully",
                "status_code": 200,
            }
        }
    )


# Fixed DLT pipeline ``configuration`` entries (API + share-pack provisioning).
DEFAULT_DLT_PIPELINE_SEQUENCE_BY = "_commit_version"
DEFAULT_DLT_PIPELINE_DELETE_EXPR = "_change_type = 'delete'"


class PipelineConfigurationModel(BaseModel):
    """
    Validation model for DLT pipeline configuration.

    This model ensures that the configuration dictionary contains all required keys
    and automatically sets fixed defaults for sequence_by and delete_expr.

    Required Keys (user-provided):
        pipelines.source_table: Source table in format catalog.schema.table
        pipelines.keys: Primary key column(s)
        pipelines.target_table: Target table name
        pipelines.scd_type: SCD type (valid values: "1", "2")

    Fixed Keys (auto-set):
        pipelines.sequence_by: Fixed to DEFAULT_DLT_PIPELINE_SEQUENCE_BY
        pipelines.delete_expr: Fixed to DEFAULT_DLT_PIPELINE_DELETE_EXPR
    """

    source_table: str = Field(..., alias="pipelines.source_table", description="Source table (catalog.schema.table)")
    keys: str = Field(..., alias="pipelines.keys", description="Primary key column(s)")
    target_table: str = Field(..., alias="pipelines.target_table", description="Target table name")
    scd_type: str = Field(..., alias="pipelines.scd_type", description="SCD type (1 or 2)")
    sequence_by: str = Field(
        default=DEFAULT_DLT_PIPELINE_SEQUENCE_BY,
        alias="pipelines.sequence_by",
        description="Sequence column (fixed)",
    )
    delete_expr: str = Field(
        default=DEFAULT_DLT_PIPELINE_DELETE_EXPR,
        alias="pipelines.delete_expr",
        description="Delete expression (fixed)",
    )

    model_config = ConfigDict(
        populate_by_name=True,
        json_schema_extra={
            "example": {
                "pipelines.source_table": "dltshr_prod.01_bronze.jc_citibike_01",
                "pipelines.keys": "ride_id",
                "pipelines.target_table": "jc_citibike_01_type2",  # Note: use underscores, not hyphens
                "pipelines.scd_type": "2",
            }
        },
    )

    @field_validator("source_table")
    @classmethod
    def validate_source_table(cls, v: str) -> str:
        """
        Validate source table format (catalog.schema.table).

        Each part (catalog, schema, table) must contain only valid characters:
        - Alphanumeric characters (a-z, A-Z, 0-9)
        - Underscores (_)
        """
        if not v or not v.strip():
            raise ValueError("source_table cannot be empty")
        parts = v.split(".")
        if len(parts) != 3:
            raise ValueError("source_table must be in format: catalog.schema.table")

        catalog, schema, table = parts

        # Validate each part
        for part_name, part_value in [("catalog", catalog), ("schema", schema), ("table", table)]:
            if not part_value.strip():
                raise ValueError(f"{part_name} name cannot be empty in source_table")

            # Check for valid characters
            if not re.match(r"^[a-zA-Z0-9_]+$", part_value.strip()):
                raise ValueError(
                    f"{part_name} '{part_value}' contains invalid characters. "
                    "Names can only contain alphanumeric characters and underscores (a-z, A-Z, 0-9, _). "
                    "Hyphens (-) and other special characters are not allowed."
                )

        return v.strip()

    @field_validator("keys")
    @classmethod
    def validate_keys(cls, v: str) -> str:
        """Validate that keys is not empty."""
        if not v or not v.strip():
            raise ValueError("keys cannot be empty")
        return v.strip()

    @field_validator("target_table")
    @classmethod
    def validate_target_table(cls, v: str) -> str:
        """
        Validate that target_table is not empty and contains only valid characters.

        Databricks table names can only contain:
        - Alphanumeric characters (a-z, A-Z, 0-9)
        - Underscores (_)

        Hyphens (-) and other special characters are NOT allowed.
        """
        if not v or not v.strip():
            raise ValueError("target_table cannot be empty")

        v_stripped = v.strip()

        # Check for valid characters (alphanumeric and underscore only)
        if not re.match(r"^[a-zA-Z0-9_]+$", v_stripped):
            raise ValueError(
                f"target_table '{v_stripped}' contains invalid characters. "
                "Table names can only contain alphanumeric characters and underscores (a-z, A-Z, 0-9, _). "
                "Hyphens (-) and other special characters are not allowed."
            )

        return v_stripped

    @field_validator("scd_type")
    @classmethod
    def validate_scd_type(cls, v: str) -> str:
        """Validate SCD type is either 1 or 2."""
        if v not in ["1", "2"]:
            raise ValueError("scd_type must be either '1' or '2'")
        return v

    @model_validator(mode="after")
    def ensure_fixed_defaults(self) -> "PipelineConfigurationModel":
        """Ensure fixed fields have the correct default values."""
        self.sequence_by = DEFAULT_DLT_PIPELINE_SEQUENCE_BY
        self.delete_expr = DEFAULT_DLT_PIPELINE_DELETE_EXPR
        return self


class AutoScaleModel(BaseModel):
    """Autoscale configuration for DLT pipeline clusters."""

    min_workers: int = Field(default=1, ge=1, le=50, description="Minimum number of workers")
    max_workers: int = Field(default=5, ge=1, le=50, description="Maximum number of workers")
    mode: str = Field(default="ENHANCED", pattern="^(ENHANCED|LEGACY)$", description="Autoscale mode")

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "min_workers": 1,
                "max_workers": 5,
                "mode": "ENHANCED",
            }
        }
    )

    @model_validator(mode="after")
    def validate_worker_range(self) -> "AutoScaleModel":
        """Ensure max_workers >= min_workers."""
        if self.max_workers < self.min_workers:
            raise ValueError(f"max_workers ({self.max_workers}) must be >= min_workers ({self.min_workers})")
        return self


class ClusterConfigurationModel(BaseModel):
    """Cluster configuration for DLT pipelines when serverless=False."""

    node_type_id: str = Field(default="Standard_D4s_v3", description="Azure VM node type")
    autoscale: AutoScaleModel = Field(default_factory=AutoScaleModel, description="Autoscale configuration")

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "node_type_id": "Standard_D4s_v3",
                "autoscale": {"min_workers": 1, "max_workers": 5, "mode": "ENHANCED"},
            }
        }
    )


class CreatePipelineRequest(BaseModel):
    """
    Request model for creating a DLT pipeline.

    Creates a Databricks DLT (Delta Live Tables) pipeline with SCD Type 1 or Type 2
    change data capture from a source table to a target table.

    Compute Modes:
        - serverless=True (default): Uses Databricks serverless compute. Supports continuous mode.
        - serverless=False: Attaches a dedicated cluster. If cluster_config is omitted,
          defaults are applied (Standard_D4s_v3, autoscale 1-5 workers, ENHANCED mode).

    Notifications:
        The ``notifications_list`` field accepts email addresses and/or Azure AD group names.
        Use ``notification_type`` to choose which DLT pipeline events notify those recipients
        (``on_success``, ``on_failure``, ``on_start``, or short forms ``success`` / ``failure`` / ``start``).
        Default is all three channels. Pipeline-level DLT only supports success/failure alerts;
        ``on_start`` is recorded for DB consistency and applies when a schedule job is used.

    Continuous Mode:
        When ``continuous=True`` (requires ``serverless=True``), the pipeline runs
        continuously, processing data as it arrives with low latency. When ``continuous=False``
        (default), the pipeline runs in triggered/scheduled mode.

    Example request body (serverless with notifications):
        .. code-block:: json

            {
                "target_catalog_name": "dltshr_prod",
                "target_schema_name": "02_silver",
                "configuration": {
                    "pipelines.source_table": "dltshr_prod.01_bronze.jc_citibike_01",
                    "pipelines.keys": "ride_id",
                    "pipelines.target_table": "jc_citibike_01_type2",
                    "pipelines.scd_type": "2"
                },
                "notifications_list": ["admin@company.com", "data-engineering-team"],
                "tags": {"env": "prod", "team": "data-engineering"},
                "serverless": true
            }

    Example request body (cluster-based, no notifications):
        .. code-block:: json

            {
                "target_catalog_name": "dltshr_prod",
                "target_schema_name": "02_silver",
                "configuration": {
                    "pipelines.source_table": "dltshr_prod.01_bronze.orders",
                    "pipelines.keys": "order_id",
                    "pipelines.target_table": "orders_scd1",
                    "pipelines.scd_type": "1"
                },
                "serverless": false,
                "cluster_config": {
                    "node_type_id": "Standard_D4s_v3",
                    "autoscale": {"min_workers": 2, "max_workers": 10, "mode": "ENHANCED"}
                }
            }
    """

    target_catalog_name: str = Field(..., description="Target Unity Catalog name (e.g., 'dltshr_prod')")
    target_schema_name: str = Field(..., description="Target schema name within the catalog (e.g., '02_silver')")
    configuration: PipelineConfigurationModel = Field(
        ...,
        description=(
            "Pipeline configuration containing source_table, keys, target_table, and scd_type. "
            "See PipelineConfigurationModel for required fields."
        ),
    )
    notifications_list: List[str] = Field(
        default_factory=list,
        description=(
            "List of email addresses or Azure AD group names to receive pipeline notifications. "
            "Channels are controlled by notification_type (default: on_success, on_failure, on_start). "
            "Examples: ['admin@company.com', 'data-engineering-team']"
        ),
    )
    notification_type: List[str] = Field(
        default_factory=lambda: ["on_start", "on_failure", "on_success"],
        description=(
            "Event types for notifications_list: on_success, on_failure, on_start "
            "(or short aliases success, failure, start). Default includes all three."
        ),
    )
    tags: Dict[str, str] = Field(
        default_factory=dict,
        description="Key-value tags for pipeline organization and cost tracking (e.g., {'env': 'prod', 'team': 'de'})",
    )
    serverless: bool = Field(default=True, description="Use serverless compute (default: True)")
    continuous: bool = Field(
        default=False,
        description=(
            "Run pipeline in continuous mode (serverless only). "
            "Cannot be True when serverless=False. Default: False (triggered mode)."
        ),
    )
    cluster_config: Optional[ClusterConfigurationModel] = Field(
        default=None,
        description=(
            "Cluster configuration when serverless=False. If omitted, defaults are applied: "
            "Standard_D4s_v3 node type, autoscale 1-5 workers, ENHANCED mode. Ignored when serverless=True."
        ),
    )

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "target_catalog_name": "dltshr_prod",
                    "target_schema_name": "02_silver",
                    "configuration": {
                        "pipelines.source_table": "dltshr_prod.01_bronze.jc_citibike_01",
                        "pipelines.keys": "ride_id",
                        "pipelines.target_table": "jc_citibike_01_type2",
                        "pipelines.scd_type": "2",
                    },
                    "notifications_list": ["admin@company.com", "data-engineering-team"],
                    "tags": {"env": "prod", "team": "data-engineering"},
                    "serverless": True,
                },
                {
                    "target_catalog_name": "dltshr_prod",
                    "target_schema_name": "02_silver",
                    "configuration": {
                        "pipelines.source_table": "dltshr_prod.01_bronze.orders",
                        "pipelines.keys": "order_id",
                        "pipelines.target_table": "orders_scd1",
                        "pipelines.scd_type": "1",
                    },
                    "serverless": False,
                    "cluster_config": {
                        "node_type_id": "Standard_D4s_v3",
                        "autoscale": {"min_workers": 2, "max_workers": 10, "mode": "ENHANCED"},
                    },
                },
            ]
        }
    )

    @model_validator(mode="after")
    def apply_cluster_defaults_and_validate_continuous(self) -> "CreatePipelineRequest":
        """Auto-populate cluster_config defaults and validate continuous mode."""
        if not self.serverless and self.cluster_config is None:
            self.cluster_config = ClusterConfigurationModel()
        if self.continuous and not self.serverless:
            raise ValueError(
                "continuous=True requires serverless=True. " "Cluster pipelines do not support continuous mode."
            )
        return self

    @model_validator(mode="after")
    def normalize_create_pipeline_notification_types(self) -> "CreatePipelineRequest":
        """Normalize notification_type to canonical on_* strings."""
        try:
            normalized = normalize_email_notification_types(self.notification_type)
        except ValueError as exc:
            raise ValueError(str(exc)) from exc
        if not normalized:
            raise ValueError(
                "notification_type must contain at least one event type "
                "(on_success, on_failure, on_start or short aliases)."
            )
        self.notification_type = normalized
        return self

    @field_validator("target_catalog_name", "target_schema_name")
    @classmethod
    def validate_identifier(cls, v: str) -> str:
        """Validate catalog/schema names."""
        if not v or not v.strip():
            raise ValueError("Identifier cannot be empty")
        # Basic validation: no spaces, must contain only valid characters
        if " " in v:
            raise ValueError("Identifier cannot contain spaces")
        if not re.match(r"^[a-zA-Z0-9_]+$", v):
            raise ValueError("Identifier can only contain alphanumeric characters and underscores")
        return v.strip()

    @field_validator("notifications_list")
    @classmethod
    def validate_notifications(cls, v: List[str]) -> List[str]:
        """
        Validate notification recipients (email addresses or AD group names).

        Accepts:
            - Email addresses (e.g., user@example.com)
            - AD group names (e.g., data-engineering-team, admin_group)

        Raises:
            ValueError: If a recipient is neither a valid email nor a valid AD group name
        """
        if not v:
            return v

        email_pattern = re.compile(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$")
        # AD group names: alphanumeric, hyphens, underscores, periods, no spaces
        ad_group_pattern = re.compile(r"^[a-zA-Z0-9._-]+$")

        for recipient in v:
            recipient_stripped = recipient.strip()
            if not recipient_stripped:
                raise ValueError("Notification recipient cannot be empty")

            # Check if it's a valid email
            is_email = email_pattern.match(recipient_stripped)
            # Check if it's a valid AD group name
            is_ad_group = ad_group_pattern.match(recipient_stripped) and "@" not in recipient_stripped

            if not (is_email or is_ad_group):
                raise ValueError(
                    f"Invalid notification recipient: {recipient}. "
                    "Must be a valid email address or AD group name (alphanumeric with .-_ allowed)"
                )

        return v


class UpdatePipelineConfigurationModel(BaseModel):
    """
    Validation model for updating DLT pipeline configuration.

    This model allows partial updates - only keys and target_table can be updated.
    At least one field must be provided. Fixed defaults (sequence_by, delete_expr) are automatically set.

    Updateable Keys (user can provide either or both):
        pipelines.keys: Primary key column(s)
        pipelines.target_table: Target table name

    Fixed/Non-updateable (cannot be changed after creation):
        pipelines.source_table: Source table (set during creation, immutable)
        pipelines.scd_type: SCD type (set during creation, immutable)

    Fixed Keys (auto-set):
        pipelines.sequence_by: Fixed to DEFAULT_DLT_PIPELINE_SEQUENCE_BY
        pipelines.delete_expr: Fixed to DEFAULT_DLT_PIPELINE_DELETE_EXPR
    """

    keys: Optional[str] = Field(None, alias="pipelines.keys", description="Primary key column(s)")
    target_table: Optional[str] = Field(None, alias="pipelines.target_table", description="Target table name")
    sequence_by: str = Field(
        default=DEFAULT_DLT_PIPELINE_SEQUENCE_BY,
        alias="pipelines.sequence_by",
        description="Sequence column (fixed)",
    )
    delete_expr: str = Field(
        default=DEFAULT_DLT_PIPELINE_DELETE_EXPR,
        alias="pipelines.delete_expr",
        description="Delete expression (fixed)",
    )

    model_config = ConfigDict(
        populate_by_name=True,
        json_schema_extra={
            "examples": [
                {"pipelines.keys": "ride_id"},
                {"pipelines.target_table": "new_table_name"},
                {"pipelines.keys": "ride_id,trip_id", "pipelines.target_table": "new_table_name"},
            ]
        },
    )

    @field_validator("keys")
    @classmethod
    def validate_keys(cls, v: Optional[str]) -> Optional[str]:
        """Validate that keys is not empty if provided."""
        if v is None:
            return v
        if not v or not v.strip():
            raise ValueError("keys cannot be empty")
        return v.strip()

    @field_validator("target_table")
    @classmethod
    def validate_target_table(cls, v: Optional[str]) -> Optional[str]:
        """
        Validate that target_table is not empty and contains only valid characters.

        Databricks table names can only contain:
        - Alphanumeric characters (a-z, A-Z, 0-9)
        - Underscores (_)

        Hyphens (-) and other special characters are NOT allowed.
        """
        if v is None:
            return v
        if not v or not v.strip():
            raise ValueError("target_table cannot be empty")

        v_stripped = v.strip()

        # Check for valid characters (alphanumeric and underscore only)
        if not re.match(r"^[a-zA-Z0-9_]+$", v_stripped):
            raise ValueError(
                f"target_table '{v_stripped}' contains invalid characters. "
                "Table names can only contain alphanumeric characters and underscores (a-z, A-Z, 0-9, _). "
                "Hyphens (-) and other special characters are not allowed."
            )

        return v_stripped

    @model_validator(mode="after")
    def validate_at_least_one_field(self) -> "UpdatePipelineConfigurationModel":
        """Ensure at least one configuration field is provided and set fixed defaults."""
        # Check if at least one optional field is provided
        if not any([self.keys, self.target_table]):
            raise ValueError(
                "At least one configuration field must be provided: pipelines.keys or pipelines.target_table"
            )

        # Ensure fixed fields have the correct default values
        self.sequence_by = DEFAULT_DLT_PIPELINE_SEQUENCE_BY
        self.delete_expr = DEFAULT_DLT_PIPELINE_DELETE_EXPR
        return self


class UpdatePipelineLibrariesModel(BaseModel):
    """
    Model for updating DLT pipeline libraries and/or root folder path.

    At least one field must be provided (library_path OR root_path, or both).
    """

    library_path: Optional[str] = Field(
        None,
        alias="library_path",
        description="Workspace path to the notebook file (e.g., '/Workspace/Shared/.bundle/.../pattern-load.py')",
    )
    root_path: Optional[str] = Field(
        None,
        alias="root_path",
        description="Root folder path for pipeline files (e.g., '/Workspace/Shared/.bundle/.../pattern')",
    )

    model_config = ConfigDict(
        populate_by_name=True,
        json_schema_extra={
            "examples": [
                {"library_path": "/Workspace/Shared/dltshr/dbrx_patterns/prod/files/src/pipelines_pattern_load.py"},
                {"root_path": "/Workspace/Shared/dltshr/dbrx_patterns/prod/files/src"},
                {
                    "library_path": "/Workspace/Shared/dltshr/dbrx_patterns/prod/files/src/pipelines_pattern_load.py",
                    "root_path": "/Workspace/Shared/dltshr/dbrx_patterns/prod/files/src",
                },
            ]
        },
    )

    @field_validator("library_path")
    @classmethod
    def validate_library_path(cls, v: Optional[str]) -> Optional[str]:
        """
        Validate library path is not empty and starts with /Workspace or /Repos.

        Library paths must:
        - Start with /Workspace or /Repos
        - Not be empty
        - End with .py (Python notebook)
        - Be a valid workspace path
        """
        if v is None:
            return v
        if not v or not v.strip():
            raise ValueError("library_path cannot be empty")

        v_stripped = v.strip()

        # Check if it starts with valid workspace prefix
        if not (v_stripped.startswith("/Workspace/") or v_stripped.startswith("/Repos/")):
            raise ValueError(
                f"library_path '{v_stripped}' must start with '/Workspace/' or '/Repos/'. "
                "Library paths must be valid workspace paths."
            )

        # Check if it ends with .py (Python notebook/file)
        if not v_stripped.endswith(".py"):
            raise ValueError(
                f"library_path '{v_stripped}' must end with '.py'. " "DLT pipelines require Python notebook files."
            )

        return v_stripped

    @field_validator("root_path")
    @classmethod
    def validate_root_path(cls, v: Optional[str]) -> Optional[str]:
        """
        Validate root path is not empty and starts with /Workspace or /Repos.

        Root paths must:
        - Start with /Workspace or /Repos
        - Not be empty
        - Be a valid workspace directory path
        """
        if v is None:
            return v
        if not v or not v.strip():
            raise ValueError("root_path cannot be empty")

        v_stripped = v.strip()

        # Check if it starts with valid workspace prefix
        if not (v_stripped.startswith("/Workspace/") or v_stripped.startswith("/Repos/")):
            raise ValueError(
                f"root_path '{v_stripped}' must start with '/Workspace/' or '/Repos/'. "
                "Root paths must be valid workspace paths."
            )

        # Root path should be a directory, not a file (shouldn't end with .py, .sql, etc.)
        if v_stripped.endswith((".py", ".sql", ".scala", ".r")):
            raise ValueError(
                f"root_path '{v_stripped}' appears to be a file path, not a directory. "
                "Root path should be a folder/directory path."
            )

        return v_stripped

    @model_validator(mode="after")
    def validate_at_least_one_field(self) -> "UpdatePipelineLibrariesModel":
        """Ensure at least one field is provided (library_path or root_path)."""
        if not any([self.library_path, self.root_path]):
            raise ValueError("At least one field must be provided: library_path or root_path")
        return self


class UpdatePipelineNotificationsModel(BaseModel):
    """
    Model for adding or removing DLT pipeline notification recipients.

    Used by both the ``/notifications/add`` and ``/notifications/remove`` endpoints
    to manage pipeline notification subscriptions per event type.

    Fields:
        notifications_list: One or more email addresses and/or Azure AD group names.
        notification_type: Optional list of event types to target.

    **Add** (``PUT .../notifications/add``): when ``notification_type`` is omitted, recipients
    are added to ``on_success`` and ``on_failure`` only (pipeline + schedule job). Include
    ``on_start`` only when you pass it explicitly (DB / job start lists).

    **Remove** (``PUT .../notifications/remove``): when ``notification_type`` is omitted,
    recipients are removed from ``on_success`` and ``on_failure`` only (pipeline + schedule).
    Include ``on_start`` explicitly to remove from start lists.

    Notification Type Schema:
        Valid values for ``notification_type`` (case-sensitive):

        +----------------+---------------------------------------------------------------+
        | Value          | Description                                                   |
        +================+===============================================================+
        | ``on_success`` | Triggered when a pipeline update completes successfully.      |
        +----------------+---------------------------------------------------------------+
        | ``on_failure`` | Triggered when a pipeline update fails.                       |
        +----------------+---------------------------------------------------------------+
        | ``on_start``   | Pipeline/job start (DLT has no native start alert; DB and     |
        |                | job email notifications may still use ``on_start``).        |
        +----------------+---------------------------------------------------------------+

        - Pass one or more values as a list: ``["on_failure"]``, ``["on_success", "on_failure"]``
        - Defaults depend on the endpoint; see **Add** / **Remove** above.

    Example — Add recipients to failure notifications only:
        .. code-block:: json

            {
                "notifications_list": ["oncall@company.com", "pager-duty-team"],
                "notification_type": ["on_failure"]
            }

    Example — Add recipients to success and failure (default for add when types omitted):
        .. code-block:: json

            {
                "notifications_list": ["admin@company.com", "data-engineering-team"]
            }

    Example — Add recipients to success and failure only:
        .. code-block:: json

            {
                "notifications_list": ["reports@company.com"],
                "notification_type": ["on_success", "on_failure"]
            }

    Example — Remove recipients from start notifications only:
        .. code-block:: json

            {
                "notifications_list": ["old-user@company.com"],
                "notification_type": ["on_start"]
            }
    """

    notifications_list: List[str] = Field(
        ...,
        alias="notifications_list",
        description=(
            "List of email addresses or Azure AD group names for notifications. "
            "At least one recipient is required. "
            "Examples: ['admin@company.com', 'data-engineering-team', 'monitoring-alerts']"
        ),
        min_length=1,
    )
    notification_type: Optional[List[str]] = Field(
        default=None,
        description=(
            "Event types to target. Valid values: 'on_success', 'on_failure', 'on_start'. "
            "For **add** and **remove**: omitted means on_success + on_failure only. "
            "Example: ['on_failure'] to only affect failure notifications."
        ),
    )

    model_config = ConfigDict(
        populate_by_name=True,
        json_schema_extra={
            "examples": [
                {
                    "notifications_list": ["user@example.com", "data-engineering-team"],
                    "_comment": "Add: on_success + on_failure when types omitted",
                },
                {
                    "notifications_list": ["oncall@company.com"],
                    "notification_type": ["on_failure"],
                    "_comment": "Only affects failure notifications",
                },
                {
                    "notifications_list": ["reports@company.com", "exec-dashboard-team"],
                    "notification_type": ["on_success", "on_failure"],
                    "_comment": "Affects success and failure notifications only",
                },
                {
                    "notifications_list": [
                        "admin@company.com",
                        "data_team",
                        "monitoring-alerts",
                        "devops@company.com",
                    ],
                    "_comment": "Multiple recipients; default add/remove types are on_success + on_failure",
                },
            ]
        },
    )

    @field_validator("notification_type")
    @classmethod
    def validate_notification_type(cls, v: Optional[List[str]]) -> Optional[List[str]]:
        """Validate notification_type values."""
        if v is not None:
            valid = {"on_success", "on_failure", "on_start"}
            invalid = set(v) - valid
            if invalid:
                raise ValueError(f"Invalid notification_type(s): {invalid}. " f"Valid values: {sorted(valid)}")
        return v

    @field_validator("notifications_list")
    @classmethod
    def validate_notifications(cls, v: List[str]) -> List[str]:
        """
        Validate notification recipients (email addresses or AD group names).

        Accepts:
            - Email addresses (e.g., user@example.com)
            - AD group names (e.g., data-engineering-team, admin_group)

        Raises:
            ValueError: If a recipient is neither a valid email nor a valid AD group name
        """
        if not v:
            raise ValueError("notifications_list cannot be empty")

        validated_list = []
        for recipient in v:
            recipient_stripped = recipient.strip()
            if not recipient_stripped:
                raise ValueError("Notification recipient cannot be empty")

            # Check if it's a valid email or AD group name
            # Email regex pattern
            email_pattern = r"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+$"
            # AD group name pattern (alphanumeric, underscores, hyphens)
            ad_group_pattern = r"^[a-zA-Z0-9_-]+$"

            is_email = re.match(email_pattern, recipient_stripped)
            is_ad_group = re.match(ad_group_pattern, recipient_stripped)

            if not (is_email or is_ad_group):
                raise ValueError(
                    f"Invalid notification recipient '{recipient_stripped}'. "
                    "Must be either a valid email address (user@example.com) or "
                    "an AD group name (alphanumeric with underscores/hyphens)."
                )

            validated_list.append(recipient_stripped)

        return validated_list


class UpdatePipelineTagsModel(BaseModel):
    """
    Model for updating DLT pipeline tags.

    Allows adding or updating tags (key-value pairs) for a pipeline.
    Tags are used for organization, cost tracking, and resource management.
    """

    tags: Dict[str, str] = Field(
        ...,
        alias="tags",
        description="Dictionary of tag key-value pairs",
        min_length=1,
    )

    model_config = ConfigDict(
        populate_by_name=True,
        json_schema_extra={
            "examples": [
                {"tags": {"env": "prod", "team": "data-engineering"}},
                {
                    "tags": {
                        "environment": "production",
                        "team": "data-engineering",
                        "cost_center": "analytics",
                        "owner": "admin@example.com",
                        "project": "deltashare",
                    }
                },
            ]
        },
    )

    @field_validator("tags")
    @classmethod
    def validate_tags(cls, v: Dict[str, str]) -> Dict[str, str]:
        """
        Validate tag key-value pairs.

        Rules:
        - Keys and values cannot be empty
        - Keys should be alphanumeric with underscores, hyphens, or dots
        - Values can contain more characters but should be reasonable

        Raises:
            ValueError: If any tag key or value is invalid
        """
        if not v:
            raise ValueError("tags dictionary cannot be empty")

        validated_tags = {}
        for key, value in v.items():
            # Validate key
            key_stripped = key.strip()
            if not key_stripped:
                raise ValueError("Tag key cannot be empty")

            # Tag key pattern: alphanumeric, underscores, hyphens, dots
            if not re.match(r"^[a-zA-Z0-9_.-]+$", key_stripped):
                raise ValueError(
                    f"Invalid tag key '{key_stripped}'. "
                    "Keys can only contain alphanumeric characters, underscores, hyphens, and dots (a-z, A-Z, 0-9, _, -, .)."
                )

            # Validate value
            value_stripped = value.strip() if value else ""
            if not value_stripped:
                raise ValueError(f"Tag value for key '{key_stripped}' cannot be empty")

            # Tag value can be more flexible but should be reasonable
            if len(value_stripped) > 256:
                raise ValueError(f"Tag value for key '{key_stripped}' is too long (max 256 characters)")

            validated_tags[key_stripped] = value_stripped

        return validated_tags


class UpdatePipelineTagsRemoveModel(BaseModel):
    """
    Model for removing tags from DLT pipelines.

    Allows removing specific tag keys from the pipeline.
    """

    tag_keys: List[str] = Field(
        ...,
        alias="tag_keys",
        description="List of tag keys to remove",
        min_length=1,
    )

    model_config = ConfigDict(
        populate_by_name=True,
        json_schema_extra={
            "examples": [
                {"tag_keys": ["old_env", "deprecated_tag"]},
                {"tag_keys": ["cost_center", "owner", "billing_group"]},
            ]
        },
    )

    @field_validator("tag_keys")
    @classmethod
    def validate_tag_keys(cls, v: List[str]) -> List[str]:
        """
        Validate tag keys.

        Rules:
        - Keys cannot be empty
        - Keys should be alphanumeric with underscores, hyphens, or dots

        Raises:
            ValueError: If any tag key is invalid
        """
        if not v:
            raise ValueError("tag_keys list cannot be empty")

        validated_keys = []
        for key in v:
            key_stripped = key.strip()
            if not key_stripped:
                raise ValueError("Tag key cannot be empty")

            # Tag key pattern: alphanumeric, underscores, hyphens, dots
            if not re.match(r"^[a-zA-Z0-9_.-]+$", key_stripped):
                raise ValueError(
                    f"Invalid tag key '{key_stripped}'. "
                    "Keys can only contain alphanumeric characters, underscores, hyphens, and dots (a-z, A-Z, 0-9, _, -, .)."
                )

            validated_keys.append(key_stripped)

        return validated_keys


class UpdatePipelineContinuousModel(BaseModel):
    """
    Model for updating DLT pipeline continuous mode.

    Continuous mode determines whether the pipeline runs continuously or in triggered mode.
    - continuous=True: Pipeline processes data continuously as it arrives
    - continuous=False: Pipeline runs in triggered mode (manual or scheduled)
    """

    continuous: bool = Field(
        ...,
        description="Whether the pipeline should run in continuous mode (True) or triggered mode (False)",
    )

    model_config = ConfigDict(
        populate_by_name=True,
        json_schema_extra={
            "examples": [
                {"continuous": True},
                {"continuous": False},
            ]
        },
    )


# =============================================================================
# Merge Incremental Pipeline (Jobs API)
# =============================================================================


class MergeIncrementalConfigurationModel(BaseModel):
    """
    Configuration model for merge incremental pipeline jobs.

    Maps to CLI arguments passed to merge_pattern_load.py via --sync.* parameters.

    Required Fields:
        source_table: Source table in format catalog.schema.table
        target_table: Target table in format catalog.schema.table
        keys: Primary key column(s), comma-separated
        scd_type: SCD type ("1" or "2")
        sequence_by: Watermark/sequence column for incremental tracking

    Optional Fields:
        lookback_interval: Lookback window (e.g. "1 HOUR")
        enable_schema_evolution_check: Enable schema evolution detection (default: True)
    """

    source_table: str = Field(
        ...,
        alias="sync.source_table",
        description="Source table (catalog.schema.table)",
    )
    target_table: str = Field(
        ...,
        alias="sync.target_table",
        description="Target table (catalog.schema.table)",
    )
    keys: str = Field(
        ...,
        alias="sync.keys",
        description="Primary key column(s), comma-separated",
    )
    scd_type: str = Field(
        ...,
        alias="sync.scd_type",
        description="SCD type (1 or 2)",
    )
    sequence_by: str = Field(
        ...,
        alias="sync.sequence_by",
        description="Watermark/sequence column for incremental tracking",
    )
    lookback_interval: Optional[str] = Field(
        default=None,
        alias="sync.lookback_interval",
        description="Lookback interval (e.g. '1 HOUR')",
    )
    enable_schema_evolution_check: bool = Field(
        default=True,
        alias="sync.enable_schema_evolution_check",
        description="Enable intelligent schema evolution detection (default: True)",
    )

    model_config = ConfigDict(
        populate_by_name=True,
        json_schema_extra={
            "example": {
                "sync.source_table": "dltshr_dev.02_silver.category_data",
                "sync.target_table": "dltshr_prod.03_gold.category_data_watermark_incremental",
                "sync.keys": "id",
                "sync.scd_type": "2",
                "sync.sequence_by": "created_date",
                "sync.lookback_interval": "1 HOUR",
                "sync.enable_schema_evolution_check": True,
            }
        },
    )

    @field_validator("source_table")
    @classmethod
    def validate_source_table(cls, v: str) -> str:
        """Validate source table format (catalog.schema.table)."""
        if not v or not v.strip():
            raise ValueError("source_table cannot be empty")
        parts = v.strip().split(".")
        if len(parts) != 3:
            raise ValueError("source_table must be in format: catalog.schema.table")
        for part_name, part_value in [("catalog", parts[0]), ("schema", parts[1]), ("table", parts[2])]:
            if not part_value.strip():
                raise ValueError(f"{part_name} name cannot be empty in source_table")
            if not re.match(r"^[a-zA-Z0-9_]+$", part_value.strip()):
                raise ValueError(
                    f"{part_name} '{part_value}' contains invalid characters. "
                    "Names can only contain alphanumeric characters and underscores."
                )
        return v.strip()

    @field_validator("target_table")
    @classmethod
    def validate_target_table(cls, v: str) -> str:
        """Validate target table format (catalog.schema.table)."""
        if not v or not v.strip():
            raise ValueError("target_table cannot be empty")
        parts = v.strip().split(".")
        if len(parts) != 3:
            raise ValueError("target_table must be in format: catalog.schema.table")
        for part_name, part_value in [("catalog", parts[0]), ("schema", parts[1]), ("table", parts[2])]:
            if not part_value.strip():
                raise ValueError(f"{part_name} name cannot be empty in target_table")
            if not re.match(r"^[a-zA-Z0-9_]+$", part_value.strip()):
                raise ValueError(
                    f"{part_name} '{part_value}' contains invalid characters. "
                    "Names can only contain alphanumeric characters and underscores."
                )
        return v.strip()

    @field_validator("keys")
    @classmethod
    def validate_keys(cls, v: str) -> str:
        """Validate that keys is not empty and contains valid column names."""
        if not v or not v.strip():
            raise ValueError("keys cannot be empty")
        for key in v.split(","):
            key_stripped = key.strip()
            if not key_stripped:
                raise ValueError("Key column name cannot be empty")
            if not re.match(r"^[a-zA-Z0-9_]+$", key_stripped):
                raise ValueError(
                    f"Key column '{key_stripped}' contains invalid characters. "
                    "Column names can only contain alphanumeric characters and underscores."
                )
        return v.strip()

    @field_validator("scd_type")
    @classmethod
    def validate_scd_type(cls, v: str) -> str:
        """Validate SCD type is either 1 or 2."""
        if v not in ["1", "2"]:
            raise ValueError("scd_type must be either '1' or '2'")
        return v

    @field_validator("sequence_by")
    @classmethod
    def validate_sequence_by(cls, v: str) -> str:
        """Validate that sequence_by column name is not empty and valid."""
        if not v or not v.strip():
            raise ValueError("sequence_by cannot be empty")
        v_stripped = v.strip()
        if not re.match(r"^[a-zA-Z0-9_]+$", v_stripped):
            raise ValueError(
                f"sequence_by column '{v_stripped}' contains invalid characters. "
                "Column names can only contain alphanumeric characters and underscores."
            )
        return v_stripped

    @field_validator("lookback_interval")
    @classmethod
    def validate_lookback_interval(cls, v: Optional[str]) -> Optional[str]:
        """Validate lookback interval format (e.g. '1 HOUR', '30 MINUTES')."""
        if v is None:
            return v
        if not v or not v.strip():
            raise ValueError("lookback_interval cannot be empty if provided")
        v_stripped = v.strip()
        if not re.match(r"^\d+\s+(SECOND|SECONDS|MINUTE|MINUTES|HOUR|HOURS|DAY|DAYS)$", v_stripped, re.IGNORECASE):
            raise ValueError(
                f"Invalid lookback_interval '{v_stripped}'. "
                "Must be in format: '<number> <unit>' (e.g. '1 HOUR', '30 MINUTES', '7 DAYS')"
            )
        return v_stripped


class MergeJobAutoScaleModel(BaseModel):
    """Autoscale configuration for merge job clusters."""

    min_workers: int = Field(default=1, ge=1, le=10, description="Minimum number of workers (1-10)")
    max_workers: int = Field(default=5, ge=1, le=10, description="Maximum number of workers (1-10)")

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "min_workers": 1,
                "max_workers": 5,
            }
        }
    )

    @model_validator(mode="after")
    def validate_worker_range(self) -> "MergeJobAutoScaleModel":
        """Ensure max_workers >= min_workers + 1."""
        if self.max_workers < self.min_workers + 1:
            raise ValueError(
                f"max_workers ({self.max_workers}) must be at least min_workers + 1 ({self.min_workers + 1})"
            )
        return self


class MergeJobClusterConfigModel(BaseModel):
    """
    Cluster configuration for merge incremental jobs when serverless=False.

    Defaults match the production cluster spec from clusters.yml (d4s_v3_job).
    """

    spark_version: str = Field(default="15.4.x-scala2.12", description="Spark runtime version")
    node_type_id: str = Field(default="Standard_D4s_v3", description="Worker node Azure VM type")
    driver_node_type_id: str = Field(default="Standard_D4s_v3", description="Driver node Azure VM type")
    autoscale: MergeJobAutoScaleModel = Field(
        default_factory=MergeJobAutoScaleModel,
        description="Autoscale configuration",
    )

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "spark_version": "15.4.x-scala2.12",
                "node_type_id": "Standard_D4s_v3",
                "driver_node_type_id": "Standard_D4s_v3",
                "autoscale": {"min_workers": 1, "max_workers": 5},
            }
        }
    )


class MergeJobScheduleModel(BaseModel):
    """
    Schedule configuration for merge jobs using Quartz cron expressions.

    Args:
        cron_expression: Quartz cron expression (6 fields: sec min hour day-of-month month day-of-week)
        time_zone: IANA timezone identifier (default: UTC)
        paused: Whether the schedule starts paused (default: False)
    """

    cron_expression: str = Field(
        ...,
        description="Quartz cron expression (e.g. '0 0 12 * * ?')",
    )
    time_zone: str = Field(default="UTC", description="IANA timezone (e.g. 'America/New_York', 'UTC')")
    paused: bool = Field(default=False, description="Start schedule in paused state (default: False)")

    @field_validator("cron_expression")
    @classmethod
    def validate_cron(cls, v: str) -> str:
        """Validate Quartz cron expression has 6 or 7 fields."""
        v = v.strip()
        parts = v.split()
        if len(parts) not in (6, 7):
            raise ValueError(
                f"Invalid cron expression '{v}'. "
                "Quartz cron requires 6-7 fields: sec min hour day-of-month month day-of-week [year]"
            )
        return v

    @field_validator("time_zone")
    @classmethod
    def validate_timezone(cls, v: str) -> str:
        """Validate timezone is not empty."""
        v = v.strip()
        if not v:
            raise ValueError("time_zone cannot be empty")
        return v

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "cron_expression": "0 0 12 * * ?",
                "time_zone": "UTC",
                "paused": False,
            }
        }
    )


class MergeJobEmailNotificationModel(BaseModel):
    """
    Email notification configuration for merge jobs.

    Args:
        email_notifications: List of email addresses or AD group names to notify
        email_notification_type: List of event types to notify on (default: ["on_failure", "on_start"])
    """

    email_notifications: List[str] = Field(
        ...,
        min_length=1,
        description="List of email addresses or AD group names for notifications",
    )
    email_notification_type: List[str] = Field(
        default_factory=lambda: ["on_failure", "on_start"],
        description="Event types to notify on: 'on_success', 'on_start', 'on_failure' (default: ['on_failure', 'on_start'])",
    )

    @field_validator("email_notifications")
    @classmethod
    def validate_emails(cls, v: List[str]) -> List[str]:
        """Validate notification recipients (email addresses or AD group names)."""
        validated = []
        for entry in v:
            entry = entry.strip()
            if not entry:
                raise ValueError("Notification recipient cannot be empty")
            if "@" in entry:
                if "." not in entry.split("@")[-1]:
                    raise ValueError(f"Invalid email address: '{entry}'")
            else:
                if not re.match(r"^[a-zA-Z0-9_.@\-]+$", entry):
                    raise ValueError(
                        f"Invalid AD group name: '{entry}'. "
                        "Names can only contain alphanumeric characters, underscores, hyphens, and dots."
                    )
            validated.append(entry)
        return validated

    @field_validator("email_notification_type")
    @classmethod
    def validate_notification_types(cls, v: List[str]) -> List[str]:
        """Validate notification types are from allowed values."""
        allowed = {"on_success", "on_start", "on_failure"}
        validated = []
        for t in v:
            t = t.strip().lower()
            if t not in allowed:
                raise ValueError(f"Invalid notification type '{t}'. Allowed: {', '.join(sorted(allowed))}")
            validated.append(t)
        if not validated:
            raise ValueError("At least one notification type is required")
        return validated

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "email_notifications": ["user@example.com", "data-engineering-team"],
                "email_notification_type": ["on_failure", "on_start"],
            }
        }
    )


class AddJobNotificationsRequest(BaseModel):
    """
    Request model for adding or updating notifications on an existing job.

    Can be used to:
    - Add new recipients with specified event types
    - Change event types for existing recipients (re-submit with new types)

    Args:
        email_notifications: List of email addresses or AD group names
        email_notification_type: Event types to notify on (default: on_success, on_failure, on_start)
    """

    email_notifications: List[str] = Field(
        ...,
        min_length=1,
        description="List of email addresses or AD group names to add/update",
    )
    email_notification_type: List[str] = Field(
        default_factory=lambda: ["on_success", "on_failure", "on_start"],
        description=(
            "Event types to notify on: 'on_success', 'on_start', 'on_failure'. " "Default when omitted: all three."
        ),
    )

    @field_validator("email_notifications")
    @classmethod
    def validate_emails(cls, v: List[str]) -> List[str]:
        """Validate notification recipients (email addresses or AD group names)."""
        validated = []
        for entry in v:
            entry = entry.strip()
            if not entry:
                raise ValueError("Notification recipient cannot be empty")
            if "@" in entry:
                if "." not in entry.split("@")[-1]:
                    raise ValueError(f"Invalid email address: '{entry}'")
            else:
                if not re.match(r"^[a-zA-Z0-9_.@\-]+$", entry):
                    raise ValueError(
                        f"Invalid AD group name: '{entry}'. "
                        "Names can only contain alphanumeric characters, underscores, hyphens, and dots."
                    )
            validated.append(entry)
        return validated

    @field_validator("email_notification_type")
    @classmethod
    def validate_notification_types(cls, v: List[str]) -> List[str]:
        """Validate notification types are from allowed values."""
        allowed = {"on_success", "on_start", "on_failure"}
        validated = []
        for t in v:
            t = t.strip().lower()
            if t not in allowed:
                raise ValueError(f"Invalid notification type '{t}'. Allowed: {', '.join(sorted(allowed))}")
            validated.append(t)
        if not validated:
            raise ValueError("At least one notification type is required")
        return validated

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "email_notifications": ["user@example.com", "data-engineering-team"],
                "email_notification_type": ["on_success", "on_failure", "on_start"],
            }
        }
    )


class RemoveJobNotificationsRequest(BaseModel):
    """
    Request model for removing notifications from an existing job.

    Recipients are removed from the event-type lists given by
    ``email_notification_type``. When the field is omitted from the JSON body,
    the default is all three lists (on_success, on_failure, on_start).

    Args:
        email_notifications: List of email addresses or AD group names to remove
        email_notification_type: Event types to remove from (default: all three)
    """

    email_notifications: List[str] = Field(
        ...,
        min_length=1,
        description="List of email addresses or AD group names to remove",
    )
    email_notification_type: List[str] = Field(
        default_factory=lambda: ["on_success", "on_failure", "on_start"],
        description=(
            "Event types to remove recipients from: 'on_success', 'on_start', 'on_failure'. "
            "Default when omitted: all three."
        ),
    )

    @field_validator("email_notifications")
    @classmethod
    def validate_emails(cls, v: List[str]) -> List[str]:
        """Validate notification recipients are non-empty strings."""
        validated = []
        for entry in v:
            entry = entry.strip()
            if not entry:
                raise ValueError("Notification recipient cannot be empty")
            validated.append(entry)
        return validated

    @field_validator("email_notification_type")
    @classmethod
    def validate_notification_types(cls, v: List[str]) -> List[str]:
        """Validate notification types are from allowed values."""
        allowed = {"on_success", "on_start", "on_failure"}
        validated = []
        for t in v:
            t = t.strip().lower()
            if t not in allowed:
                raise ValueError(f"Invalid notification type '{t}'. Allowed: {', '.join(sorted(allowed))}")
            validated.append(t)
        if not validated:
            raise ValueError("At least one notification type is required")
        return validated

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "email_notifications": ["user@example.com", "data-engineering-team"],
                "email_notification_type": ["on_success", "on_failure", "on_start"],
            }
        }
    )


class UpdateJobLibrariesRequest(BaseModel):
    """
    Request model for updating the python_file path on a job.

    Args:
        python_file: Workspace path to the python file
    """

    python_file: str = Field(
        ...,
        min_length=1,
        description="Workspace path to the python file "
        "(e.g. /Workspace/Shared/dltshr/dbrx_patterns/prod/files/src/merge_pattern_load.py)",
    )

    @field_validator("python_file")
    @classmethod
    def validate_python_file(cls, v: str) -> str:
        """Validate the python_file path is a valid Workspace path."""
        v = v.strip()
        if not v:
            raise ValueError("python_file cannot be empty")
        if not v.startswith("/"):
            raise ValueError(f"python_file must be an absolute path starting with '/': '{v}'")
        if not v.endswith(".py"):
            raise ValueError(f"python_file must point to a Python file (.py): '{v}'")
        return v

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "python_file": "/Workspace/Shared/dltshr/dbrx_patterns/prod/files/src/merge_pattern_load.py",
            }
        }
    )


class UpdateJobCronRequest(BaseModel):
    """
    Request model for updating the cron expression on a job schedule.

    Args:
        cron_expression: Quartz cron expression (6-7 fields)
    """

    cron_expression: str = Field(
        ...,
        min_length=1,
        description="Quartz cron expression (e.g. '0 0 12 * * ?')",
    )

    @field_validator("cron_expression")
    @classmethod
    def validate_cron(cls, v: str) -> str:
        """Validate cron expression is a valid Quartz format."""
        v = v.strip().strip('"').strip("'")
        parts = v.split()
        if len(parts) not in (6, 7):
            raise ValueError(
                f"Invalid Quartz cron expression '{v}'. "
                "Must have 6-7 fields: sec min hour day-of-month month day-of-week [year]. "
                "Example: '0 0 12 * * ?' for daily at noon."
            )
        return v

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "cron_expression": "0 0 12 * * ?",
            }
        }
    )


class UpdateJobTimezoneRequest(BaseModel):
    """
    Request model for updating the timezone on a job schedule.

    Args:
        time_zone: IANA timezone identifier
    """

    time_zone: str = Field(
        default="UTC",
        min_length=1,
        description="IANA timezone (e.g. 'America/New_York', 'UTC')",
    )

    @field_validator("time_zone")
    @classmethod
    def validate_timezone(cls, v: str) -> str:
        """Validate the timezone is non-empty."""
        v = v.strip()
        if not v:
            raise ValueError("time_zone cannot be empty")
        return v

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "time_zone": "America/New_York",
            }
        }
    )


class PauseJobScheduleRequest(BaseModel):
    """
    Request model for pausing or unpausing a job schedule.

    Args:
        paused: True to pause, False to unpause (default: True)
    """

    paused: bool = Field(
        default=True,
        description="True to pause the schedule, False to unpause",
    )

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "paused": True,
            }
        }
    )


class CreateMergeIncrementalRequest(BaseModel):
    """
    Request model for creating a merge incremental pipeline job.

    When serverless=True (default), the job runs on serverless compute.
    When serverless=False, a job cluster is provisioned. If cluster_config is not
    provided, defaults are applied matching the d4s_v3_job cluster spec.

    Args:
        configuration: Sync configuration with source/target tables, keys, SCD type, etc.
        tags: Dictionary of tags for the job
        serverless: Whether to use serverless compute (default: True)
        cluster_config: Cluster configuration when serverless=False (defaults applied if omitted)
        schedule: Optional cron schedule for the job
        notifications: Optional email notification configuration
    """

    configuration: MergeIncrementalConfigurationModel = Field(
        ...,
        description="Merge incremental sync configuration",
    )
    tags: Dict[str, str] = Field(default_factory=dict, description="Job tags")
    serverless: bool = Field(default=True, description="Use serverless compute (default: True)")
    cluster_config: Optional[MergeJobClusterConfigModel] = Field(
        default=None,
        description="Default values below for serverless=False. Defaults applied if omitted.",
    )
    schedule: Optional[MergeJobScheduleModel] = Field(
        default=None,
        description="(Optional) Cron schedule — omit to create job without a schedule",
    )
    notifications: Optional[MergeJobEmailNotificationModel] = Field(
        default=None,
        description="(Optional) Email/AD group notifications — omit to create job without notifications",
    )

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "configuration": {
                    "sync.source_table": "dltshr_dev.02_silver.category_data",
                    "sync.target_table": "dltshr_prod.03_gold.category_data_watermark_incremental",
                    "sync.keys": "id",
                    "sync.scd_type": "2",
                    "sync.sequence_by": "created_date",
                    "sync.lookback_interval": "1 HOUR",
                    "sync.enable_schema_evolution_check": True,
                },
                "tags": {"sync_job": "true", "loading_strategy": "watermark_incremental"},
                "serverless": True,
                "cluster_config": {
                    "spark_version": "15.4.x-scala2.12",
                    "node_type_id": "Standard_D4s_v3",
                    "driver_node_type_id": "Standard_D4s_v3",
                    "autoscale": {"min_workers": 1, "max_workers": 5},
                },
                "schedule": {
                    "cron_expression": "0 0 12 * * ?",
                    "time_zone": "UTC",
                    "paused": False,
                },
                "notifications": {
                    "email_notifications": ["user@example.com", "data-engineering-team"],
                    "email_notification_type": ["on_failure", "on_start"],
                },
            }
        }
    )

    @model_validator(mode="after")
    def apply_cluster_defaults(self) -> "CreateMergeIncrementalRequest":
        """Auto-populate cluster_config with defaults when serverless=False."""
        if not self.serverless and self.cluster_config is None:
            self.cluster_config = MergeJobClusterConfigModel()
        return self

    @field_validator("tags")
    @classmethod
    def validate_tags(cls, v: Dict[str, str]) -> Dict[str, str]:
        """Validate tag key-value pairs."""
        validated_tags = {}
        for key, value in v.items():
            key_stripped = key.strip()
            if not key_stripped:
                raise ValueError("Tag key cannot be empty")
            if not re.match(r"^[a-zA-Z0-9_.-]+$", key_stripped):
                raise ValueError(
                    f"Invalid tag key '{key_stripped}'. "
                    "Keys can only contain alphanumeric characters, underscores, hyphens, and dots."
                )
            value_stripped = value.strip() if value else ""
            if not value_stripped:
                raise ValueError(f"Tag value for key '{key_stripped}' cannot be empty")
            if len(value_stripped) > 256:
                raise ValueError(f"Tag value for key '{key_stripped}' is too long (max 256 characters)")
            validated_tags[key_stripped] = value_stripped
        return validated_tags


# =============================================================================
# Merge Full Refresh Pipeline (Jobs API)
# =============================================================================


class MergeFullRefreshConfigurationModel(BaseModel):
    """
    Configuration model for merge full refresh pipeline jobs.

    Maps to CLI arguments passed to merge_pattern_load.py via --sync.* parameters.
    Full refresh is simpler than incremental -- no keys, sequence_by, or lookback needed.

    Required Fields:
        source_table: Source table in format catalog.schema.table
        target_table: Target table in format catalog.schema.table
    """

    source_table: str = Field(
        ...,
        alias="sync.source_table",
        description="Source table (catalog.schema.table)",
    )
    target_table: str = Field(
        ...,
        alias="sync.target_table",
        description="Target table (catalog.schema.table)",
    )

    model_config = ConfigDict(
        populate_by_name=True,
        json_schema_extra={
            "example": {
                "sync.source_table": "dltshr_dev.02_silver.category_data_1",
                "sync.target_table": "dltshr_prod.03_gold.category_data_full_refresh",
            }
        },
    )

    @field_validator("source_table")
    @classmethod
    def validate_source_table(cls, v: str) -> str:
        """Validate source table format (catalog.schema.table)."""
        if not v or not v.strip():
            raise ValueError("source_table cannot be empty")
        parts = v.strip().split(".")
        if len(parts) != 3:
            raise ValueError("source_table must be in format: catalog.schema.table")
        for part_name, part_value in [("catalog", parts[0]), ("schema", parts[1]), ("table", parts[2])]:
            if not part_value.strip():
                raise ValueError(f"{part_name} name cannot be empty in source_table")
            if not re.match(r"^[a-zA-Z0-9_]+$", part_value.strip()):
                raise ValueError(
                    f"{part_name} '{part_value}' contains invalid characters. "
                    "Names can only contain alphanumeric characters and underscores."
                )
        return v.strip()

    @field_validator("target_table")
    @classmethod
    def validate_target_table(cls, v: str) -> str:
        """Validate target table format (catalog.schema.table)."""
        if not v or not v.strip():
            raise ValueError("target_table cannot be empty")
        parts = v.strip().split(".")
        if len(parts) != 3:
            raise ValueError("target_table must be in format: catalog.schema.table")
        for part_name, part_value in [("catalog", parts[0]), ("schema", parts[1]), ("table", parts[2])]:
            if not part_value.strip():
                raise ValueError(f"{part_name} name cannot be empty in target_table")
            if not re.match(r"^[a-zA-Z0-9_]+$", part_value.strip()):
                raise ValueError(
                    f"{part_name} '{part_value}' contains invalid characters. "
                    "Names can only contain alphanumeric characters and underscores."
                )
        return v.strip()


class CreateMergeFullRefreshRequest(BaseModel):
    """
    Request model for creating a merge full refresh pipeline job.

    When serverless=True (default), the job runs on serverless compute.
    When serverless=False, a job cluster is provisioned. If cluster_config is not
    provided, defaults are applied matching the d4s_v3_job cluster spec.

    Args:
        configuration: Sync configuration with source and target tables
        tags: Dictionary of tags for the job
        serverless: Whether to use serverless compute (default: True)
        cluster_config: Cluster configuration when serverless=False (defaults applied if omitted)
        schedule: Optional cron schedule for the job
        notifications: Optional email notification configuration
    """

    configuration: MergeFullRefreshConfigurationModel = Field(
        ...,
        description="Merge full refresh sync configuration",
    )
    tags: Dict[str, str] = Field(default_factory=dict, description="Job tags")
    serverless: bool = Field(default=True, description="Use serverless compute (default: True)")
    cluster_config: Optional[MergeJobClusterConfigModel] = Field(
        default=None,
        description="Default values below for serverless=False. Defaults applied if omitted.",
    )
    schedule: Optional[MergeJobScheduleModel] = Field(
        default=None,
        description="(Optional) Cron schedule — omit to create job without a schedule",
    )
    notifications: Optional[MergeJobEmailNotificationModel] = Field(
        default=None,
        description="(Optional) Email/AD group notifications — omit to create job without notifications",
    )

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "configuration": {
                    "sync.source_table": "dltshr_dev.02_silver.category_data_1",
                    "sync.target_table": "dltshr_prod.03_gold.category_data_full_refresh",
                },
                "tags": {"sync_job": "true", "loading_strategy": "full_refresh"},
                "serverless": True,
                "cluster_config": {
                    "spark_version": "15.4.x-scala2.12",
                    "node_type_id": "Standard_D4s_v3",
                    "driver_node_type_id": "Standard_D4s_v3",
                    "autoscale": {"min_workers": 1, "max_workers": 5},
                },
                "schedule": {
                    "cron_expression": "0 0 12 * * ?",
                    "time_zone": "UTC",
                    "paused": False,
                },
                "notifications": {
                    "email_notifications": ["user@example.com", "data-engineering-team"],
                    "email_notification_type": ["on_failure", "on_start"],
                },
            }
        }
    )

    @model_validator(mode="after")
    def apply_cluster_defaults(self) -> "CreateMergeFullRefreshRequest":
        """Auto-populate cluster_config with defaults when serverless=False."""
        if not self.serverless and self.cluster_config is None:
            self.cluster_config = MergeJobClusterConfigModel()
        return self

    @field_validator("tags")
    @classmethod
    def validate_tags(cls, v: Dict[str, str]) -> Dict[str, str]:
        """Validate tag key-value pairs."""
        validated_tags = {}
        for key, value in v.items():
            key_stripped = key.strip()
            if not key_stripped:
                raise ValueError("Tag key cannot be empty")
            if not re.match(r"^[a-zA-Z0-9_.-]+$", key_stripped):
                raise ValueError(
                    f"Invalid tag key '{key_stripped}'. "
                    "Keys can only contain alphanumeric characters, underscores, hyphens, and dots."
                )
            value_stripped = value.strip() if value else ""
            if not value_stripped:
                raise ValueError(f"Tag value for key '{key_stripped}' cannot be empty")
            if len(value_stripped) > 256:
                raise ValueError(f"Tag value for key '{key_stripped}' is too long (max 256 characters)")
            validated_tags[key_stripped] = value_stripped
        return validated_tags
