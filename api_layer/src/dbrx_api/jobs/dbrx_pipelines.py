"""Module for managing Databricks DLT pipelines for Delta Sharing."""

import time
from datetime import datetime
from datetime import timezone
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple

try:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.pipelines import CreatePipelineResponse
    from databricks.sdk.service.pipelines import FileLibrary
    from databricks.sdk.service.pipelines import GetPipelineResponse
    from databricks.sdk.service.pipelines import Notifications
    from databricks.sdk.service.pipelines import PipelineCluster
    from databricks.sdk.service.pipelines import PipelineClusterAutoscale
    from databricks.sdk.service.pipelines import PipelineClusterAutoscaleMode
    from databricks.sdk.service.pipelines import PipelineLibrary
    from databricks.sdk.service.pipelines import PipelineState
    from databricks.sdk.service.pipelines import PipelineStateInfo
    from databricks.sdk.service.pipelines import UpdateInfo

    DATABRICKS_SDK_AVAILABLE = True
except ImportError:
    DATABRICKS_SDK_AVAILABLE = False
    CreatePipelineResponse = None  # type: ignore[misc, assignment]
    GetPipelineResponse = None  # type: ignore[misc, assignment]
    UpdateInfo = None  # type: ignore[misc, assignment]
    PipelineStateInfo = None  # type: ignore[misc, assignment]

from dbrx_api.dbrx_auth.token_gen import get_auth_token
from dbrx_api.monitoring.logger import logger


class UnresolvedPipelineTargetFqnError(ValueError):
    """Raised when UC catalog and schema cannot form a 3-tier pipeline target FQN."""


def build_uc_pipeline_target_fqn(
    catalog: Optional[str],
    schema: Optional[str],
    short_table: str,
) -> str:
    """Build Unity Catalog ``catalog.schema.table`` for pipeline target collision checks.

    DLT pipeline spec exposes the UC catalog as ``spec.catalog`` and the schema as
    ``spec.target``; ``pipelines.target_table`` holds the table name only.

    Args:
        catalog: Pipeline spec catalog name.
        schema: Pipeline spec target schema name.
        short_table: Value of ``pipelines.target_table`` (no dots).

    Returns:
        Three-part FQN string.

    Raises:
        UnresolvedPipelineTargetFqnError: If catalog, schema, or table is missing/blank.
    """
    if short_table is None or not str(short_table).strip():
        raise UnresolvedPipelineTargetFqnError("pipelines.target_table is empty; cannot resolve target FQN.")
    _tbl = str(short_table).strip()
    _cat = (catalog or "").strip()
    _sch = (schema or "").strip()
    if not _cat or not _sch:
        raise UnresolvedPipelineTargetFqnError(
            "Cannot resolve 3-tier target FQN: pipeline spec is missing catalog or target (schema). "
            "Uniqueness against the workflow database cannot be verified."
        )
    return f"{_cat}.{_sch}.{_tbl}"


def merge_pipeline_tags_from_get_response(full: Any) -> dict[str, str]:
    """Merge ``spec.tags`` with the default cluster's ``custom_tags`` (spec wins on duplicates).

    Cluster-backed pipelines often store tags only on ``clusters[].custom_tags``; serverless
    specs use ``spec.tags``. Continuous compute transitions must pass the merged map into
    ``update_pipeline_target_configuration`` so Databricks does not drop tags between phases.

    Args:
        full: Result of ``w_client.pipelines.get`` (or any object with a ``spec``).

    Returns:
        Combined tag map (possibly empty).
    """
    spec_obj = getattr(full, "spec", None)
    spec_tags: dict[str, str] = {}
    if spec_obj and getattr(spec_obj, "tags", None):
        spec_tags = dict(spec_obj.tags)
    cluster_tags: dict[str, str] = {}
    if spec_obj and getattr(spec_obj, "clusters", None):
        for cl in spec_obj.clusters:
            if getattr(cl, "label", None) in ("default", None):
                ct = getattr(cl, "custom_tags", None)
                if ct and hasattr(ct, "items"):
                    cluster_tags = dict(ct)
                break
    return {**cluster_tags, **spec_tags}


def _fill_missing_notifications_tags_from_pipeline_get_raw_put(
    w_client: Any,
    pipeline_id: str,
    pipeline_name: str,
    body: dict[str, Any],
) -> None:
    """Re-fetch pipeline so raw PUT body includes notifications/tags when omitted (PUT replaces full spec)."""
    try:
        existing_full = w_client.pipelines.get(pipeline_id=pipeline_id)
        if "notifications" not in body:
            if existing_full.spec and getattr(existing_full.spec, "notifications", None):
                serialized: list[Any] = []
                for n in existing_full.spec.notifications:
                    try:
                        serialized.append(n.as_dict() if hasattr(n, "as_dict") else n)
                    except Exception as ser_err:
                        logger.warning(
                            "Pipeline {}: skip notification serialization before raw PUT: {}",
                            pipeline_name,
                            ser_err,
                        )
                if serialized:
                    body["notifications"] = serialized
        if "tags" not in body:
            merged = merge_pipeline_tags_from_get_response(existing_full)
            if merged:
                body["tags"] = dict(merged)
    except Exception as e:
        logger.warning(
            "Pipeline {}: failed to preserve notifications/tags from GET before raw PUT: {}",
            pipeline_name,
            e,
        )


def _fill_missing_notifications_tags_in_update_params(
    w_client: Any,
    pipeline_id: str,
    pipeline_name: str,
    update_params: dict[str, Any],
) -> None:
    """Before ``pipelines.update``, fill notifications/tags from GET when caller omitted them."""
    try:
        existing_full = w_client.pipelines.get(pipeline_id=pipeline_id)
        if "notifications" not in update_params:
            if existing_full.spec and getattr(existing_full.spec, "notifications", None):
                update_params["notifications"] = list(existing_full.spec.notifications)
        if "tags" not in update_params:
            merged = merge_pipeline_tags_from_get_response(existing_full)
            if merged:
                update_params["tags"] = dict(merged)
    except Exception as e:
        logger.warning(
            "Pipeline {}: failed to preserve notifications/tags from GET before pipelines.update: {}",
            pipeline_name,
            e,
        )


def list_pipelines(
    dltshr_workspace_url: str,
    max_results: Optional[int] = None,
) -> List[GetPipelineResponse]:
    """
    List Databricks DLT pipelines with optional filtering.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        max_results: Maximum number of pipelines to return (None = all)
        filter_expr: Optional SQL-like filter (e.g., "name LIKE '%pattern%'")

    Returns:
        List of GetPipelineResponse objects

    Raises:
        Exception: If authentication or API call fails

    Example:
        >>> pipelines = list_pipelines(
        ...     "https://adb-123.azuredatabricks.net/",
        ...     filter_expr="name LIKE '%dlt-pattern%'"
        ... )
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    session_token = get_auth_token(datetime.now(timezone.utc))[0]
    w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

    all_pipelines = []

    # Use SDK's list_pipelines with automatic pagination
    for pipeline in w_client.pipelines.list_pipelines(max_results=max_results):
        all_pipelines.append(pipeline)

    return all_pipelines


def list_pipelines_with_search_criteria(
    dltshr_workspace_url: str,
    max_results: Optional[int] = None,
    filter_expr: Optional[str] = None,
) -> List[GetPipelineResponse]:
    """
    List Databricks DLT pipelines with optional filtering.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        max_results: Maximum number of pipelines to return (None = all)
        filter_expr: Search string to filter pipeline names (case-insensitive substring match)

    Returns:
        List of GetPipelineResponse objects

    Raises:
        Exception: If authentication or API call fails

    Example:
        >>> pipelines = list_pipelines_with_search_criteria(
        ...     "https://adb-123.azuredatabricks.net/",
        ...     filter_expr="pattern"
        ... )
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    session_token = get_auth_token(datetime.now(timezone.utc))[0]
    w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

    all_pipelines = []
    filter_expr_name = f"name like '%{filter_expr}%'"
    # Get all pipelines first
    pipelines = w_client.pipelines.list_pipelines(filter=filter_expr_name, max_results=max_results)
    for pipeline in pipelines:
        all_pipelines.append(pipeline)
    return all_pipelines


def get_pipeline_by_name(
    dltshr_workspace_url: str,
    pipeline_name: str,
) -> GetPipelineResponse | None:
    """
    Get details of a specific DLT pipeline by name.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        pipeline_name: Exact pipeline name (case-sensitive)

    Returns:
        GetPipelineResponse object or None if not found

    Raises:
        Exception: If authentication fails or API error occurs
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        # Filter by exact name match - list_pipelines returns PipelineStateInfo
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        # Get the pipeline_id from list, then fetch full GetPipelineResponse
        for pipeline in pipelines:
            # Use pipelines.get() to return GetPipelineResponse instead of PipelineStateInfo
            return w_client.pipelines.get(pipeline_id=pipeline.pipeline_id)

        return None

    except Exception as e:
        error_msg = str(e).lower()
        if "does not exist" in error_msg or "not found" in error_msg:
            return None


def validate_and_prepare_catalog(
    w_client: "WorkspaceClient",
    catalog_name: str,
) -> dict:
    """
    Validate that catalog exists.

    NOTE: This function NO LONGER auto-creates catalogs. Catalogs must be created
    via the dedicated /catalogs/{catalog_name} endpoint before creating pipelines.

    Args:
        w_client: WorkspaceClient instance
        catalog_name: Catalog name

    Returns:
        dict with 'success' (bool), 'message' (str), 'exists' (bool)
    """
    try:
        # Check if catalog exists
        try:
            catalog = w_client.catalogs.get(name=catalog_name)
            logger.info(
                "Catalog exists",
                catalog=catalog_name,
                owner=catalog.owner if catalog else None,
            )
            return {
                "success": True,
                "message": f"Catalog '{catalog_name}' is ready",
                "exists": True,
            }
        except Exception as e:
            error_msg = str(e).lower()
            if "does not exist" in error_msg or "not found" in error_msg or "catalog_not_found" in error_msg:
                # Catalog doesn't exist - return error
                logger.warning(
                    "Catalog does not exist",
                    catalog=catalog_name,
                )
                return {
                    "success": False,
                    "message": f"Catalog '{catalog_name}' not found. Create it first using: POST /catalogs/{catalog_name}",
                    "exists": False,
                }
            else:
                # Different error (permissions, etc.)
                logger.error(
                    "Error checking catalog",
                    catalog=catalog_name,
                    error=str(e),
                )
                return {
                    "success": False,
                    "message": f"Error accessing catalog '{catalog_name}': {str(e)}",
                    "exists": False,
                }
    except Exception as e:
        logger.error(
            "Unexpected error in validate_and_prepare_catalog",
            catalog=catalog_name,
            error=str(e),
        )
        return {
            "success": False,
            "message": f"Unexpected error validating catalog: {str(e)}",
            "exists": False,
        }


def validate_and_prepare_target_schema(
    w_client: "WorkspaceClient",
    target_catalog_name: str,
    target_schema_name: str,
) -> dict:
    """
    Validate target schema exists, create if it doesn't.

    Args:
        w_client: WorkspaceClient instance
        target_catalog_name: Target catalog name
        target_schema_name: Target schema name

    Returns:
        dict with 'success' (bool), 'message' (str), 'created' (bool)
    """
    try:
        full_schema_name = f"{target_catalog_name}.{target_schema_name}"

        # Check if schema exists
        try:
            schema = w_client.schemas.get(full_name=full_schema_name)
            logger.info(
                "Target schema exists",
                catalog=target_catalog_name,
                schema=target_schema_name,
                owner=schema.owner if schema else None,
            )
            return {
                "success": True,
                "message": f"Target schema '{full_schema_name}' exists",
                "created": False,
            }
        except Exception as e:
            error_msg = str(e).lower()
            if "does not exist" in error_msg or "not found" in error_msg:
                # Schema doesn't exist, try to create it
                logger.info(
                    "Target schema does not exist, creating it",
                    catalog=target_catalog_name,
                    schema=target_schema_name,
                )

                try:
                    w_client.schemas.create(
                        name=target_schema_name,
                        catalog_name=target_catalog_name,
                        comment="Schema created automatically for DLT pipeline",
                    )
                    logger.info(
                        "Target schema created successfully",
                        catalog=target_catalog_name,
                        schema=target_schema_name,
                    )
                    return {
                        "success": True,
                        "message": f"Target schema '{full_schema_name}' created successfully",
                        "created": True,
                    }
                except Exception as create_error:
                    logger.error(
                        "Failed to create target schema",
                        catalog=target_catalog_name,
                        schema=target_schema_name,
                        error=str(create_error),
                    )
                    return {
                        "success": False,
                        "message": f"Failed to create target schema '{full_schema_name}': {str(create_error)}",
                        "created": False,
                    }
            else:
                # Different error (permissions, etc.)
                logger.error(
                    "Error checking target schema",
                    catalog=target_catalog_name,
                    schema=target_schema_name,
                    error=str(e),
                )
                return {
                    "success": False,
                    "message": f"Error accessing target schema '{full_schema_name}': {str(e)}",
                    "created": False,
                }
    except Exception as e:
        logger.error(
            "Unexpected error in validate_and_prepare_target_schema",
            catalog=target_catalog_name,
            schema=target_schema_name,
            error=str(e),
        )
        return {
            "success": False,
            "message": f"Unexpected error validating target schema: {str(e)}",
            "created": False,
        }


def validate_and_prepare_source_table(
    w_client: "WorkspaceClient",
    source_table: str,
) -> dict:
    """
    Validate source table exists, is accessible, and has CDF enabled.
    Enable CDF if not already enabled.

    Args:
        w_client: WorkspaceClient instance
        source_table: Full table name (catalog.schema.table)

    Returns:
        dict with 'success' (bool), 'message' (str), 'cdf_enabled' (bool), 'cdf_was_enabled' (bool)
    """
    try:
        # Parse table name
        parts = source_table.split(".")
        if len(parts) != 3:
            return {
                "success": False,
                "message": f"Invalid source table format '{source_table}'. Expected format: catalog.schema.table",
                "cdf_enabled": False,
                "cdf_was_enabled": False,
            }

        catalog_name, schema_name, table_name = parts

        # Check if table exists and is accessible
        try:
            table = w_client.tables.get(full_name=source_table)
            logger.info(
                "Source table exists and is accessible",
                table=source_table,
                table_type=table.table_type if table else None,
            )
        except Exception as e:
            error_msg = str(e).lower()
            if "does not exist" in error_msg or "not found" in error_msg:
                logger.error("Source table does not exist", table=source_table)
                return {
                    "success": False,
                    "message": f"Source table '{source_table}' does not exist",
                    "cdf_enabled": False,
                    "cdf_was_enabled": False,
                }
            else:
                logger.error("Cannot access source table", table=source_table, error=str(e))
                return {
                    "success": False,
                    "message": f"Cannot access source table '{source_table}': {str(e)}",
                    "cdf_enabled": False,
                    "cdf_was_enabled": False,
                }

        # Check if CDF is enabled
        cdf_enabled = False
        if table and table.properties:
            cdf_enabled = table.properties.get("delta.enableChangeDataFeed", "false").lower() == "true"

        if cdf_enabled:
            logger.info("Change Data Feed is already enabled", table=source_table)
            return {
                "success": True,
                "message": f"Source table '{source_table}' exists and CDF is enabled",
                "cdf_enabled": True,
                "cdf_was_enabled": True,
            }
        else:
            # CDF not enabled - must enable it (mandatory for pipelines)
            logger.info("Change Data Feed is not enabled, attempting to enable via SQL warehouse", table=source_table)

            try:
                # Get SQL warehouses and prefer running ones
                warehouses = list(w_client.warehouses.list())
                if not warehouses:
                    logger.error(
                        "No SQL warehouses available for CDF enablement",
                        table=source_table,
                    )
                    return {
                        "success": False,
                        "message": (
                            f"Change Data Feed must be enabled on '{source_table}' for CDC pipelines. "
                            f"No SQL warehouse available to enable it. "
                            f"Please either: (1) Create a SQL warehouse in your workspace, or "
                            f"(2) Enable CDF manually: ALTER TABLE {source_table} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
                        ),
                        "cdf_enabled": False,
                        "cdf_was_enabled": False,
                    }

                # Prefer running warehouses, then smallest stopped warehouse
                running_warehouses = [w for w in warehouses if w.state and w.state.value == "RUNNING"]
                selected_warehouse = None

                if running_warehouses:
                    selected_warehouse = running_warehouses[0]
                    logger.info(
                        "Using running SQL warehouse for CDF enablement",
                        warehouse_id=selected_warehouse.id,
                        warehouse_name=selected_warehouse.name if selected_warehouse.name else None,
                        state="RUNNING",
                        table=source_table,
                    )
                else:
                    # No running warehouses - pick smallest one (by cluster_size) to auto-start
                    # Sort by cluster_size (e.g., "2X-Small", "X-Small", "Small", etc.)
                    size_order = {
                        "2X-Small": 1,
                        "X-Small": 2,
                        "Small": 3,
                        "Medium": 4,
                        "Large": 5,
                        "X-Large": 6,
                        "2X-Large": 7,
                        "3X-Large": 8,
                        "4X-Large": 9,
                    }
                    sorted_warehouses = sorted(
                        warehouses, key=lambda w: size_order.get(w.cluster_size, 99) if w.cluster_size else 99
                    )
                    selected_warehouse = sorted_warehouses[0]
                    logger.info(
                        "All SQL warehouses are stopped - will auto-start smallest warehouse for CDF enablement",
                        warehouse_id=selected_warehouse.id,
                        warehouse_name=selected_warehouse.name if selected_warehouse.name else None,
                        warehouse_size=selected_warehouse.cluster_size if selected_warehouse.cluster_size else None,
                        state=selected_warehouse.state.value if selected_warehouse.state else "UNKNOWN",
                        table=source_table,
                    )

                warehouse_id = selected_warehouse.id

                # Execute ALTER TABLE command to enable CDF
                alter_sql = f"ALTER TABLE {source_table} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"

                logger.info(
                    "Executing ALTER TABLE to enable CDF",
                    table=source_table,
                    warehouse_id=warehouse_id,
                )

                w_client.statement_execution.execute_statement(
                    warehouse_id=warehouse_id,
                    statement=alter_sql,
                    catalog=catalog_name,
                    schema=schema_name,
                )

                logger.info("Change Data Feed enabled successfully via SQL warehouse", table=source_table)
                return {
                    "success": True,
                    "message": f"Source table '{source_table}' exists and CDF has been enabled",
                    "cdf_enabled": True,
                    "cdf_was_enabled": False,
                }

            except Exception as enable_error:
                # Failed to enable CDF - this is mandatory, so fail pipeline creation
                error_msg = str(enable_error)
                logger.error(
                    "Failed to enable Change Data Feed via SQL warehouse",
                    table=source_table,
                    error=error_msg,
                )
                return {
                    "success": False,
                    "message": (
                        f"Change Data Feed must be enabled on '{source_table}' for CDC pipelines. "
                        f"Failed to enable automatically: {error_msg}. "
                        f"Please enable it manually: ALTER TABLE {source_table} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
                    ),
                    "cdf_enabled": False,
                    "cdf_was_enabled": False,
                }

    except Exception as e:
        logger.error(
            "Unexpected error in validate_and_prepare_source_table",
            table=source_table,
            error=str(e),
        )
        return {
            "success": False,
            "message": f"Unexpected error validating source table: {str(e)}",
            "cdf_enabled": False,
            "cdf_was_enabled": False,
        }


def validate_pipeline_keys(
    w_client: "WorkspaceClient",
    source_table: str,
    keys: str,
) -> dict:
    """
    Validate that the specified keys exist as columns in the source table.

    Args:
        w_client: WorkspaceClient instance
        source_table: Full table name (catalog.schema.table)
        keys: Comma-separated list of column names (e.g., "id,timestamp")

    Returns:
        dict with 'success' (bool), 'message' (str), 'valid_keys' (list), 'invalid_keys' (list)
    """
    try:
        # Parse keys
        key_list = [k.strip() for k in keys.split(",") if k.strip()]

        if not key_list:
            return {
                "success": False,
                "message": "No keys specified",
                "valid_keys": [],
                "invalid_keys": [],
            }

        # Get table schema
        try:
            table = w_client.tables.get(full_name=source_table)

            if not table or not table.columns:
                logger.error("Could not retrieve table columns", table=source_table)
                return {
                    "success": False,
                    "message": f"Could not retrieve columns from source table '{source_table}'",
                    "valid_keys": [],
                    "invalid_keys": key_list,
                }

            # Extract column names (case-insensitive comparison)
            table_columns = {col.name.lower(): col.name for col in table.columns}

            valid_keys = []
            invalid_keys = []

            for key in key_list:
                key_lower = key.lower()
                if key_lower in table_columns:
                    # Use the actual column name from the table (preserves case)
                    valid_keys.append(table_columns[key_lower])
                else:
                    invalid_keys.append(key)

            if invalid_keys:
                logger.warning(
                    "Invalid keys found",
                    table=source_table,
                    valid_keys=valid_keys,
                    invalid_keys=invalid_keys,
                )
                return {
                    "success": False,
                    "message": f"The following keys do not exist in source table '{source_table}': {', '.join(invalid_keys)}",
                    "valid_keys": valid_keys,
                    "invalid_keys": invalid_keys,
                }
            else:
                logger.info(
                    "All keys are valid",
                    table=source_table,
                    keys=valid_keys,
                )
                return {
                    "success": True,
                    "message": f"All keys are valid columns in source table '{source_table}'",
                    "valid_keys": valid_keys,
                    "invalid_keys": [],
                }

        except Exception as e:
            logger.error(
                "Error retrieving table schema",
                table=source_table,
                error=str(e),
            )
            return {
                "success": False,
                "message": f"Error retrieving schema from source table '{source_table}': {str(e)}",
                "valid_keys": [],
                "invalid_keys": key_list,
            }

    except Exception as e:
        logger.error(
            "Unexpected error in validate_pipeline_keys",
            table=source_table,
            keys=keys,
            error=str(e),
        )
        return {
            "success": False,
            "message": f"Unexpected error validating keys: {str(e)}",
            "valid_keys": [],
            "invalid_keys": [],
        }


def validate_sequence_by_column(
    w_client: "WorkspaceClient",
    source_table: str,
    sequence_by: str,
) -> dict:
    """
    Validate that the sequence_by (watermark) column exists in the source table.

    Args:
        w_client: WorkspaceClient instance
        source_table: Full table name (catalog.schema.table)
        sequence_by: Column name to use as the watermark/sequence column

    Returns:
        dict with 'success' (bool) and 'message' (str)
    """
    try:
        sequence_by_stripped = sequence_by.strip()
        if not sequence_by_stripped:
            return {
                "success": False,
                "message": "sequence_by column cannot be empty",
            }

        try:
            table = w_client.tables.get(full_name=source_table)

            if not table or not table.columns:
                return {
                    "success": False,
                    "message": f"Could not retrieve columns from source table '{source_table}'",
                }

            table_columns = {col.name.lower(): col.name for col in table.columns}

            if sequence_by_stripped.lower() not in table_columns:
                available_cols = ", ".join(sorted(table_columns.values()))
                return {
                    "success": False,
                    "message": (
                        f"sequence_by column '{sequence_by_stripped}' does not exist in source table "
                        f"'{source_table}'. Available columns: {available_cols}"
                    ),
                }

            actual_name = table_columns[sequence_by_stripped.lower()]
            logger.info(
                "sequence_by column validated",
                table=source_table,
                sequence_by=actual_name,
            )
            return {
                "success": True,
                "message": f"sequence_by column '{actual_name}' exists in source table '{source_table}'",
            }

        except Exception as e:
            logger.error(
                "Error retrieving table schema for sequence_by validation",
                table=source_table,
                error=str(e),
            )
            return {
                "success": False,
                "message": f"Error retrieving schema from source table '{source_table}': {str(e)}",
            }

    except Exception as e:
        logger.error(
            "Unexpected error in validate_sequence_by_column",
            table=source_table,
            sequence_by=sequence_by,
            error=str(e),
        )
        return {
            "success": False,
            "message": f"Unexpected error validating sequence_by column: {str(e)}",
        }


def _build_pipeline_alerts(notification_types: list[str] | None = None) -> list[str]:
    """Map user notification_type values to DLT pipeline alert strings.

    DLT pipelines do not support ``on-update-start``; the ``start`` type
    only applies to schedule-level (job) notifications and is ignored here.
    """
    if not notification_types:
        notification_types = ["start", "failure", "success"]
    alerts: list[str] = []
    if "failure" in notification_types:
        alerts.extend(["on-update-failure", "on-update-fatal-failure", "on-flow-failure"])
    if "success" in notification_types:
        alerts.append("on-update-success")
    return alerts or ["on-update-failure", "on-update-fatal-failure", "on-flow-failure"]


def create_dlt_pipeline_serverless(
    dltshr_workspace_url: str,
    pipeline_name: str,
    target_catalog_name: str,
    target_schema_name: str,
    configuration: dict,
    notifications_list: list,
    tags: dict,
    serverless: bool = False,
    continuous: bool = False,
    notification_types: list[str] | None = None,
) -> CreatePipelineResponse | str:
    """
    Create a DLT pipeline with comprehensive validations.

    Validations performed:
    1. Target catalog exists (creates if needed and grants privileges to service principal)
    2. Target schema exists (creates if needed)
    3. Source table exists, is accessible, and has CDF enabled (enables if needed)
    4. Pipeline keys are valid columns in the source table

    Returns:
        CreatePipelineResponse on success, error message string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        # Initialize pipeline_id to None
        pipeline_id = None
        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id

        if pipeline_id:
            return f"Pipeline already exists: {pipeline_name}"

        # Extract required configuration values for validation
        source_table = configuration.get("pipelines.source_table")
        keys = configuration.get("pipelines.keys")

        if not source_table:
            return "Missing required configuration: pipelines.source_table"

        if not keys:
            return "Missing required configuration: pipelines.keys"

        logger.info(
            "Starting pipeline validations",
            pipeline_name=pipeline_name,
            source_table=source_table,
            target_catalog=target_catalog_name,
            target_schema=target_schema_name,
            keys=keys,
        )

        # Validation 1: Check and create target catalog if needed
        catalog_validation = validate_and_prepare_catalog(
            w_client=w_client,
            catalog_name=target_catalog_name,
        )

        if not catalog_validation["success"]:
            logger.error(
                "Target catalog validation failed",
                pipeline_name=pipeline_name,
                error=catalog_validation["message"],
            )
            return catalog_validation["message"]

        logger.info(
            "Target catalog validation passed",
            pipeline_name=pipeline_name,
            catalog_exists=catalog_validation["exists"],
            message=catalog_validation["message"],
        )

        # Validation 2: Check and create target schema if needed
        schema_validation = validate_and_prepare_target_schema(
            w_client=w_client,
            target_catalog_name=target_catalog_name,
            target_schema_name=target_schema_name,
        )

        if not schema_validation["success"]:
            logger.error(
                "Target schema validation failed",
                pipeline_name=pipeline_name,
                error=schema_validation["message"],
            )
            return schema_validation["message"]

        logger.info(
            "Target schema validation passed",
            pipeline_name=pipeline_name,
            schema_created=schema_validation["created"],
            message=schema_validation["message"],
        )

        # Validation 3: Check source table and enable CDF if needed
        source_validation = validate_and_prepare_source_table(
            w_client=w_client,
            source_table=source_table,
        )

        if not source_validation["success"]:
            logger.error(
                "Source table validation failed",
                pipeline_name=pipeline_name,
                source_table=source_table,
                error=source_validation["message"],
            )
            return source_validation["message"]

        logger.info(
            "Source table validation passed",
            pipeline_name=pipeline_name,
            source_table=source_table,
            cdf_was_enabled=source_validation["cdf_was_enabled"],
            message=source_validation["message"],
        )

        # Validation 4: Verify keys exist in source table
        keys_validation = validate_pipeline_keys(
            w_client=w_client,
            source_table=source_table,
            keys=keys,
        )

        if not keys_validation["success"]:
            logger.error(
                "Pipeline keys validation failed",
                pipeline_name=pipeline_name,
                source_table=source_table,
                keys=keys,
                invalid_keys=keys_validation["invalid_keys"],
                error=keys_validation["message"],
            )
            return keys_validation["message"]

        logger.info(
            "Pipeline keys validation passed",
            pipeline_name=pipeline_name,
            source_table=source_table,
            valid_keys=keys_validation["valid_keys"],
            message=keys_validation["message"],
        )

        # All validations passed, create the pipeline
        logger.info(
            "All validations passed, creating pipeline",
            pipeline_name=pipeline_name,
        )

        pipeline_notifications = (
            [
                Notifications(
                    email_recipients=notifications_list,
                    alerts=_build_pipeline_alerts(notification_types),
                )
            ]
            if notifications_list
            else None
        )

        return w_client.pipelines.create(
            name=pipeline_name,
            catalog=target_catalog_name,
            target=target_schema_name,
            configuration=configuration,
            root_path="/Workspace/Shared/dltshr/dbrx_patterns/files/src",
            continuous=continuous,
            serverless=serverless,
            libraries=[
                PipelineLibrary(
                    file=FileLibrary(path="/Workspace/Shared/dltshr/dbrx_patterns/files/src/pipelines_pattern_load.py")
                )
            ],
            notifications=pipeline_notifications,
            tags=tags,
        )

    except Exception as e:
        return _handle_pipeline_error(e, "create", pipeline_name)


def create_dlt_pipeline_cluster(
    dltshr_workspace_url: str,
    pipeline_name: str,
    target_catalog_name: str,
    target_schema_name: str,
    configuration: dict,
    notifications_list: list,
    tags: dict,
    cluster_config: dict | None = None,
    notification_types: list[str] | None = None,
) -> CreatePipelineResponse | str:
    """
    Create a DLT pipeline with a dedicated cluster and comprehensive validations.

    Uses the same 4-step validation as create_dlt_pipeline_serverless but creates
    the pipeline with serverless=False and an attached PipelineCluster.

    Default cluster config (applied when cluster_config is None or partial):
        - node_type_id: Standard_D4s_v3
        - autoscale: min_workers=1, max_workers=5, mode=ENHANCED

    Args:
        dltshr_workspace_url: Databricks workspace URL
        pipeline_name: Name for the new pipeline
        target_catalog_name: Target catalog name
        target_schema_name: Target schema name
        configuration: Pipeline configuration dict (pipelines.* keys)
        notifications_list: Email addresses or AD group names for notifications
        tags: Pipeline tags dict
        cluster_config: Cluster configuration dict (optional, defaults applied)

    Returns:
        CreatePipelineResponse on success, error message string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        pipeline_id = None
        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id

        if pipeline_id:
            return f"Pipeline already exists: {pipeline_name}"

        source_table = configuration.get("pipelines.source_table")
        keys = configuration.get("pipelines.keys")

        if not source_table:
            return "Missing required configuration: pipelines.source_table"

        if not keys:
            return "Missing required configuration: pipelines.keys"

        logger.info(
            "Starting pipeline validations (cluster mode)",
            pipeline_name=pipeline_name,
            source_table=source_table,
            target_catalog=target_catalog_name,
            target_schema=target_schema_name,
            keys=keys,
        )

        # Validation 1: Check and create target catalog if needed
        catalog_validation = validate_and_prepare_catalog(
            w_client=w_client,
            catalog_name=target_catalog_name,
        )

        if not catalog_validation["success"]:
            logger.error(
                "Target catalog validation failed",
                pipeline_name=pipeline_name,
                error=catalog_validation["message"],
            )
            return catalog_validation["message"]

        logger.info(
            "Target catalog validation passed",
            pipeline_name=pipeline_name,
            catalog_exists=catalog_validation["exists"],
            message=catalog_validation["message"],
        )

        # Validation 2: Check and create target schema if needed
        schema_validation = validate_and_prepare_target_schema(
            w_client=w_client,
            target_catalog_name=target_catalog_name,
            target_schema_name=target_schema_name,
        )

        if not schema_validation["success"]:
            logger.error(
                "Target schema validation failed",
                pipeline_name=pipeline_name,
                error=schema_validation["message"],
            )
            return schema_validation["message"]

        logger.info(
            "Target schema validation passed",
            pipeline_name=pipeline_name,
            schema_created=schema_validation["created"],
            message=schema_validation["message"],
        )

        # Validation 3: Check source table and enable CDF if needed
        source_validation = validate_and_prepare_source_table(
            w_client=w_client,
            source_table=source_table,
        )

        if not source_validation["success"]:
            logger.error(
                "Source table validation failed",
                pipeline_name=pipeline_name,
                source_table=source_table,
                error=source_validation["message"],
            )
            return source_validation["message"]

        logger.info(
            "Source table validation passed",
            pipeline_name=pipeline_name,
            source_table=source_table,
            cdf_was_enabled=source_validation["cdf_was_enabled"],
            message=source_validation["message"],
        )

        # Validation 4: Verify keys exist in source table
        keys_validation = validate_pipeline_keys(
            w_client=w_client,
            source_table=source_table,
            keys=keys,
        )

        if not keys_validation["success"]:
            logger.error(
                "Pipeline keys validation failed",
                pipeline_name=pipeline_name,
                source_table=source_table,
                keys=keys,
                invalid_keys=keys_validation["invalid_keys"],
                error=keys_validation["message"],
            )
            return keys_validation["message"]

        logger.info(
            "Pipeline keys validation passed",
            pipeline_name=pipeline_name,
            source_table=source_table,
            valid_keys=keys_validation["valid_keys"],
            message=keys_validation["message"],
        )

        # All validations passed -- build cluster and create pipeline
        logger.info(
            "All validations passed, creating pipeline with cluster",
            pipeline_name=pipeline_name,
        )

        cfg = cluster_config or {}
        autoscale_cfg = cfg.get("autoscale", {})

        cluster = PipelineCluster(
            label="default",
            node_type_id=cfg.get("node_type_id", "Standard_D4s_v3"),
            autoscale=PipelineClusterAutoscale(
                min_workers=autoscale_cfg.get("min_workers", 1),
                max_workers=autoscale_cfg.get("max_workers", 5),
                mode=PipelineClusterAutoscaleMode(autoscale_cfg.get("mode", "ENHANCED")),
            ),
            custom_tags=tags,
        )

        logger.info(
            "Cluster configuration",
            pipeline_name=pipeline_name,
            node_type_id=cluster.node_type_id,
            min_workers=autoscale_cfg.get("min_workers", 1),
            max_workers=autoscale_cfg.get("max_workers", 5),
            mode=autoscale_cfg.get("mode", "ENHANCED"),
            label=cluster.label,
        )

        cluster_notifications = (
            [
                Notifications(
                    email_recipients=notifications_list,
                    alerts=_build_pipeline_alerts(notification_types),
                )
            ]
            if notifications_list
            else None
        )

        return w_client.pipelines.create(
            name=pipeline_name,
            catalog=target_catalog_name,
            target=target_schema_name,
            configuration=configuration,
            root_path="/Workspace/Shared/dltshr/dbrx_patterns/files/src",
            continuous=False,
            serverless=False,
            clusters=[cluster],
            libraries=[
                PipelineLibrary(
                    file=FileLibrary(path="/Workspace/Shared/dltshr/dbrx_patterns/files/src/pipelines_pattern_load.py")
                )
            ],
            notifications=cluster_notifications,
            tags=tags,
        )

    except Exception as e:
        return _handle_pipeline_error(e, "create_cluster", pipeline_name)


def delete_pipeline(
    dltshr_workspace_url: str,
    pipeline_id: str,
) -> None | str:
    """
    Delete a DLT pipeline.

    Note: This function assumes the pipeline exists. The caller MUST verify
    pipeline existence before calling this function.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        pipeline_name: Pipeline name to delete

    Returns:
        None on success, error message string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        w_client.pipelines.delete(pipeline_id=pipeline_id)
        return None

    except Exception as e:
        return _handle_pipeline_error(e, "delete", pipeline_id)


def find_pipelines_by_source_and_target(
    dltshr_workspace_url: str,
    source_tables: List[str],
    ext_catalog_name: str,
    ext_schema_name: str,
) -> List[GetPipelineResponse]:
    """
    Find DLT pipelines whose source_table matches any entry in source_tables AND whose
    target catalog and schema match ext_catalog_name and ext_schema_name.

    The catalog+schema scope ensures only pipelines belonging to a specific share are
    returned, preventing accidental deletion of pipelines from other shares.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        source_tables: Full source asset names to match (e.g., ["cat.schema.table"])
        ext_catalog_name: Share's target catalog — used to scope to this share only
        ext_schema_name: Share's target schema — used to scope to this share only

    Returns:
        List of GetPipelineResponse objects matching all three criteria.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    source_table_set = {s.strip().lower() for s in source_tables if s}
    matched: List[GetPipelineResponse] = []

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        for pipeline_info in w_client.pipelines.list_pipelines():
            try:
                full = w_client.pipelines.get(pipeline_id=pipeline_info.pipeline_id)
                spec = full.spec
                if not spec:
                    continue

                # Scope to this share's target catalog + schema (MANDATORY safety check)
                if (spec.catalog or "").strip().lower() != ext_catalog_name.strip().lower():
                    continue
                if (spec.target or "").strip().lower() != ext_schema_name.strip().lower():
                    continue

                # Check if source_table matches any removed asset
                config = spec.configuration or {}
                source_table = (config.get("pipelines.source_table") or "").strip().lower()
                if source_table in source_table_set:
                    matched.append(full)

            except Exception as e:
                logger.warning(f"Could not inspect pipeline {pipeline_info.pipeline_id}: {e}")

    except Exception as e:
        logger.error(f"Failed to list pipelines while searching for asset cleanup: {e}")

    return matched


def _verify_pipeline_compute_state(
    w_client: "WorkspaceClient",
    pipeline_id: str,
    pipeline_name: str,
    desired_serverless: Optional[bool],
    body: Optional[dict],
    _retry: bool = True,
) -> None:
    """Read back the pipeline from Databricks and verify compute mode matches.

    If the actual state diverges from the desired state (e.g. Databricks still
    reports ``serverless=True`` after we set it to ``False``), this function
    retries the update once via a full GET-then-PUT cycle, guaranteeing the
    entire pipeline spec is replaced.

    Args:
        w_client: Authenticated WorkspaceClient.
        pipeline_id: Databricks pipeline ID.
        pipeline_name: Human-readable name for logging.
        desired_serverless: The serverless flag we intended to set.
        body: The raw PUT body used for the initial update (used for retry).
              ``None`` when the SDK path was used (retry falls back to body
              constructed from the live spec).
        _retry: Internal flag — set to ``False`` on recursive call to prevent
                infinite loops.
    """
    if desired_serverless is None:
        return

    try:
        refreshed = w_client.pipelines.get(pipeline_id=pipeline_id)
        actual_serverless = getattr(refreshed.spec, "serverless", None) if refreshed.spec else None

        if actual_serverless == desired_serverless:
            logger.info(
                f"Compute state verified for '{pipeline_name}': "
                f"serverless={actual_serverless} (matches desired={desired_serverless})"
            )
            return

        logger.warning(
            f"Compute drift detected for '{pipeline_name}': "
            f"desired serverless={desired_serverless}, actual serverless={actual_serverless}"
        )

        if not _retry:
            raise RuntimeError(
                f"Pipeline '{pipeline_name}' compute drift persists after retry: "
                f"desired serverless={desired_serverless}, actual={actual_serverless}"
            )

        # Build a full replacement body from the live spec, overriding the
        # serverless flag and clusters to force the desired compute mode.
        spec = refreshed.spec
        retry_body = spec.as_dict() if spec else {}
        retry_body.pop("pipeline_id", None)

        retry_body["serverless"] = desired_serverless
        if desired_serverless is True:
            retry_body["clusters"] = []
        elif body and "clusters" in body:
            retry_body["clusters"] = body["clusters"]

        # Sanitise cluster labels in the retry body
        for cluster in retry_body.get("clusters", []):
            if isinstance(cluster, dict):
                lbl = cluster.get("label", "")
                if lbl not in {"default", "updates", "maintenance"}:
                    cluster["label"] = "default"

        logger.info(
            f"Retrying compute update for '{pipeline_name}' via full spec PUT "
            f"(serverless={desired_serverless}, "
            f"cluster_labels={[c.get('label') for c in retry_body.get('clusters', []) if isinstance(c, dict)]})"
        )
        w_client._api_client.do(
            "PUT",
            f"/api/2.0/pipelines/{pipeline_id}",
            body=retry_body,
            headers={"Accept": "application/json", "Content-Type": "application/json"},
        )

        _verify_pipeline_compute_state(
            w_client=w_client,
            pipeline_id=pipeline_id,
            pipeline_name=pipeline_name,
            desired_serverless=desired_serverless,
            body=retry_body,
            _retry=False,
        )

    except RuntimeError:
        raise
    except Exception as e:
        logger.warning(f"Compute state verification failed for '{pipeline_name}': {e}")


def update_pipeline_target_configuration(
    dltshr_workspace_url: str,
    pipeline_id: str,
    pipeline_name: str,
    configuration: list,
    catalog: Optional[str] = None,
    target: Optional[str] = None,
    libraries: Optional[list] = None,
    storage: Optional[str] = None,
    serverless: Optional[bool] = None,
    development: Optional[bool] = None,
    notifications: Optional[list] = None,
    tags: Optional[dict] = None,
    cluster_config: Optional[dict] = None,
    clusters: Optional[list] = None,
    continuous: Optional[bool] = None,
) -> None | str:
    """
    Update the target and configuration of a DLT pipeline.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        pipeline_id: Pipeline ID to update
        pipeline_name: Name of the pipeline (for logging/error messages)
        configuration: Pipeline configuration dictionary
        catalog: Optional catalog name (required for UC pipelines to avoid UC->HMS conversion)
        target: Optional target schema name (required for UC pipelines to avoid UC->HMS conversion)
        libraries: Optional libraries list (required by Databricks API)
        storage: Optional storage location (root folder path for pipeline outputs)
        serverless: Optional serverless compute flag
        development: Optional development mode flag (preserves root_path settings)
        notifications: Optional notifications list (email recipients and AD groups)
        tags: Optional tags dictionary (key-value pairs for resource tagging)
        cluster_config: Optional cluster configuration dict (node_type_id, autoscale, etc.)
            Required when switching from serverless to cluster compute.
        continuous: When set, updates pipeline continuous processing flag alongside compute.

    Returns:
        None on success, error message string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")
    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        # Build update parameters - always include pipeline_id, name, and configuration
        update_params = {
            "pipeline_id": pipeline_id,
            "name": pipeline_name,  # Required by Databricks
            "configuration": configuration,
        }

        # Include catalog and target if provided (required for UC pipelines)
        if catalog is not None:
            update_params["catalog"] = catalog
        if target is not None:
            update_params["target"] = target

        # Include libraries if provided (required by Databricks API)
        if libraries is not None:
            update_params["libraries"] = libraries

        # Include storage if provided (preserves root folder path)
        if storage is not None:
            update_params["storage"] = storage

        # Include serverless if provided (preserves compute type)
        if serverless is not None:
            update_params["serverless"] = serverless

        if continuous is not None:
            update_params["continuous"] = continuous

        # Include development if provided (preserves root_path and dev settings)
        if development is not None:
            update_params["development"] = development

        # Include notifications if provided
        if notifications is not None:
            update_params["notifications"] = notifications

        # Cluster configuration: switching TO serverless clears clusters;
        # switching TO cluster (or staying on cluster) builds a full PipelineCluster.
        #
        # The Databricks PUT /api/2.0/pipelines/{id} may merge clusters by
        # label, preserving stale entries with invalid labels (e.g. custom
        # labels from manual creation).  To guarantee a clean slate we read
        # the existing pipeline and, if any cluster carries an invalid label,
        # use the raw REST API to do a full PUT that completely replaces the
        # pipeline spec — bypassing any SDK-level merge behaviour.

        if serverless is True:
            update_params["clusters"] = []
            if tags is not None:
                update_params["tags"] = tags
        elif cluster_config:
            # Explicit cluster_config provided → build new PipelineCluster
            cfg = cluster_config
            autoscale_cfg = cfg.get("autoscale", {})
            cluster = PipelineCluster(
                label="default",
                node_type_id=cfg.get("node_type_id", "Standard_D4s_v3"),
                autoscale=PipelineClusterAutoscale(
                    min_workers=autoscale_cfg.get("min_workers", 1),
                    max_workers=autoscale_cfg.get("max_workers", 5),
                    mode=PipelineClusterAutoscaleMode(autoscale_cfg.get("mode", "ENHANCED")),
                ),
                custom_tags=tags,
            )
            update_params["clusters"] = [cluster]
            logger.info(
                "Cluster configuration for update",
                pipeline_name=pipeline_name,
                node_type_id=cluster.node_type_id,
                min_workers=autoscale_cfg.get("min_workers", 1),
                max_workers=autoscale_cfg.get("max_workers", 5),
            )
        elif clusters:
            # No cluster_config but existing clusters passed → preserve as-is
            update_params["clusters"] = clusters
            if tags is not None:
                update_params["tags"] = tags
        elif serverless is False:
            # Non-serverless but no cluster info available → build default (fallback)
            cluster = PipelineCluster(
                label="default",
                node_type_id="Standard_D4s_v3",
                autoscale=PipelineClusterAutoscale(
                    min_workers=1,
                    max_workers=5,
                    mode=PipelineClusterAutoscaleMode("ENHANCED"),
                ),
                custom_tags=tags,
            )
            update_params["clusters"] = [cluster]
        elif tags is not None:
            update_params["clusters"] = [PipelineCluster(label="default", custom_tags=tags)]

        # Full PUT replaces the pipeline spec. If we only set clusters[].custom_tags
        # and omit top-level ``tags``, Databricks clears pipeline-level tags (UI + API).
        if "clusters" in update_params and tags is not None and "tags" not in update_params:
            update_params["tags"] = tags

        # Always use the raw REST API when clusters are in the payload.
        # The SDK's pipelines.update() may merge clusters by label with the
        # existing pipeline definition, preserving stale/invalid labels that
        # aren't visible in spec.clusters (e.g. leftover from a previous
        # serverless ↔ cluster switch).  A direct PUT replaces the entire
        # pipeline definition and avoids this problem.
        if "clusters" in update_params:
            body: dict = {}
            for k, v in update_params.items():
                if k == "pipeline_id":
                    continue
                if k == "clusters":
                    body["clusters"] = [c.as_dict() if hasattr(c, "as_dict") else c for c in v]
                elif k == "libraries" and v is not None:
                    body["libraries"] = [lib.as_dict() if hasattr(lib, "as_dict") else lib for lib in v]
                elif k == "notifications" and v is not None:
                    body["notifications"] = [n.as_dict() if hasattr(n, "as_dict") else n for n in v]
                else:
                    body[k] = v
            _fill_missing_notifications_tags_from_pipeline_get_raw_put(
                w_client=w_client,
                pipeline_id=pipeline_id,
                pipeline_name=pipeline_name,
                body=body,
            )
            logger.info(
                f"Raw PUT for pipeline {pipeline_name} — "
                f"cluster labels: {[c.get('label') for c in body.get('clusters', [])]}"
            )
            w_client._api_client.do(
                "PUT",
                f"/api/2.0/pipelines/{pipeline_id}",
                body=body,
                headers={"Accept": "application/json", "Content-Type": "application/json"},
            )

            _verify_pipeline_compute_state(
                w_client=w_client,
                pipeline_id=pipeline_id,
                pipeline_name=pipeline_name,
                desired_serverless=serverless,
                body=body,
            )
            return None

        _fill_missing_notifications_tags_in_update_params(
            w_client=w_client,
            pipeline_id=pipeline_id,
            pipeline_name=pipeline_name,
            update_params=update_params,
        )
        sdk_result = w_client.pipelines.update(**update_params)

        if serverless is not None:
            _verify_pipeline_compute_state(
                w_client=w_client,
                pipeline_id=pipeline_id,
                pipeline_name=pipeline_name,
                desired_serverless=serverless,
                body=None,
            )

        return sdk_result

    except Exception as e:
        return _handle_pipeline_error(e, "update_settings", pipeline_name)


def update_pipeline_notifications_add(
    dltshr_workspace_url: str, pipeline_name: str, notifications_list: list
) -> None | str:
    """
    Add notifications to a DLT pipeline.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")
    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        # Initialize pipeline_id to None
        pipeline_id = None
        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id

        # can you add logic to get existing notifications list and add new notifications to it?

        if pipeline_id:
            existing_notifications = w_client.pipelines.get(pipeline_id=pipeline_id).notifications
            if existing_notifications:
                existing_notifications.extend(notifications_list)
            else:
                existing_notifications = notifications_list

            return w_client.pipelines.update(
                pipeline_id=pipeline_id,
                notifications=[
                    Notifications(
                        email_recipients=existing_notifications,
                        alerts=existing_notifications[0].alerts,
                    )
                ],
            )
        else:
            return f"Pipeline not found: {pipeline_name}"

    except Exception as e:
        return _handle_pipeline_error(e, "update_settings", pipeline_name)


def update_pipeline_notifications_remove(
    dltshr_workspace_url: str, pipeline_name: str, notifications_to_remove: list
) -> None | str:
    """
    Add notifications to a DLT pipeline.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")
    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        # Initialize pipeline_id to None
        pipeline_id = None
        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id

        # can you add logic to get existing notifications list and add new notifications to it?

        if pipeline_id:
            existing_notifications = w_client.pipelines.get(pipeline_id=pipeline_id).notifications
            if existing_notifications:
                for notification in notifications_to_remove:
                    if notification in existing_notifications:
                        existing_notifications.remove(notification)
                return w_client.pipelines.update(
                    pipeline_id=pipeline_id,
                    notifications=[
                        Notifications(
                            email_recipients=existing_notifications,
                            alerts=existing_notifications[0].alerts,
                        )
                    ],
                )
            else:
                return f"Notifications not found: {notifications_to_remove}"
        else:
            return f"Pipeline not found: {pipeline_name}"

    except Exception as e:
        return _handle_pipeline_error(e, "update_settings", pipeline_name)


def update_pipeline_name(dltshr_workspace_url: str, pipeline_name: str, new_pipeline_name: str) -> None | str:
    """
    Update the name of a DLT pipeline.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")
    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        # Initialize pipeline_id to None
        pipeline_id = None
        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id

        if pipeline_id:
            return w_client.pipelines.update(pipeline_id=pipeline_id, name=new_pipeline_name)
        else:
            return f"Pipeline not found: {pipeline_name}"

    except Exception as e:
        return _handle_pipeline_error(e, "update_name", pipeline_name)


def update_pipeline_continuous(dltshr_workspace_url: str, pipeline_name: str, continuous: bool) -> None | str:
    """
    Update the continuous mode of a DLT pipeline while preserving all other settings.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        pipeline_name: Name of the pipeline to update
        continuous: True for continuous mode, False for triggered mode

    Returns:
        Update response on success, error message string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        # Reuse existing get_pipeline_by_name logic
        existing_pipeline = get_pipeline_by_name(dltshr_workspace_url, pipeline_name)

        if existing_pipeline is None:
            return f"Pipeline not found: {pipeline_name}"

        # Initialize workspace client to get full pipeline spec
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        # Get full pipeline specification to preserve all settings
        full_pipeline = w_client.pipelines.get(pipeline_id=existing_pipeline.pipeline_id)

        # Extract existing settings to preserve them
        existing_config = (
            dict(full_pipeline.spec.configuration) if full_pipeline.spec and full_pipeline.spec.configuration else {}
        )
        existing_catalog = full_pipeline.spec.catalog if full_pipeline.spec else None
        existing_target = full_pipeline.spec.target if full_pipeline.spec else None
        existing_libraries = (
            full_pipeline.spec.libraries if full_pipeline.spec and full_pipeline.spec.libraries else None
        )
        existing_storage = full_pipeline.spec.storage if full_pipeline.spec else None
        existing_serverless = full_pipeline.spec.serverless if full_pipeline.spec else None
        existing_development = full_pipeline.spec.development if full_pipeline.spec else None
        existing_notifications = (
            full_pipeline.spec.notifications if full_pipeline.spec and full_pipeline.spec.notifications else None
        )

        # Build update parameters - include all existing settings
        update_params = {
            "pipeline_id": existing_pipeline.pipeline_id,
            "name": pipeline_name,  # Required by Databricks
            "continuous": continuous,  # New continuous mode value
        }

        # Preserve configuration
        if existing_config:
            update_params["configuration"] = existing_config

        # Preserve catalog and target (required for UC pipelines)
        if existing_catalog is not None:
            update_params["catalog"] = existing_catalog
        if existing_target is not None:
            update_params["target"] = existing_target

        # Preserve libraries (required by Databricks API)
        if existing_libraries is not None:
            update_params["libraries"] = existing_libraries

        # Preserve storage (root folder path)
        if existing_storage is not None:
            update_params["storage"] = existing_storage

        # Preserve serverless setting
        if existing_serverless is not None:
            update_params["serverless"] = existing_serverless

        # Preserve development settings (includes root_path)
        if existing_development is not None:
            update_params["development"] = existing_development

        # Preserve notifications
        if existing_notifications is not None:
            update_params["notifications"] = existing_notifications

        # Preserve pipeline-level tags
        existing_tags = getattr(full_pipeline.spec, "tags", None) if full_pipeline.spec else None
        if existing_tags is not None:
            update_params["tags"] = dict(existing_tags)

        # Preserve existing clusters (if not serverless), sanitising invalid labels
        if existing_serverless is not True and full_pipeline.spec and full_pipeline.spec.clusters:
            _valid_labels = {"default", "updates", "maintenance"}
            sanitised: list = []
            for ec in full_pipeline.spec.clusters:
                ec_label = getattr(ec, "label", None)
                if ec_label and ec_label not in _valid_labels:
                    logger.warning(f"Replacing invalid cluster label '{ec_label}' with 'default' for {pipeline_name}")
                    ec.label = "default"
                sanitised.append(ec)
            update_params["clusters"] = sanitised if sanitised else None

        # Update the pipeline with preserved settings
        return w_client.pipelines.update(**update_params)

    except Exception as e:
        return _handle_pipeline_error(e, "update_continuous", pipeline_name)


def configuration_dict_to_pipeline_list(configuration: Optional[Dict[str, Any]]) -> List[Dict[str, str]]:
    """Convert pipeline configuration mapping to list form for pipelines.update API."""
    if not configuration:
        return []
    return [{"key": k, "value": str(v)} for k, v in dict(configuration).items()]


def compute_snapshot_before_continuous_flip(
    full_pipeline: GetPipelineResponse,
) -> Tuple[bool, Optional[Dict[str, Any]]]:
    """Capture (serverless, cluster_config) from current Databricks spec before enabling continuous via API."""
    if not full_pipeline.spec:
        return True, None
    serverless = bool(full_pipeline.spec.serverless)
    if serverless:
        return True, None
    cluster_config: Optional[Dict[str, Any]] = None
    if full_pipeline.spec.clusters:
        for cl in full_pipeline.spec.clusters:
            if getattr(cl, "label", None) in ("default", None):
                cluster_config = {}
                if getattr(cl, "node_type_id", None):
                    cluster_config["node_type_id"] = cl.node_type_id
                if getattr(cl, "num_workers", None) is not None:
                    cluster_config["num_workers"] = cl.num_workers
                if getattr(cl, "autoscale", None):
                    cluster_config["min_workers"] = getattr(cl.autoscale, "min_workers", 1)
                    cluster_config["max_workers"] = getattr(cl.autoscale, "max_workers", 5)
                break
    return False, cluster_config


def update_pipeline_continuous_with_compute_policy_enable(
    dltshr_workspace_url: str,
    pipeline_name: str,
    tags_fallback: Optional[Dict[str, str]] = None,
) -> None | str:
    """Enable continuous: serverless + triggered first, then serverless + continuous (API policy).

    Args:
        dltshr_workspace_url: Databricks workspace URL.
        pipeline_name: Pipeline name.
        tags_fallback: Optional tags from workflow DB when ``pipelines.get`` omits spec/cluster tags
            (e.g. after cluster→serverless). Merged as ``{**fallback, **from_get}`` so live GET wins.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")
    try:
        existing_pipeline = get_pipeline_by_name(dltshr_workspace_url, pipeline_name)
        if existing_pipeline is None:
            return f"Pipeline not found: {pipeline_name}"
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        full = w_client.pipelines.get(pipeline_id=existing_pipeline.pipeline_id)
        if not full.spec:
            return "Pipeline specification is missing"

        pid = existing_pipeline.pipeline_id
        if bool(getattr(full.spec, "continuous", False)) and bool(full.spec.serverless):
            return None

        merged_from_get = merge_pipeline_tags_from_get_response(full)
        effective_tags: dict[str, str] = {**(tags_fallback or {}), **merged_from_get}
        tags_for_update = dict(effective_tags) if effective_tags else None

        config_list = configuration_dict_to_pipeline_list(
            dict(full.spec.configuration) if full.spec.configuration else None
        )
        r1 = update_pipeline_target_configuration(
            dltshr_workspace_url=dltshr_workspace_url,
            pipeline_id=pid,
            pipeline_name=pipeline_name,
            configuration=config_list,
            catalog=full.spec.catalog,
            target=full.spec.target,
            libraries=list(full.spec.libraries) if full.spec.libraries else None,
            storage=full.spec.storage,
            notifications=list(full.spec.notifications) if full.spec.notifications else None,
            tags=tags_for_update,
            serverless=True,
            cluster_config=None,
            continuous=False,
        )
        if isinstance(r1, str):
            return r1

        full2 = w_client.pipelines.get(pipeline_id=pid)
        if not full2.spec:
            return "Pipeline specification missing after compute update"
        config_list2 = configuration_dict_to_pipeline_list(
            dict(full2.spec.configuration) if full2.spec.configuration else None
        )
        r2 = update_pipeline_target_configuration(
            dltshr_workspace_url=dltshr_workspace_url,
            pipeline_id=pid,
            pipeline_name=pipeline_name,
            configuration=config_list2,
            catalog=full2.spec.catalog,
            target=full2.spec.target,
            libraries=list(full2.spec.libraries) if full2.spec.libraries else None,
            storage=full2.spec.storage,
            notifications=list(full2.spec.notifications) if full2.spec.notifications else None,
            tags=tags_for_update,
            serverless=True,
            cluster_config=None,
            continuous=True,
        )
        if isinstance(r2, str):
            return r2
        return None
    except Exception as e:
        return _handle_pipeline_error(e, "update_continuous_policy_enable", pipeline_name)


def update_pipeline_continuous_with_compute_policy_disable(
    dltshr_workspace_url: str,
    pipeline_name: str,
    restore_serverless: bool,
    restore_cluster_config: Optional[Dict[str, Any]],
    tags_fallback: Optional[Dict[str, str]] = None,
) -> None | str:
    """Disable continuous: triggered + serverless first, then restore prior compute from snapshot.

    Args:
        tags_fallback: Optional tags from workflow DB when ``pipelines.get`` omits tags on serverless
            continuous specs. Merged as ``{**fallback, **from_get}`` so live GET wins.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")
    try:
        existing_pipeline = get_pipeline_by_name(dltshr_workspace_url, pipeline_name)
        if existing_pipeline is None:
            return f"Pipeline not found: {pipeline_name}"
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        full = w_client.pipelines.get(pipeline_id=existing_pipeline.pipeline_id)
        if not full.spec:
            return "Pipeline specification is missing"
        pid = existing_pipeline.pipeline_id

        merged_from_get = merge_pipeline_tags_from_get_response(full)
        effective_tags: dict[str, str] = {**(tags_fallback or {}), **merged_from_get}
        tags_for_update = dict(effective_tags) if effective_tags else None

        config_list = configuration_dict_to_pipeline_list(
            dict(full.spec.configuration) if full.spec.configuration else None
        )
        r1 = update_pipeline_target_configuration(
            dltshr_workspace_url=dltshr_workspace_url,
            pipeline_id=pid,
            pipeline_name=pipeline_name,
            configuration=config_list,
            catalog=full.spec.catalog,
            target=full.spec.target,
            libraries=list(full.spec.libraries) if full.spec.libraries else None,
            storage=full.spec.storage,
            notifications=list(full.spec.notifications) if full.spec.notifications else None,
            tags=tags_for_update,
            serverless=True,
            cluster_config=None,
            continuous=False,
        )
        if isinstance(r1, str):
            return r1

        full2 = w_client.pipelines.get(pipeline_id=pid)
        if not full2.spec:
            return "Pipeline specification missing after disabling continuous"
        config_list2 = configuration_dict_to_pipeline_list(
            dict(full2.spec.configuration) if full2.spec.configuration else None
        )
        r2 = update_pipeline_target_configuration(
            dltshr_workspace_url=dltshr_workspace_url,
            pipeline_id=pid,
            pipeline_name=pipeline_name,
            configuration=config_list2,
            catalog=full2.spec.catalog,
            target=full2.spec.target,
            libraries=list(full2.spec.libraries) if full2.spec.libraries else None,
            storage=full2.spec.storage,
            notifications=list(full2.spec.notifications) if full2.spec.notifications else None,
            tags=tags_for_update,
            serverless=restore_serverless,
            cluster_config=None if restore_serverless else restore_cluster_config,
            continuous=False,
        )
        if isinstance(r2, str):
            return r2
        return None
    except Exception as e:
        return _handle_pipeline_error(e, "update_continuous_policy_disable", pipeline_name)


def pipeline_full_refresh(
    dltshr_workspace_url: str,
    pipeline_name: str,
) -> None | str:
    """
    Perform a full refresh of a DLT pipeline.

    If pipeline is running, stops it and waits for it to stop before starting a full refresh.
    If pipeline is not running, starts a full refresh immediately.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        pipeline_name: Name of the pipeline to refresh

    Returns:
        Start update response on success, error message string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        # Reuse existing get_pipeline_by_name logic
        existing_pipeline = get_pipeline_by_name(dltshr_workspace_url, pipeline_name)

        if existing_pipeline is None:
            return f"Pipeline not found: {pipeline_name}"

        # Initialize workspace client
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        # Get full pipeline state
        full_pipeline = w_client.pipelines.get(pipeline_id=existing_pipeline.pipeline_id)
        pipeline_state = full_pipeline.state

        # If pipeline is running, stop it first and wait
        if pipeline_state in [PipelineState.RUNNING, PipelineState.STARTING, PipelineState.STOPPING]:
            w_client.pipelines.stop(pipeline_id=existing_pipeline.pipeline_id)

            # Wait up to 300 seconds (5 minutes)
            time.sleep(300)
            pipeline_state = w_client.pipelines.get(pipeline_id=existing_pipeline.pipeline_id).state

            if pipeline_state in [PipelineState.IDLE, PipelineState.FAILED]:
                return w_client.pipelines.start_update(pipeline_id=existing_pipeline.pipeline_id, full_refresh=True)
            else:
                # Retry for another 300 seconds (10 minutes total)
                time.sleep(300)
                pipeline_state = w_client.pipelines.get(pipeline_id=existing_pipeline.pipeline_id).state

                if pipeline_state in [PipelineState.IDLE, PipelineState.FAILED]:
                    return w_client.pipelines.start_update(
                        pipeline_id=existing_pipeline.pipeline_id, full_refresh=True
                    )
                else:
                    return f"Pipeline did not stop within 600 seconds (10 minutes). Current state: {pipeline_state}"

        # Pipeline is not running, start full refresh immediately
        return w_client.pipelines.start_update(pipeline_id=existing_pipeline.pipeline_id, full_refresh=True)

    except Exception as e:
        return _handle_pipeline_error(e, "pipeline_full_refresh", pipeline_name)


def trigger_and_wait_pipeline_refresh(
    dltshr_workspace_url: str,
    pipeline_id: str,
    pipeline_name: str,
    poll_interval_seconds: int = 60,
    timeout_seconds: int = 3600,
) -> Dict[str, Any]:
    """
    Trigger a full refresh of a DLT pipeline and poll until completion.

    Unlike ``pipeline_full_refresh`` (fire-and-forget), this function waits
    for the pipeline run to finish and reports the outcome.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        pipeline_id: Databricks pipeline ID (already known from creation)
        pipeline_name: Pipeline name (for logging / reporting)
        poll_interval_seconds: Seconds between state polls (default 30)
        timeout_seconds: Max total wait time in seconds (default 1800 = 30 min)

    Returns:
        Dict with keys ``success`` (bool), ``pipeline_name``, ``pipeline_id``,
        ``message`` (human-readable), ``final_state`` (e.g. IDLE / FAILED / TIMEOUT).
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return {
            "success": False,
            "pipeline_name": pipeline_name,
            "pipeline_id": pipeline_id,
            "message": "Databricks SDK is not available",
            "final_state": "SDK_UNAVAILABLE",
        }

    def _result(success: bool, message: str, state: str) -> Dict[str, Any]:
        return {
            "success": success,
            "pipeline_name": pipeline_name,
            "pipeline_id": pipeline_id,
            "message": message,
            "final_state": state,
        }

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        # ── 1. Ensure pipeline is in a startable state ──────────────────────
        full_pipeline = w_client.pipelines.get(pipeline_id=pipeline_id)
        state = full_pipeline.state

        if state in [PipelineState.RUNNING, PipelineState.STARTING, PipelineState.STOPPING]:
            logger.info(f"Pipeline '{pipeline_name}' is {state}, stopping before refresh...")
            w_client.pipelines.stop(pipeline_id=pipeline_id)
            # Poll until stopped (up to 10 minutes)
            stop_elapsed = 0
            while stop_elapsed < 600:
                time.sleep(30)
                stop_elapsed += 30
                state = w_client.pipelines.get(pipeline_id=pipeline_id).state
                if state in [PipelineState.IDLE, PipelineState.FAILED]:
                    break
            if state not in [PipelineState.IDLE, PipelineState.FAILED]:
                return _result(
                    False,
                    f"Pipeline '{pipeline_name}' did not stop within 600s. State: {state}",
                    str(state),
                )

        # ── 2. Trigger full refresh ─────────────────────────────────────────
        logger.info(f"Starting full refresh for pipeline '{pipeline_name}' (id={pipeline_id})")
        w_client.pipelines.start_update(pipeline_id=pipeline_id, full_refresh=True)

        # ── 3. Poll until IDLE / FAILED / timeout ───────────────────────────
        elapsed = 0
        token_refresh_counter = 0
        while elapsed < timeout_seconds:
            time.sleep(poll_interval_seconds)
            elapsed += poll_interval_seconds
            token_refresh_counter += poll_interval_seconds

            # Refresh auth token every 5 minutes to avoid expiry
            if token_refresh_counter >= 300:
                token_refresh_counter = 0
                try:
                    session_token = get_auth_token(datetime.now(timezone.utc))[0]
                    w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
                except Exception as tok_err:
                    logger.warning(f"Token refresh failed during poll: {tok_err}")

            state = w_client.pipelines.get(pipeline_id=pipeline_id).state

            if state == PipelineState.IDLE:
                logger.success(f"Pipeline '{pipeline_name}' refresh completed successfully " f"after {elapsed}s")
                return _result(True, f"Refresh completed in {elapsed}s", "IDLE")

            if state == PipelineState.FAILED:
                logger.error(f"Pipeline '{pipeline_name}' refresh FAILED after {elapsed}s")
                return _result(
                    False,
                    f"Pipeline '{pipeline_name}' refresh failed after {elapsed}s",
                    "FAILED",
                )

            logger.debug(f"Pipeline '{pipeline_name}' state={state}, " f"elapsed={elapsed}s/{timeout_seconds}s")

        # Timeout reached
        logger.warning(
            f"Pipeline '{pipeline_name}' refresh timed out after {timeout_seconds}s. " f"Last state: {state}"
        )
        return _result(
            False,
            f"Pipeline '{pipeline_name}' refresh timed out after {timeout_seconds}s. " f"Last state: {state}",
            "TIMEOUT",
        )

    except Exception as e:
        logger.error(f"trigger_and_wait_pipeline_refresh failed for '{pipeline_name}': {e}")
        return _result(False, f"Error: {str(e)}", "ERROR")


# After start_update, list_updates may be briefly empty; retry before falling back to top-level IDLE poll.
_UPDATE_ID_POST_START_ATTEMPTS = 15
_UPDATE_ID_POST_START_SLEEP_SEC = 2
# New update rows should have creation_time within this many ms of local time at start_update (clock skew).
_UPDATE_ID_FRESH_WINDOW_MS = 120_000.0


def _find_latest_update_id_since(
    w_client: "WorkspaceClient",
    pipeline_id: str,
    min_creation_time_ms: float,
) -> Tuple[str, float]:
    """Return (update_id, creation_time_ms) of the newest row with creation_time >= min_creation_time_ms."""
    best_id = ""
    best_ct = -1.0
    try:
        page_token = None
        for _ in range(5):
            resp = w_client.pipelines.list_updates(
                pipeline_id=pipeline_id,
                max_results=100,
                page_token=page_token,
            )
            for u in resp.updates or []:
                uid = getattr(u, "update_id", None)
                if not uid:
                    continue
                ct_raw = getattr(u, "creation_time", None)
                ct = float(ct_raw) if isinstance(ct_raw, (int, float)) else 0.0
                if ct >= min_creation_time_ms and ct >= best_ct:
                    best_ct = ct
                    best_id = str(uid)
            page_token = getattr(resp, "next_page_token", None) or None
            if not page_token:
                break
        return (best_id, best_ct)
    except Exception:
        return ("", -1.0)


def _resolve_newest_pipeline_update_id(
    w_client: "WorkspaceClient",
    pipeline_id: str,
    pipeline_name: str,
) -> str:
    """Pick the newest update_id from list_updates (no time filter — last-resort fallback).

    Args:
        w_client: Authenticated workspace client.
        pipeline_id: Databricks pipeline id.
        pipeline_name: Pipeline name (for logs).

    Returns:
        update_id string, or empty if none found.
    """
    try:
        best_id = ""
        best_ct = -1.0
        page_token = None
        for _ in range(10):
            resp = w_client.pipelines.list_updates(
                pipeline_id=pipeline_id,
                max_results=100,
                page_token=page_token,
            )
            for u in resp.updates or []:
                uid = getattr(u, "update_id", None)
                if not uid:
                    continue
                ct_raw = getattr(u, "creation_time", None)
                ct = float(ct_raw) if isinstance(ct_raw, (int, float)) else 0.0
                if ct >= best_ct:
                    best_ct = ct
                    best_id = str(uid)
            page_token = getattr(resp, "next_page_token", None) or None
            if not page_token:
                break
        if best_id:
            logger.warning(
                f"Pipeline '{pipeline_name}': using global newest update_id from list_updates "
                f"(may not be this trigger if the pipeline has prior runs): {best_id}"
            )
        return best_id
    except Exception as e:
        logger.warning(f"Pipeline '{pipeline_name}': list_updates failed while resolving update_id: {e}")
        return ""


def trigger_pipeline_refresh_no_wait(
    dltshr_workspace_url: str,
    pipeline_id: str,
    pipeline_name: str,
) -> Dict[str, Any]:
    """Trigger a full refresh and return immediately (fire-and-forget).

    If the pipeline is already running/starting/stopping, stops it first
    (with up to 10 minutes wait) before triggering.

    Returns:
        Dict with ``triggered`` (bool), ``pipeline_name``, ``pipeline_id``,
        ``update_id`` (str or empty), and ``message``.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return {
            "triggered": False,
            "pipeline_name": pipeline_name,
            "pipeline_id": pipeline_id,
            "update_id": "",
            "message": "Databricks SDK is not available",
        }
    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        state = w_client.pipelines.get(pipeline_id=pipeline_id).state
        if state in [PipelineState.RUNNING, PipelineState.STARTING, PipelineState.STOPPING]:
            logger.info(f"Pipeline '{pipeline_name}' is {state}, stopping before refresh...")
            w_client.pipelines.stop(pipeline_id=pipeline_id)
            stop_elapsed = 0
            while stop_elapsed < 600:
                time.sleep(30)
                stop_elapsed += 30
                state = w_client.pipelines.get(pipeline_id=pipeline_id).state
                if state in [PipelineState.IDLE, PipelineState.FAILED]:
                    break
            if state not in [PipelineState.IDLE, PipelineState.FAILED]:
                return {
                    "triggered": False,
                    "pipeline_name": pipeline_name,
                    "pipeline_id": pipeline_id,
                    "update_id": "",
                    "message": f"Pipeline did not stop within 600s. State: {state}",
                }

        logger.info(f"Triggering full refresh for pipeline '{pipeline_name}' (id={pipeline_id})")
        t_before_ms = time.time() * 1000.0
        start_resp = w_client.pipelines.start_update(pipeline_id=pipeline_id, full_refresh=True)
        update_id = getattr(start_resp, "update_id", "") or ""
        # Wide floor: ignore very old history; newest row in window is our candidate.
        list_floor_ms = t_before_ms - 3_600_000.0

        if not update_id:
            # start_update sometimes omits update_id; list_updates can be empty briefly, or only show
            # prior runs until the new row appears. Prefer an update "fresh" vs t_before_ms; on last
            # attempt accept the newest in-window row to avoid empty update_id.
            for attempt in range(_UPDATE_ID_POST_START_ATTEMPTS):
                if attempt > 0:
                    time.sleep(_UPDATE_ID_POST_START_SLEEP_SEC)
                else:
                    time.sleep(1.0)

                found_id, found_ct = _find_latest_update_id_since(w_client, pipeline_id, list_floor_ms)
                if not found_id:
                    continue

                last_chance = attempt >= _UPDATE_ID_POST_START_ATTEMPTS - 1
                fresh = found_ct >= (t_before_ms - _UPDATE_ID_FRESH_WINDOW_MS)
                if fresh or last_chance:
                    update_id = found_id
                    if not fresh and last_chance:
                        logger.warning(
                            f"Pipeline '{pipeline_name}': using newest list_updates row as update_id "
                            f"(not within {_UPDATE_ID_FRESH_WINDOW_MS}ms of trigger — may be stale): "
                            f"{update_id}"
                        )
                    elif attempt == 0:
                        logger.warning(
                            f"Pipeline '{pipeline_name}': start_update returned no update_id; "
                            f"resolved new run via list_updates: {update_id}"
                        )
                    else:
                        logger.info(
                            f"Pipeline '{pipeline_name}': resolved update_id after "
                            f"{attempt} wait(s) (~{attempt * _UPDATE_ID_POST_START_SLEEP_SEC}s): {update_id}"
                        )
                    break

        if not update_id:
            update_id = _resolve_newest_pipeline_update_id(w_client, pipeline_id, pipeline_name)

        if update_id:
            logger.info(f"Pipeline '{pipeline_name}': refresh update_id={update_id}")
        else:
            logger.warning(
                f"Pipeline '{pipeline_name}': refresh triggered but no update_id from start_update "
                f"or list_updates — polling will use top-level pipeline state (may mis-detect IDLE)"
            )
        return {
            "triggered": True,
            "pipeline_name": pipeline_name,
            "pipeline_id": pipeline_id,
            "update_id": update_id,
            "message": "Refresh triggered",
        }
    except Exception as e:
        logger.error(f"trigger_pipeline_refresh_no_wait failed for '{pipeline_name}': {e}")
        return {
            "triggered": False,
            "pipeline_name": pipeline_name,
            "pipeline_id": pipeline_id,
            "update_id": "",
            "message": f"Error: {e}",
        }


def poll_pipeline_state(
    dltshr_workspace_url: str,
    pipeline_id: str,
    session_token: Optional[str] = None,
    update_id: Optional[str] = None,
) -> str:
    """Return the current state of a pipeline (or specific update) as a string.

    When ``update_id`` is provided, checks the specific update's state rather
    than the pipeline's overall state.  This avoids false-positive IDLE
    detections when the pipeline was already IDLE from a prior run.

    A lightweight, single-call function for use in batch polling loops.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return "SDK_UNAVAILABLE"
    try:
        token = session_token or get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=token)

        if update_id:
            try:
                update_info = w_client.pipelines.get_update(
                    pipeline_id=pipeline_id,
                    update_id=update_id,
                )
                update_state = getattr(update_info, "update", None)
                if update_state is not None:
                    state_val = getattr(update_state, "state", None)
                    if state_val is not None:
                        state_str = str(state_val).upper()
                        if "COMPLETED" in state_str:
                            return "IDLE"
                        if "FAILED" in state_str or "CANCELED" in state_str:
                            return "FAILED"
                        if "WAITING" in state_str or "QUEUED" in state_str:
                            return "STARTING"
                        return state_str
            except Exception as upd_err:
                logger.warning(
                    f"poll_pipeline_state: update-level poll failed for "
                    f"{pipeline_id}/{update_id}: {upd_err}. Falling back to pipeline state."
                )

        state = w_client.pipelines.get(pipeline_id=pipeline_id).state
        return str(state) if state else "UNKNOWN"
    except Exception as e:
        logger.debug(f"poll_pipeline_state failed for {pipeline_id}: {e}")
        return "POLL_ERROR"


def _handle_pipeline_error(error: Exception, operation: str, pipeline_name: str) -> str:
    """
    Handle Databricks SDK errors and return user-friendly messages.

    Args:
        error: The caught exception
        operation: Operation being performed
        pipeline_id: Pipeline ID involved

    Returns:
        User-friendly error message
    """
    error_msg = str(error)
    error_lower = error_msg.lower()

    # Permission denied
    if "PERMISSION_DENIED" in error_msg or "permission denied" in error_lower or "not an owner" in error_lower:
        return f"Permission denied for {operation} on pipeline: {pipeline_name}"

    # Resource not found - be more specific during create operations
    if "RESOURCE_DOES_NOT_EXIST" in error_msg or "does not exist" in error_lower or "not found" in error_lower:
        if operation == "create":
            # During create, "not found" likely means catalog/schema/library not found, not the pipeline
            return f"Failed to create pipeline '{pipeline_name}': {error_msg}"
        return f"Pipeline not found: {pipeline_name}"

    # Invalid state
    if "INVALID_STATE" in error_msg or "invalid state" in error_lower:
        return f"Pipeline {pipeline_name} is in an invalid state for {operation}"

    # Already running
    if "already running" in error_lower or "concurrent" in error_lower:
        return f"Pipeline {pipeline_name} already has an active update running"

    # Unexpected error - log and return generic message
    print(f"✗ Unexpected error during {operation} on pipeline '{pipeline_name}': {error}")
    return f"Failed to {operation} pipeline: {error_msg}"
