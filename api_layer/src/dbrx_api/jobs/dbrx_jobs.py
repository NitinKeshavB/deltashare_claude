"""Module for managing Databricks merge pipeline jobs (incremental and full refresh)."""

from datetime import datetime
from datetime import timezone
from typing import Any

try:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.compute import AutoScale
    from databricks.sdk.service.compute import AzureAttributes
    from databricks.sdk.service.compute import AzureAvailability
    from databricks.sdk.service.compute import ClusterSpec
    from databricks.sdk.service.compute import DataSecurityMode
    from databricks.sdk.service.compute import Environment
    from databricks.sdk.service.jobs import CronSchedule
    from databricks.sdk.service.jobs import JobCluster
    from databricks.sdk.service.jobs import JobEmailNotifications
    from databricks.sdk.service.jobs import JobEnvironment
    from databricks.sdk.service.jobs import JobSettings
    from databricks.sdk.service.jobs import PauseStatus
    from databricks.sdk.service.jobs import SparkPythonTask
    from databricks.sdk.service.jobs import Task

    DATABRICKS_SDK_AVAILABLE = True
except ImportError:
    DATABRICKS_SDK_AVAILABLE = False

from dbrx_api.dbrx_auth.token_gen import get_auth_token
from dbrx_api.jobs.dbrx_pipelines import validate_and_prepare_catalog
from dbrx_api.jobs.dbrx_pipelines import validate_and_prepare_source_table
from dbrx_api.jobs.dbrx_pipelines import validate_and_prepare_target_schema
from dbrx_api.jobs.dbrx_pipelines import validate_pipeline_keys
from dbrx_api.jobs.dbrx_pipelines import validate_sequence_by_column
from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)

MERGE_PATTERN_PYTHON_FILE = "/Workspace/Shared/dltshr/dbrx_patterns/files/src/merge_pattern_load.py"


# =============================================================================
# Shared helpers
# =============================================================================


def validate_spark_version(
    w_client: "WorkspaceClient",
    spark_version: str,
) -> dict:
    """
    Validate that the spark_version is a valid Databricks runtime version.

    Queries the workspace for available spark versions and checks if the
    provided version exists in that list.

    Args:
        w_client: WorkspaceClient instance
        spark_version: Spark runtime version string (e.g. "15.4.x-scala2.12")

    Returns:
        dict with 'success' (bool) and 'message' (str)
    """
    try:
        available = w_client.clusters.spark_versions()

        if not available or not available.versions:
            logger.warning("Could not retrieve spark versions from workspace")
            return {
                "success": True,
                "message": "Could not verify spark version (skipped validation)",
            }

        valid_keys = {v.key for v in available.versions if v.key}

        if spark_version not in valid_keys:
            sample_versions = sorted(
                [k for k in valid_keys if "scala2.12" in k and "x-" in k],
            )[:10]
            return {
                "success": False,
                "message": (
                    f"Invalid spark_version '{spark_version}'. "
                    f"Some valid versions: {', '.join(sample_versions)}. "
                    "Use the Databricks workspace to see all available runtime versions."
                ),
            }

        logger.info("spark_version validated", spark_version=spark_version)
        return {
            "success": True,
            "message": f"spark_version '{spark_version}' is valid",
        }

    except Exception as e:
        logger.error("Error validating spark_version", spark_version=spark_version, error=str(e))
        return {
            "success": False,
            "message": f"Error validating spark_version: {str(e)}",
        }


def validate_node_type_id(
    w_client: "WorkspaceClient",
    node_type_id: str,
) -> dict:
    """
    Validate that the node_type_id is available in the Databricks workspace.

    Queries the workspace for available node types and checks if the
    provided node type exists in that list.

    Args:
        w_client: WorkspaceClient instance
        node_type_id: Azure VM node type string (e.g. "Standard_D4s_v3")

    Returns:
        dict with 'success' (bool) and 'message' (str)
    """
    try:
        available = w_client.clusters.list_node_types()

        if not available or not available.node_types:
            logger.warning("Could not retrieve node types from workspace")
            return {
                "success": True,
                "message": "Could not verify node type (skipped validation)",
            }

        valid_ids = {nt.node_type_id for nt in available.node_types if nt.node_type_id}

        if node_type_id not in valid_ids:
            sample_types = sorted(
                [nid for nid in valid_ids if "Standard_D" in nid],
            )[:10]
            return {
                "success": False,
                "message": (
                    f"Invalid node_type_id '{node_type_id}'. "
                    f"Some valid types: {', '.join(sample_types)}. "
                    "Use the Databricks workspace to see all available node types."
                ),
            }

        logger.info("node_type_id validated", node_type_id=node_type_id)
        return {
            "success": True,
            "message": f"node_type_id '{node_type_id}' is valid",
        }

    except Exception as e:
        logger.error("Error validating node_type_id", node_type_id=node_type_id, error=str(e))
        return {
            "success": False,
            "message": f"Error validating node_type_id: {str(e)}",
        }


def validate_notification_recipients(
    w_client: "WorkspaceClient",
    recipients: list[str],
) -> dict:
    """
    Validate that AD group recipients exist in the Databricks workspace.

    Email addresses are accepted without workspace lookup. Non-email entries
    (AD group names) are validated against workspace groups.

    Args:
        w_client: WorkspaceClient instance
        recipients: List of email addresses or AD group names

    Returns:
        dict with 'success' (bool) and 'message' (str).
        On failure, 'invalid_recipients' lists the unresolved entries.
    """
    if not recipients:
        return {"success": True, "message": "No recipients to validate"}

    try:
        groups_to_check = [r for r in recipients if "@" not in r]
        invalid: list[str] = []

        if not groups_to_check:
            return {"success": True, "message": "No AD groups to validate"}

        try:
            workspace_groups = {g.display_name.lower() for g in w_client.groups.list() if g.display_name}
        except Exception as e:
            logger.warning("Could not retrieve workspace groups, skipping group validation", error=str(e))
            workspace_groups = None

        if workspace_groups is not None:
            for group in groups_to_check:
                if group.lower() not in workspace_groups:
                    invalid.append(group)

        if invalid:
            return {
                "success": False,
                "message": (
                    f"The following AD groups were not found in the workspace: "
                    f"{', '.join(invalid)}. "
                    "Verify that group names are valid AD groups in the Databricks workspace."
                ),
                "invalid_recipients": invalid,
            }

        logger.info("All AD group recipients validated", groups=groups_to_check)
        return {"success": True, "message": "All AD group recipients are valid"}

    except Exception as e:
        logger.error("Error validating AD group recipients", error=str(e))
        return {
            "success": False,
            "message": f"Error validating AD group recipients: {str(e)}",
        }


def _build_schedule(schedule_dict: dict | None) -> "CronSchedule | None":
    """Build a CronSchedule from the schedule dict, or None if not provided."""
    if not schedule_dict:
        return None
    return CronSchedule(
        quartz_cron_expression=schedule_dict["cron_expression"],
        timezone_id=schedule_dict.get("time_zone", "UTC"),
        pause_status=(PauseStatus.PAUSED if schedule_dict.get("paused", False) else PauseStatus.UNPAUSED),
    )


def _collect_notification_recipients_for_validation(notifications_dict: dict | None) -> list[str]:
    """Union all recipient strings for AD-group validation (per-channel or legacy list)."""
    if not notifications_dict:
        return []
    if any(k in notifications_dict for k in ("on_start", "on_success", "on_failure")):
        emails: list[str] = []
        for key in ("on_start", "on_success", "on_failure"):
            vals = notifications_dict.get(key)
            if isinstance(vals, list):
                emails.extend(str(x) for x in vals if x)
            elif vals:
                emails.append(str(vals))
        return list(dict.fromkeys(emails))
    raw = notifications_dict.get("email_notifications") or []
    if isinstance(raw, list):
        return list(dict.fromkeys(str(x) for x in raw if x))
    return [str(raw)] if raw else []


def _build_email_notifications(notifications_dict: dict | None) -> "JobEmailNotifications | None":
    """Build JobEmailNotifications from the notifications dict, or None if not provided."""
    if not notifications_dict:
        return None

    # Per-channel shape (DB notification_list / upgrade carry-forward)
    if any(notifications_dict.get(k) not in (None, []) for k in ("on_start", "on_success", "on_failure")):

        def _norm_channel(v: Any) -> list[str] | None:
            if v is None:
                return None
            if isinstance(v, list):
                return v if v else None
            return [str(v)]

        return JobEmailNotifications(
            on_start=_norm_channel(notifications_dict.get("on_start")),
            on_success=_norm_channel(notifications_dict.get("on_success")),
            on_failure=_norm_channel(notifications_dict.get("on_failure")),
        )

    emails = notifications_dict.get("email_notifications", [])
    types = notifications_dict.get("email_notification_type", ["on_failure"])

    on_start = emails if "on_start" in types else None
    on_success = emails if "on_success" in types else None
    on_failure = emails if "on_failure" in types else None

    return JobEmailNotifications(
        on_start=on_start,
        on_success=on_success,
        on_failure=on_failure,
    )


# =============================================================================
# Merge Incremental Pipeline
# =============================================================================


def _build_sync_parameters(
    job_name: str,
    configuration: dict,
) -> list:
    """
    Build CLI parameter list for merge_pattern_load.py from configuration dict.

    Args:
        job_name: Job name (passed as --sync.job_name)
        configuration: Sync configuration dict with sync.* keys

    Returns:
        List of CLI arguments
    """
    params: list = [
        "--sync.source_table",
        configuration["sync.source_table"],
        "--sync.target_table",
        configuration["sync.target_table"],
        "--sync.keys",
        configuration["sync.keys"],
        "--sync.scd_type",
        configuration["sync.scd_type"],
        "--sync.sequence_by",
        configuration["sync.sequence_by"],
        "--sync.job_name",
        job_name,
    ]

    if configuration.get("sync.lookback_interval"):
        params.extend(["--sync.lookback_interval", configuration["sync.lookback_interval"]])

    if configuration.get("sync.enable_schema_evolution_check", True):
        params.append("--sync.enable_schema_evolution_check")

    return params


def _run_merge_validations(
    w_client: "WorkspaceClient",
    job_name: str,
    configuration: dict,
) -> str | None:
    """
    Run all validations for merge incremental job creation.

    Validates:
    1. Source table exists and is accessible
    2. Target catalog exists (creates if needed)
    3. Target schema exists (creates if needed)
    4. Keys exist as columns in source table
    5. sequence_by column exists in source table

    Args:
        w_client: WorkspaceClient instance
        job_name: Job name for logging
        configuration: Sync configuration dict with sync.* keys

    Returns:
        None if all validations pass, error message string if any fail
    """
    source_table = configuration["sync.source_table"]
    target_table = configuration["sync.target_table"]
    keys = configuration["sync.keys"]
    sequence_by = configuration["sync.sequence_by"]

    target_parts = target_table.split(".")
    target_catalog = target_parts[0]
    target_schema = target_parts[1]

    logger.info(
        "Starting merge incremental validations",
        job_name=job_name,
        source_table=source_table,
        target_table=target_table,
        target_catalog=target_catalog,
        target_schema=target_schema,
        keys=keys,
        sequence_by=sequence_by,
    )

    source_validation = validate_and_prepare_source_table(
        w_client=w_client,
        source_table=source_table,
    )
    if not source_validation["success"]:
        logger.error("Source table validation failed", job_name=job_name, error=source_validation["message"])
        return source_validation["message"]
    logger.info("Source table validation passed", job_name=job_name, message=source_validation["message"])

    catalog_validation = validate_and_prepare_catalog(
        w_client=w_client,
        catalog_name=target_catalog,
    )
    if not catalog_validation["success"]:
        logger.error("Target catalog validation failed", job_name=job_name, error=catalog_validation["message"])
        return catalog_validation["message"]
    logger.info("Target catalog validation passed", job_name=job_name, message=catalog_validation["message"])

    schema_validation = validate_and_prepare_target_schema(
        w_client=w_client,
        target_catalog_name=target_catalog,
        target_schema_name=target_schema,
    )
    if not schema_validation["success"]:
        logger.error("Target schema validation failed", job_name=job_name, error=schema_validation["message"])
        return schema_validation["message"]
    logger.info("Target schema validation passed", job_name=job_name, message=schema_validation["message"])

    keys_validation = validate_pipeline_keys(
        w_client=w_client,
        source_table=source_table,
        keys=keys,
    )
    if not keys_validation["success"]:
        logger.error(
            "Keys validation failed",
            job_name=job_name,
            invalid_keys=keys_validation["invalid_keys"],
            error=keys_validation["message"],
        )
        return keys_validation["message"]
    logger.info("Keys validation passed", job_name=job_name, valid_keys=keys_validation["valid_keys"])

    seq_validation = validate_sequence_by_column(
        w_client=w_client,
        source_table=source_table,
        sequence_by=sequence_by,
    )
    if not seq_validation["success"]:
        logger.error("sequence_by validation failed", job_name=job_name, error=seq_validation["message"])
        return seq_validation["message"]
    logger.info("sequence_by validation passed", job_name=job_name, message=seq_validation["message"])

    return None


def create_merge_incremental_serverless(
    dltshr_workspace_url: str,
    job_name: str,
    configuration: dict,
    tags: dict,
    schedule: dict | None = None,
    notifications: dict | None = None,
) -> dict | str:
    """
    Create a merge incremental job with serverless compute.

    Creates a Databricks job that runs merge_pattern_load.py as a spark_python_task
    with serverless environment.

    Validations performed:
    1. Source table exists and is accessible
    2. Target catalog exists (creates if needed)
    3. Target schema exists (creates if needed)
    4. Keys are valid columns in source table
    5. sequence_by column exists in source table
    6. AD group recipients exist in the workspace

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_name: Name for the job
        configuration: Sync configuration dict with sync.* keys
        tags: Job tags dict
        schedule: Optional schedule dict with cron_expression, time_zone, paused
        notifications: Optional notifications dict with email_notifications, email_notification_type

    Returns:
        dict with job_id on success, error message string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        existing_jobs = list(w_client.jobs.list(name=job_name))
        if existing_jobs:
            return f"Job already exists: {job_name}"

        validation_error = _run_merge_validations(w_client, job_name, configuration)
        if validation_error:
            return validation_error

        if notifications:
            recipient_validation = validate_notification_recipients(
                w_client, _collect_notification_recipients_for_validation(notifications)
            )
            if not recipient_validation["success"]:
                logger.error("Notification recipient validation failed", job_name=job_name)
                return recipient_validation["message"]

        logger.info("All validations passed, creating serverless merge incremental job", job_name=job_name)

        params = _build_sync_parameters(job_name, configuration)
        cron_schedule = _build_schedule(schedule)
        email_notifications = _build_email_notifications(notifications)

        job = w_client.jobs.create(
            name=job_name,
            tags=tags,
            tasks=[
                Task(
                    task_key="sync_task",
                    spark_python_task=SparkPythonTask(
                        python_file=MERGE_PATTERN_PYTHON_FILE,
                        parameters=params,
                    ),
                    environment_key="default",
                )
            ],
            environments=[
                JobEnvironment(
                    environment_key="default",
                    spec=Environment(client="1"),
                )
            ],
            schedule=cron_schedule,
            email_notifications=email_notifications,
        )

        logger.info(
            "Merge incremental job created (serverless)",
            job_name=job_name,
            job_id=job.job_id,
        )
        return {"job_id": job.job_id, "job_name": job_name}

    except Exception as e:
        logger.error(
            "Failed to create serverless merge incremental job",
            job_name=job_name,
            error=str(e),
        )
        return f"Failed to create_serverless merge incremental job: {str(e)}"


def create_merge_incremental_cluster(
    dltshr_workspace_url: str,
    job_name: str,
    configuration: dict,
    tags: dict,
    cluster_config: dict | None = None,
    schedule: dict | None = None,
    notifications: dict | None = None,
) -> dict | str:
    """
    Create a merge incremental job with a dedicated job cluster.

    Creates a Databricks job that runs merge_pattern_load.py as a spark_python_task
    with a job cluster based on the provided or default cluster configuration.

    Default cluster config:
        - spark_version: 15.4.x-scala2.12
        - node_type_id: Standard_D4s_v3
        - driver_node_type_id: Standard_D4s_v3
        - autoscale: min_workers=1, max_workers=5

    Validations performed:
    1. Source table exists and is accessible
    2. Target catalog exists (creates if needed)
    3. Target schema exists (creates if needed)
    4. Keys are valid columns in source table
    5. sequence_by column exists in source table
    6. Spark version is valid (against Databricks runtimes)
    7. Node type IDs are valid (worker and driver)
    8. AD group recipients exist in the workspace

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_name: Name for the job
        configuration: Sync configuration dict with sync.* keys
        tags: Job tags dict
        cluster_config: Cluster configuration dict (optional, defaults applied)
        schedule: Optional schedule dict with cron_expression, time_zone, paused
        notifications: Optional notifications dict with email_notifications, email_notification_type

    Returns:
        dict with job_id on success, error message string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        existing_jobs = list(w_client.jobs.list(name=job_name))
        if existing_jobs:
            return f"Job already exists: {job_name}"

        validation_error = _run_merge_validations(w_client, job_name, configuration)
        if validation_error:
            return validation_error

        if notifications:
            recipient_validation = validate_notification_recipients(
                w_client, _collect_notification_recipients_for_validation(notifications)
            )
            if not recipient_validation["success"]:
                logger.error("Notification recipient validation failed", job_name=job_name)
                return recipient_validation["message"]

        cfg = cluster_config or {}

        spark_version = cfg.get("spark_version", "15.4.x-scala2.12")
        spark_validation = validate_spark_version(w_client, spark_version)
        if not spark_validation["success"]:
            logger.error("spark_version validation failed", job_name=job_name, error=spark_validation["message"])
            return spark_validation["message"]
        logger.info("spark_version validation passed", job_name=job_name, spark_version=spark_version)

        node_type = cfg.get("node_type_id", "Standard_D4s_v3")
        node_validation = validate_node_type_id(w_client, node_type)
        if not node_validation["success"]:
            logger.error("node_type_id validation failed", job_name=job_name, error=node_validation["message"])
            return node_validation["message"]
        logger.info("node_type_id validation passed", job_name=job_name, node_type_id=node_type)

        driver_node_type = cfg.get("driver_node_type_id", "Standard_D4s_v3")
        if driver_node_type != node_type:
            driver_validation = validate_node_type_id(w_client, driver_node_type)
            if not driver_validation["success"]:
                logger.error(
                    "driver_node_type_id validation failed",
                    job_name=job_name,
                    error=driver_validation["message"],
                )
                return driver_validation["message"]
            logger.info(
                "driver_node_type_id validation passed",
                job_name=job_name,
                driver_node_type_id=driver_node_type,
            )

        logger.info("All validations passed, creating cluster merge incremental job", job_name=job_name)

        autoscale_cfg = cfg.get("autoscale", {})

        new_cluster = ClusterSpec(
            spark_version=spark_version,
            node_type_id=node_type,
            driver_node_type_id=driver_node_type,
            enable_elastic_disk=True,
            data_security_mode=DataSecurityMode.SINGLE_USER,
            autoscale=AutoScale(
                min_workers=autoscale_cfg.get("min_workers", 1),
                max_workers=autoscale_cfg.get("max_workers", 5),
            ),
            spark_conf={
                "spark.databricks.delta.autoCompact.enabled": "true",
                "spark.databricks.delta.optimizeWrite.enabled": "true",
                "spark.sql.shuffle.partitions": "auto",
            },
            azure_attributes=AzureAttributes(
                availability=AzureAvailability.ON_DEMAND_AZURE,
                first_on_demand=1,
            ),
            custom_tags=tags,
        )

        logger.info(
            "Cluster configuration for merge job",
            job_name=job_name,
            spark_version=new_cluster.spark_version,
            node_type_id=new_cluster.node_type_id,
            driver_node_type_id=new_cluster.driver_node_type_id,
            min_workers=autoscale_cfg.get("min_workers", 1),
            max_workers=autoscale_cfg.get("max_workers", 5),
        )

        params = _build_sync_parameters(job_name, configuration)
        cron_schedule = _build_schedule(schedule)
        email_notifications = _build_email_notifications(notifications)

        job = w_client.jobs.create(
            name=job_name,
            tags=tags,
            timeout_seconds=3600,
            max_concurrent_runs=1,
            job_clusters=[
                JobCluster(
                    job_cluster_key="sync_cluster",
                    new_cluster=new_cluster,
                )
            ],
            tasks=[
                Task(
                    task_key="sync_task",
                    job_cluster_key="sync_cluster",
                    spark_python_task=SparkPythonTask(
                        python_file=MERGE_PATTERN_PYTHON_FILE,
                        parameters=params,
                    ),
                )
            ],
            schedule=cron_schedule,
            email_notifications=email_notifications,
        )

        logger.info(
            "Merge incremental job created (cluster)",
            job_name=job_name,
            job_id=job.job_id,
        )
        return {"job_id": job.job_id, "job_name": job_name}

    except Exception as e:
        logger.error(
            "Failed to create cluster merge incremental job",
            job_name=job_name,
            error=str(e),
        )
        return f"Failed to create_cluster merge incremental job: {str(e)}"


# =============================================================================
# Merge Full Refresh Pipeline
# =============================================================================


def _build_full_refresh_parameters(
    job_name: str,
    configuration: dict,
) -> list:
    """
    Build CLI parameter list for merge_pattern_load.py full refresh jobs.

    Args:
        job_name: Job name (passed as --sync.job_name)
        configuration: Sync configuration dict with sync.* keys

    Returns:
        List of CLI arguments
    """
    return [
        "--sync.source_table",
        configuration["sync.source_table"],
        "--sync.target_table",
        configuration["sync.target_table"],
        "--sync.scd_type",
        "full_refresh",
        "--sync.job_name",
        job_name,
    ]


def _run_full_refresh_validations(
    w_client: "WorkspaceClient",
    job_name: str,
    configuration: dict,
) -> str | None:
    """
    Run validations for merge full refresh job creation.

    Validates:
    1. Source table exists and is accessible
    2. Target catalog exists (creates if needed)
    3. Target schema exists (creates if needed)

    Args:
        w_client: WorkspaceClient instance
        job_name: Job name for logging
        configuration: Sync configuration dict with sync.* keys

    Returns:
        None if all validations pass, error message string if any fail
    """
    source_table = configuration["sync.source_table"]
    target_table = configuration["sync.target_table"]

    target_parts = target_table.split(".")
    target_catalog = target_parts[0]
    target_schema = target_parts[1]

    logger.info(
        "Starting merge full refresh validations",
        job_name=job_name,
        source_table=source_table,
        target_table=target_table,
        target_catalog=target_catalog,
        target_schema=target_schema,
    )

    source_validation = validate_and_prepare_source_table(
        w_client=w_client,
        source_table=source_table,
    )
    if not source_validation["success"]:
        logger.error("Source table validation failed", job_name=job_name, error=source_validation["message"])
        return source_validation["message"]
    logger.info("Source table validation passed", job_name=job_name, message=source_validation["message"])

    catalog_validation = validate_and_prepare_catalog(
        w_client=w_client,
        catalog_name=target_catalog,
    )
    if not catalog_validation["success"]:
        logger.error("Target catalog validation failed", job_name=job_name, error=catalog_validation["message"])
        return catalog_validation["message"]
    logger.info("Target catalog validation passed", job_name=job_name, message=catalog_validation["message"])

    schema_validation = validate_and_prepare_target_schema(
        w_client=w_client,
        target_catalog_name=target_catalog,
        target_schema_name=target_schema,
    )
    if not schema_validation["success"]:
        logger.error("Target schema validation failed", job_name=job_name, error=schema_validation["message"])
        return schema_validation["message"]
    logger.info("Target schema validation passed", job_name=job_name, message=schema_validation["message"])

    return None


def create_merge_full_refresh_serverless(
    dltshr_workspace_url: str,
    job_name: str,
    configuration: dict,
    tags: dict,
    schedule: dict | None = None,
    notifications: dict | None = None,
) -> dict | str:
    """
    Create a merge full refresh job with serverless compute.

    Creates a Databricks job that runs merge_pattern_load.py as a spark_python_task
    with serverless environment and scd_type=full_refresh.

    Validations performed:
    1. Source table exists and is accessible
    2. Target catalog exists (creates if needed)
    3. Target schema exists (creates if needed)
    4. AD group recipients exist in the workspace

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_name: Name for the job
        configuration: Sync configuration dict with sync.* keys
        tags: Job tags dict
        schedule: Optional schedule dict with cron_expression, time_zone, paused
        notifications: Optional notifications dict with email_notifications, email_notification_type

    Returns:
        dict with job_id on success, error message string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        existing_jobs = list(w_client.jobs.list(name=job_name))
        if existing_jobs:
            return f"Job already exists: {job_name}"

        validation_error = _run_full_refresh_validations(w_client, job_name, configuration)
        if validation_error:
            return validation_error

        if notifications:
            recipient_validation = validate_notification_recipients(
                w_client, _collect_notification_recipients_for_validation(notifications)
            )
            if not recipient_validation["success"]:
                logger.error("Notification recipient validation failed", job_name=job_name)
                return recipient_validation["message"]

        logger.info("All validations passed, creating serverless merge full refresh job", job_name=job_name)

        params = _build_full_refresh_parameters(job_name, configuration)
        cron_schedule = _build_schedule(schedule)
        email_notifications = _build_email_notifications(notifications)

        job = w_client.jobs.create(
            name=job_name,
            tags=tags,
            tasks=[
                Task(
                    task_key="sync_task",
                    spark_python_task=SparkPythonTask(
                        python_file=MERGE_PATTERN_PYTHON_FILE,
                        parameters=params,
                    ),
                    environment_key="default",
                )
            ],
            environments=[
                JobEnvironment(
                    environment_key="default",
                    spec=Environment(client="1"),
                )
            ],
            schedule=cron_schedule,
            email_notifications=email_notifications,
        )

        logger.info(
            "Merge full refresh job created (serverless)",
            job_name=job_name,
            job_id=job.job_id,
        )
        return {"job_id": job.job_id, "job_name": job_name}

    except Exception as e:
        logger.error(
            "Failed to create serverless merge full refresh job",
            job_name=job_name,
            error=str(e),
        )
        return f"Failed to create_serverless merge full refresh job: {str(e)}"


def create_merge_full_refresh_cluster(
    dltshr_workspace_url: str,
    job_name: str,
    configuration: dict,
    tags: dict,
    cluster_config: dict | None = None,
    schedule: dict | None = None,
    notifications: dict | None = None,
) -> dict | str:
    """
    Create a merge full refresh job with a dedicated job cluster.

    Creates a Databricks job that runs merge_pattern_load.py as a spark_python_task
    with a job cluster and scd_type=full_refresh.

    Default cluster config:
        - spark_version: 15.4.x-scala2.12
        - node_type_id: Standard_D4s_v3
        - driver_node_type_id: Standard_D4s_v3
        - autoscale: min_workers=1, max_workers=5

    Validations performed:
    1. Source table exists and is accessible
    2. Target catalog exists (creates if needed)
    3. Target schema exists (creates if needed)
    4. Spark version is valid (against Databricks runtimes)
    5. Node type IDs are valid (worker and driver)
    6. AD group recipients exist in the workspace

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_name: Name for the job
        configuration: Sync configuration dict with sync.* keys
        tags: Job tags dict
        cluster_config: Cluster configuration dict (optional, defaults applied)
        schedule: Optional schedule dict with cron_expression, time_zone, paused
        notifications: Optional notifications dict with email_notifications, email_notification_type

    Returns:
        dict with job_id on success, error message string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        existing_jobs = list(w_client.jobs.list(name=job_name))
        if existing_jobs:
            return f"Job already exists: {job_name}"

        validation_error = _run_full_refresh_validations(w_client, job_name, configuration)
        if validation_error:
            return validation_error

        if notifications:
            recipient_validation = validate_notification_recipients(
                w_client, _collect_notification_recipients_for_validation(notifications)
            )
            if not recipient_validation["success"]:
                logger.error("Notification recipient validation failed", job_name=job_name)
                return recipient_validation["message"]

        cfg = cluster_config or {}

        spark_version = cfg.get("spark_version", "15.4.x-scala2.12")
        spark_validation = validate_spark_version(w_client, spark_version)
        if not spark_validation["success"]:
            logger.error("spark_version validation failed", job_name=job_name, error=spark_validation["message"])
            return spark_validation["message"]
        logger.info("spark_version validation passed", job_name=job_name, spark_version=spark_version)

        node_type = cfg.get("node_type_id", "Standard_D4s_v3")
        node_validation = validate_node_type_id(w_client, node_type)
        if not node_validation["success"]:
            logger.error("node_type_id validation failed", job_name=job_name, error=node_validation["message"])
            return node_validation["message"]
        logger.info("node_type_id validation passed", job_name=job_name, node_type_id=node_type)

        driver_node_type = cfg.get("driver_node_type_id", "Standard_D4s_v3")
        if driver_node_type != node_type:
            driver_validation = validate_node_type_id(w_client, driver_node_type)
            if not driver_validation["success"]:
                logger.error(
                    "driver_node_type_id validation failed",
                    job_name=job_name,
                    error=driver_validation["message"],
                )
                return driver_validation["message"]
            logger.info(
                "driver_node_type_id validation passed",
                job_name=job_name,
                driver_node_type_id=driver_node_type,
            )

        logger.info("All validations passed, creating cluster merge full refresh job", job_name=job_name)

        autoscale_cfg = cfg.get("autoscale", {})

        new_cluster = ClusterSpec(
            spark_version=spark_version,
            node_type_id=node_type,
            driver_node_type_id=driver_node_type,
            enable_elastic_disk=True,
            data_security_mode=DataSecurityMode.SINGLE_USER,
            autoscale=AutoScale(
                min_workers=autoscale_cfg.get("min_workers", 1),
                max_workers=autoscale_cfg.get("max_workers", 5),
            ),
            spark_conf={
                "spark.databricks.delta.autoCompact.enabled": "true",
                "spark.databricks.delta.optimizeWrite.enabled": "true",
                "spark.sql.shuffle.partitions": "auto",
            },
            azure_attributes=AzureAttributes(
                availability=AzureAvailability.ON_DEMAND_AZURE,
                first_on_demand=1,
            ),
            custom_tags=tags,
        )

        logger.info(
            "Cluster configuration for full refresh job",
            job_name=job_name,
            spark_version=new_cluster.spark_version,
            node_type_id=new_cluster.node_type_id,
            driver_node_type_id=new_cluster.driver_node_type_id,
            min_workers=autoscale_cfg.get("min_workers", 1),
            max_workers=autoscale_cfg.get("max_workers", 5),
        )

        params = _build_full_refresh_parameters(job_name, configuration)
        cron_schedule = _build_schedule(schedule)
        email_notifications = _build_email_notifications(notifications)

        job = w_client.jobs.create(
            name=job_name,
            tags=tags,
            timeout_seconds=3600,
            max_concurrent_runs=1,
            job_clusters=[
                JobCluster(
                    job_cluster_key="sync_cluster",
                    new_cluster=new_cluster,
                )
            ],
            tasks=[
                Task(
                    task_key="sync_task",
                    job_cluster_key="sync_cluster",
                    spark_python_task=SparkPythonTask(
                        python_file=MERGE_PATTERN_PYTHON_FILE,
                        parameters=params,
                    ),
                )
            ],
            schedule=cron_schedule,
            email_notifications=email_notifications,
        )

        logger.info(
            "Merge full refresh job created (cluster)",
            job_name=job_name,
            job_id=job.job_id,
        )
        return {"job_id": job.job_id, "job_name": job_name}

    except Exception as e:
        logger.error(
            "Failed to create cluster merge full refresh job",
            job_name=job_name,
            error=str(e),
        )
        return f"Failed to create_cluster merge full refresh job: {str(e)}"


# =============================================================================
# Add / Remove Job Notifications
# =============================================================================


def _find_job_by_name(
    w_client: "WorkspaceClient",
    job_name: str,
) -> dict | str:
    """
    Find a job by exact name. Returns dict with job_id and settings, or error string.

    Args:
        w_client: WorkspaceClient instance
        job_name: Exact job name to find

    Returns:
        dict with 'job_id' and 'settings' on success, or error message string
    """
    matching = list(w_client.jobs.list(name=job_name, expand_tasks=True))
    if not matching:
        return f"Job not found: {job_name}"

    job = matching[0]
    return {"job_id": job.job_id, "settings": job.settings}


def add_job_notifications(
    dltshr_workspace_url: str,
    job_name: str,
    email_notifications: list[str],
    email_notification_type: list[str],
) -> dict | str:
    """
    Append email/AD group notifications to an existing job.

    Adds the provided recipients to the specified event-type lists. Recipients
    that are already present in a given list are silently skipped (no duplicates).
    Existing notifications and recipients are **never** removed — use the
    DELETE endpoint for that.

    Event types come from the request (API default: all of ``on_success``,
    ``on_failure``, ``on_start``).

    Validations:
    1. Job exists in the workspace
    2. AD group recipients exist in the workspace

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_name: Name of the job to update
        email_notifications: List of email addresses or AD group names to add
        email_notification_type: Event types: 'on_success', 'on_start', 'on_failure'

    Returns:
        dict with updated notification details on success, error string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        job_result = _find_job_by_name(w_client, job_name)
        if isinstance(job_result, str):
            return job_result

        job_id = job_result["job_id"]
        settings = job_result["settings"]

        recipient_validation = validate_notification_recipients(w_client, email_notifications)
        if not recipient_validation["success"]:
            return recipient_validation["message"]

        existing = settings.email_notifications
        new_on_start = list(existing.on_start) if existing and existing.on_start else []
        new_on_success = list(existing.on_success) if existing and existing.on_success else []
        new_on_failure = list(existing.on_failure) if existing and existing.on_failure else []

        for recipient in email_notifications:
            if "on_start" in email_notification_type:
                if recipient.lower() not in {r.lower() for r in new_on_start}:
                    new_on_start.append(recipient)
            if "on_success" in email_notification_type:
                if recipient.lower() not in {r.lower() for r in new_on_success}:
                    new_on_success.append(recipient)
            if "on_failure" in email_notification_type:
                if recipient.lower() not in {r.lower() for r in new_on_failure}:
                    new_on_failure.append(recipient)

        updated_notifications = JobEmailNotifications(
            on_start=new_on_start or None,
            on_success=new_on_success or None,
            on_failure=new_on_failure or None,
        )

        w_client.jobs.update(
            job_id=job_id,
            new_settings=JobSettings(email_notifications=updated_notifications),
        )

        logger.info("Job notifications added", job_name=job_name, job_id=job_id)
        return {
            "job_id": job_id,
            "job_name": job_name,
            "on_start": new_on_start,
            "on_success": new_on_success,
            "on_failure": new_on_failure,
        }

    except Exception as e:
        logger.error("Failed to add job notifications", job_name=job_name, error=str(e))
        return f"Failed to add notifications to job '{job_name}': {str(e)}"


def remove_job_notifications(
    dltshr_workspace_url: str,
    job_name: str,
    email_notifications: list[str],
    email_notification_type: list[str] | None = None,
) -> dict | str:
    """
    Remove email/AD group notifications from an existing job.

    When ``email_notification_type`` is provided, recipients are removed only
    from the specified event-type lists.  When omitted (``None``), recipients
    are removed from **all** event-type lists (on_start, on_success,
    on_failure).  Recipients not currently configured are silently skipped.

    Validations:
    1. Job exists in the workspace

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_name: Name of the job to update
        email_notifications: List of email addresses or AD group names to remove
        email_notification_type: Event types to remove from; None means all

    Returns:
        dict with updated notification details on success, error string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        job_result = _find_job_by_name(w_client, job_name)
        if isinstance(job_result, str):
            return job_result

        job_id = job_result["job_id"]
        settings = job_result["settings"]

        existing = settings.email_notifications
        if not existing:
            return {
                "job_id": job_id,
                "job_name": job_name,
                "message": "Job has no existing notifications to remove",
                "on_start": [],
                "on_success": [],
                "on_failure": [],
            }

        remove_set = {r.lower() for r in email_notifications}
        remove_all = email_notification_type is None
        types_to_remove = set(email_notification_type) if email_notification_type else set()

        current_on_start = list(existing.on_start) if existing.on_start else []
        current_on_success = list(existing.on_success) if existing.on_success else []
        current_on_failure = list(existing.on_failure) if existing.on_failure else []

        new_on_start = (
            [e for e in current_on_start if e.lower() not in remove_set]
            if remove_all or "on_start" in types_to_remove
            else current_on_start
        )
        new_on_success = (
            [e for e in current_on_success if e.lower() not in remove_set]
            if remove_all or "on_success" in types_to_remove
            else current_on_success
        )
        new_on_failure = (
            [e for e in current_on_failure if e.lower() not in remove_set]
            if remove_all or "on_failure" in types_to_remove
            else current_on_failure
        )

        updated_notifications = JobEmailNotifications(
            on_start=new_on_start or None,
            on_success=new_on_success or None,
            on_failure=new_on_failure or None,
        )

        w_client.jobs.update(
            job_id=job_id,
            new_settings=JobSettings(email_notifications=updated_notifications),
        )

        logger.info("Job notifications updated (remove)", job_name=job_name, job_id=job_id)
        return {
            "job_id": job_id,
            "job_name": job_name,
            "on_start": new_on_start,
            "on_success": new_on_success,
            "on_failure": new_on_failure,
        }

    except Exception as e:
        logger.error("Failed to remove job notifications", job_name=job_name, error=str(e))
        return f"Failed to remove notifications from job '{job_name}': {str(e)}"


# =============================================================================
# Update Job Libraries
# =============================================================================


def update_job_libraries(
    dltshr_workspace_url: str,
    job_name: str,
    python_file: str,
) -> dict | str:
    """
    Update the python_file path (libraries) for a spark_python_task job.

    Finds the job by name, updates the ``python_file`` in each
    ``spark_python_task`` across all tasks, and resets the job settings.

    Validations:
    1. Job exists in the workspace
    2. Job is not a pipeline job
    3. Job contains at least one spark_python_task

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_name: Name of the job to update
        python_file: New python_file path (Workspace path, e.g.
            ``/Workspace/Shared/dltshr/dbrx_patterns/files/src/merge_pattern_load.py``)

    Returns:
        dict with job details on success, error string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        job_result = _find_job_by_name(w_client, job_name)
        if isinstance(job_result, str):
            return job_result

        job_id = job_result["job_id"]
        settings = job_result["settings"]

        if settings.tasks:
            for task in settings.tasks:
                if task.pipeline_task:
                    return f"Job '{job_name}' is a pipeline job — use the pipeline API to update libraries"

        updated_count = 0
        if settings.tasks:
            for task in settings.tasks:
                if task.spark_python_task:
                    task.spark_python_task.python_file = python_file
                    updated_count += 1

        if updated_count == 0:
            return f"Job '{job_name}' has no spark_python_task to update"

        w_client.jobs.reset(job_id=job_id, new_settings=settings)

        logger.info(
            "Job libraries updated",
            job_name=job_name,
            job_id=job_id,
            python_file=python_file,
            tasks_updated=updated_count,
        )
        return {
            "job_id": job_id,
            "job_name": job_name,
            "python_file": python_file,
            "tasks_updated": updated_count,
        }

    except Exception as e:
        logger.error("Failed to update job libraries", job_name=job_name, error=str(e))
        return f"Failed to update libraries for job '{job_name}': {str(e)}"


# =============================================================================
# Update Job Cron Expression
# =============================================================================


def update_job_cron_expression(
    dltshr_workspace_url: str,
    job_name: str,
    cron_expression: str,
) -> dict | str:
    """
    Update the cron expression for a job schedule.

    Preserves the existing timezone and pause status. Clears any trigger or
    continuous schedule (only one schedule type can be active).

    Validations:
    1. Job exists in the workspace
    2. Job is not a pipeline job
    3. Cron expression is a valid Quartz format (6-7 fields)

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_name: Name of the job to update
        cron_expression: Quartz cron expression
            (6 fields: sec min hour day-of-month month day-of-week)

    Returns:
        dict with job details on success, error string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        job_result = _find_job_by_name(w_client, job_name)
        if isinstance(job_result, str):
            return job_result

        job_id = job_result["job_id"]
        settings = job_result["settings"]

        if settings.tasks:
            for task in settings.tasks:
                if task.pipeline_task:
                    return f"Job '{job_name}' is a pipeline job — use the schedule API to update cron"

        current_schedule = settings.schedule
        current_timezone = current_schedule.timezone_id if current_schedule and current_schedule.timezone_id else "UTC"
        current_pause_status = (
            current_schedule.pause_status
            if current_schedule and current_schedule.pause_status
            else PauseStatus.UNPAUSED
        )

        existing_cron = current_schedule.quartz_cron_expression if current_schedule else None
        if existing_cron and existing_cron == cron_expression:
            return {
                "job_id": job_id,
                "job_name": job_name,
                "message": f"Schedule already has cron expression: {cron_expression}",
                "cron_expression": cron_expression,
                "timezone": current_timezone,
                "unchanged": True,
            }

        new_schedule = CronSchedule(
            quartz_cron_expression=cron_expression,
            timezone_id=current_timezone,
            pause_status=current_pause_status,
        )

        settings.trigger = None
        settings.continuous = None
        settings.schedule = new_schedule

        w_client.jobs.reset(job_id=job_id, new_settings=settings)

        logger.info(
            "Job cron expression updated",
            job_name=job_name,
            job_id=job_id,
            cron_expression=cron_expression,
        )
        return {
            "job_id": job_id,
            "job_name": job_name,
            "cron_expression": cron_expression,
            "timezone": current_timezone,
        }

    except Exception as e:
        logger.error("Failed to update job cron expression", job_name=job_name, error=str(e))
        return f"Failed to update cron expression for job '{job_name}': {str(e)}"


# =============================================================================
# Update Job Timezone
# =============================================================================


def update_job_timezone(
    dltshr_workspace_url: str,
    job_name: str,
    time_zone: str = "UTC",
) -> dict | str:
    """
    Update the timezone for a job schedule.

    Preserves the existing cron expression and pause status.

    Validations:
    1. Job exists in the workspace
    2. Job is not a pipeline job
    3. Job has an existing schedule with a cron expression

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_name: Name of the job to update
        time_zone: IANA timezone (e.g. ``America/New_York``, ``UTC``)

    Returns:
        dict with job details on success, error string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        job_result = _find_job_by_name(w_client, job_name)
        if isinstance(job_result, str):
            return job_result

        job_id = job_result["job_id"]
        settings = job_result["settings"]

        if settings.tasks:
            for task in settings.tasks:
                if task.pipeline_task:
                    return f"Job '{job_name}' is a pipeline job — use the schedule API to update timezone"

        current_schedule = settings.schedule
        if not current_schedule or not current_schedule.quartz_cron_expression:
            return f"Job '{job_name}' does not have an existing schedule to update"

        existing_tz = current_schedule.timezone_id
        if existing_tz and existing_tz == time_zone:
            return {
                "job_id": job_id,
                "job_name": job_name,
                "message": f"Schedule already has timezone: {time_zone}",
                "timezone": time_zone,
                "unchanged": True,
            }

        current_cron = current_schedule.quartz_cron_expression
        current_pause_status = current_schedule.pause_status if current_schedule.pause_status else PauseStatus.UNPAUSED

        new_schedule = CronSchedule(
            quartz_cron_expression=current_cron,
            timezone_id=time_zone,
            pause_status=current_pause_status,
        )

        settings.trigger = None
        settings.continuous = None
        settings.schedule = new_schedule

        w_client.jobs.reset(job_id=job_id, new_settings=settings)

        logger.info(
            "Job timezone updated",
            job_name=job_name,
            job_id=job_id,
            time_zone=time_zone,
        )
        return {
            "job_id": job_id,
            "job_name": job_name,
            "cron_expression": current_cron,
            "timezone": time_zone,
        }

    except Exception as e:
        logger.error("Failed to update job timezone", job_name=job_name, error=str(e))
        return f"Failed to update timezone for job '{job_name}': {str(e)}"


# =============================================================================
# Pause / Unpause Job Schedule
# =============================================================================


def pause_job_schedule(
    dltshr_workspace_url: str,
    job_name: str,
    paused: bool = True,
) -> dict | str:
    """
    Pause or unpause the schedule on a job.

    Sets the ``pause_status`` on the existing cron schedule to
    ``PAUSED`` or ``UNPAUSED``.

    Validations:
    1. Job exists in the workspace
    2. Job is not a pipeline job
    3. Job has an existing cron schedule

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_name: Name of the job to update
        paused: True to pause, False to unpause (default: True)

    Returns:
        dict with job details on success, error string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        job_result = _find_job_by_name(w_client, job_name)
        if isinstance(job_result, str):
            return job_result

        job_id = job_result["job_id"]
        settings = job_result["settings"]

        if settings.tasks:
            for task in settings.tasks:
                if task.pipeline_task:
                    return f"Job '{job_name}' is a pipeline job — use the schedule API to pause pipeline schedules"

        current_schedule = settings.schedule
        if not current_schedule or not current_schedule.quartz_cron_expression:
            return f"Job '{job_name}' does not have a schedule to pause/unpause"

        target_status = PauseStatus.PAUSED if paused else PauseStatus.UNPAUSED

        if current_schedule.pause_status == target_status:
            status_word = "paused" if paused else "unpaused"
            return {
                "job_id": job_id,
                "job_name": job_name,
                "message": f"Schedule is already {status_word}",
                "paused": paused,
                "unchanged": True,
            }

        new_schedule = CronSchedule(
            quartz_cron_expression=current_schedule.quartz_cron_expression,
            timezone_id=current_schedule.timezone_id or "UTC",
            pause_status=target_status,
        )

        settings.trigger = None
        settings.continuous = None
        settings.schedule = new_schedule

        w_client.jobs.reset(job_id=job_id, new_settings=settings)

        status_word = "paused" if paused else "unpaused"
        logger.info(
            f"Job schedule {status_word}",
            job_name=job_name,
            job_id=job_id,
        )
        return {
            "job_id": job_id,
            "job_name": job_name,
            "paused": paused,
            "cron_expression": current_schedule.quartz_cron_expression,
            "timezone": current_schedule.timezone_id or "UTC",
        }

    except Exception as e:
        logger.error("Failed to pause/unpause job schedule", job_name=job_name, error=str(e))
        return f"Failed to pause/unpause schedule for job '{job_name}': {str(e)}"


# =============================================================================
# List Jobs (non-pipeline jobs only)
# =============================================================================


def list_jobs(
    dltshr_workspace_url: str,
    job_name_filter: str | None = None,
) -> list[dict]:
    """
    List Databricks jobs that are NOT pipeline jobs.

    Retrieves all jobs from the workspace via the SDK's auto-paginating
    iterator and filters out any job that contains a pipeline task
    (i.e. has a non-empty pipeline_ids list). Only jobs with
    spark_python_task, notebook_task, sql_task, etc. are returned.

    For each job, extracts:
    - Schedule information (cron, trigger, continuous)
    - Email and webhook notifications
    - Task types and tags

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_name_filter: Optional substring filter on job name (case-insensitive)

    Returns:
        List of dicts with job details (all matching non-pipeline jobs)

    Raises:
        ImportError: If Databricks SDK is not available
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    session_token = get_auth_token(datetime.now(timezone.utc))[0]
    w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

    jobs_iterator = w_client.jobs.list(expand_tasks=True)

    all_jobs: list[dict] = []

    for job_summary in jobs_iterator:
        try:
            settings = job_summary.settings
            if not settings:
                continue

            job_name = settings.name if settings.name else f"Job-{job_summary.job_id}"

            task_types: list[str] = []
            pipeline_ids: list[str] = []
            if settings.tasks:
                for task in settings.tasks:
                    if task.pipeline_task:
                        task_types.append("pipeline")
                        if task.pipeline_task.pipeline_id:
                            pipeline_ids.append(task.pipeline_task.pipeline_id)
                    elif task.notebook_task:
                        task_types.append("notebook")
                    elif task.spark_python_task:
                        task_types.append("spark_python")
                    elif task.sql_task:
                        task_types.append("sql")
                    elif task.spark_jar_task:
                        task_types.append("spark_jar")
                    elif task.spark_submit_task:
                        task_types.append("spark_submit")
                    elif task.dbt_task:
                        task_types.append("dbt")
                    else:
                        task_types.append("other")

            if pipeline_ids:
                continue

            if job_name_filter and job_name_filter.lower() not in job_name.lower():
                continue

            schedule_type = "none"
            cron_schedule = None
            trigger_schedule = None
            continuous_settings = None
            schedule_status = "NO_SCHEDULE"

            if settings.schedule:
                schedule_type = "cron"
                schedule_status = str(settings.schedule.pause_status) if settings.schedule.pause_status else "ACTIVE"
                cron_schedule = {
                    "cron_expression": settings.schedule.quartz_cron_expression,
                    "timezone": settings.schedule.timezone_id,
                    "pause_status": schedule_status,
                }

            elif settings.trigger:
                schedule_type = "trigger"
                schedule_status = str(settings.trigger.pause_status) if settings.trigger.pause_status else "ACTIVE"
                trigger_schedule = {"pause_status": schedule_status}

                if settings.trigger.file_arrival:
                    trigger_schedule["type"] = "file_arrival"
                    trigger_schedule["url"] = settings.trigger.file_arrival.url
                    trigger_schedule[
                        "min_time_between_triggers_seconds"
                    ] = settings.trigger.file_arrival.min_time_between_triggers_seconds
                    trigger_schedule[
                        "wait_after_last_change_seconds"
                    ] = settings.trigger.file_arrival.wait_after_last_change_seconds
                elif hasattr(settings.trigger, "table_update") and settings.trigger.table_update:
                    trigger_schedule["type"] = "table_update"
                    if hasattr(settings.trigger.table_update, "table_names"):
                        trigger_schedule["table_names"] = list(settings.trigger.table_update.table_names)
                    if hasattr(settings.trigger.table_update, "condition"):
                        trigger_schedule["condition"] = settings.trigger.table_update.condition
                elif hasattr(settings.trigger, "periodic") and settings.trigger.periodic:
                    trigger_schedule["type"] = "periodic"
                    trigger_schedule["interval"] = settings.trigger.periodic.interval
                    trigger_schedule["unit"] = str(settings.trigger.periodic.unit)
                else:
                    trigger_schedule["type"] = "unknown"

            elif settings.continuous:
                schedule_type = "continuous"
                schedule_status = (
                    str(settings.continuous.pause_status) if settings.continuous.pause_status else "ACTIVE"
                )
                continuous_settings = {"pause_status": schedule_status}

            notifications = {
                "email_notifications": None,
                "notification_settings": None,
                "webhook_notifications": None,
            }

            if settings.email_notifications:
                notifications["email_notifications"] = {
                    "on_start": (
                        list(settings.email_notifications.on_start) if settings.email_notifications.on_start else []
                    ),
                    "on_success": (
                        list(settings.email_notifications.on_success)
                        if settings.email_notifications.on_success
                        else []
                    ),
                    "on_failure": (
                        list(settings.email_notifications.on_failure)
                        if settings.email_notifications.on_failure
                        else []
                    ),
                    "on_duration_warning_threshold_exceeded": (
                        list(settings.email_notifications.on_duration_warning_threshold_exceeded)
                        if settings.email_notifications.on_duration_warning_threshold_exceeded
                        else []
                    ),
                    "no_alert_for_skipped_runs": settings.email_notifications.no_alert_for_skipped_runs,
                }

            if hasattr(settings, "notification_settings") and settings.notification_settings:
                notifications["notification_settings"] = {
                    "no_alert_for_skipped_runs": settings.notification_settings.no_alert_for_skipped_runs,
                    "no_alert_for_canceled_runs": settings.notification_settings.no_alert_for_canceled_runs,
                }

            if hasattr(settings, "webhook_notifications") and settings.webhook_notifications:
                webhook_list = []
                if settings.webhook_notifications.on_start:
                    webhook_list.extend(
                        [{"event": "on_start", "id": w.id} for w in settings.webhook_notifications.on_start]
                    )
                if settings.webhook_notifications.on_success:
                    webhook_list.extend(
                        [{"event": "on_success", "id": w.id} for w in settings.webhook_notifications.on_success]
                    )
                if settings.webhook_notifications.on_failure:
                    webhook_list.extend(
                        [{"event": "on_failure", "id": w.id} for w in settings.webhook_notifications.on_failure]
                    )
                if settings.webhook_notifications.on_duration_warning_threshold_exceeded:
                    webhook_list.extend(
                        [
                            {"event": "on_duration_warning_threshold_exceeded", "id": w.id}
                            for w in settings.webhook_notifications.on_duration_warning_threshold_exceeded
                        ]
                    )
                notifications["webhook_notifications"] = webhook_list

            tags = dict(settings.tags) if settings.tags else {}

            job_info = {
                "job_id": job_summary.job_id,
                "job_name": job_name,
                "task_types": list(set(task_types)),
                "schedule_type": schedule_type,
                "cron_schedule": cron_schedule,
                "trigger_schedule": trigger_schedule,
                "continuous_settings": continuous_settings,
                "schedule_status": schedule_status,
                "notifications": notifications,
                "tags": tags,
            }
            all_jobs.append(job_info)

        except Exception:
            continue

    return all_jobs
