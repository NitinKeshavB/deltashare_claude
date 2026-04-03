"""Module for managing Databricks job schedules and notifications."""

from datetime import datetime
from datetime import timezone as dt_timezone
from typing import Any
from typing import Dict
from typing import List
from typing import Optional

try:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.jobs import CronSchedule
    from databricks.sdk.service.jobs import JobEmailNotifications
    from databricks.sdk.service.jobs import JobSettings
    from databricks.sdk.service.jobs import PauseStatus
    from databricks.sdk.service.jobs import PipelineTask
    from databricks.sdk.service.jobs import Task
    from databricks.sdk.service.pipelines import CreatePipelineResponse
    from databricks.sdk.service.pipelines import GetPipelineResponse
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
from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)


def _job_notifications_from_structured(structured: Dict[str, List[str]]) -> Any:
    """Build ``JobEmailNotifications`` from per-channel lists, or None if all empty."""
    from databricks.sdk.service.jobs import JobEmailNotifications

    def _channel(key: str) -> Optional[List[str]]:
        v = structured.get(key) if structured else None
        return list(v) if v else None

    job = JobEmailNotifications(
        on_start=_channel("on_start"),
        on_success=_channel("on_success"),
        on_failure=_channel("on_failure"),
    )
    if not (job.on_start or job.on_success or job.on_failure):
        return None
    return job


def _job_notifications_flat(
    email_notifications: List[str],
    notification_type: Optional[List[str]],
) -> Any:
    """Build ``JobEmailNotifications`` from a flat recipient list and event types."""
    from databricks.sdk.service.jobs import JobEmailNotifications

    types = notification_type or ["on_start", "on_failure", "on_success"]
    return JobEmailNotifications(
        on_start=email_notifications if "on_start" in types else None,
        on_success=email_notifications if "on_success" in types else None,
        on_failure=email_notifications if "on_failure" in types else None,
    )


# list schedules
# get schedule for pipeline
# create schedule for pipeline
# update schedule time
# delete schedule


def list_schedules(
    dltshr_workspace_url: str,
    pipeline_id: Optional[str] = None,
    pipeline_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """
    List Databricks job schedules with detailed schedule and notification information.

    Uses the SDK's auto-paginating iterator to retrieve all jobs, then applies
    client-side filtering. This ensures all matching results are returned
    regardless of workspace size.

    This function retrieves jobs and extracts:
    - Cron schedules (time-based)
    - Trigger schedules (event-based: file arrival, pipeline completion, etc.)
    - Continuous job settings
    - Email notifications and notification settings

    Args:
        dltshr_workspace_url: Databricks workspace URL
        pipeline_id: Optional single pipeline ID to filter jobs (only jobs containing this pipeline)
        pipeline_ids: Optional list of pipeline IDs to filter jobs (jobs containing any of these pipelines)

    Returns:
        List of dictionaries containing job schedule information:
            - job_id: Job ID
            - job_name: Job name
            - task_types: List of task types (pipeline, notebook, spark_python, sql, etc.)
            - pipeline_ids: List of pipeline IDs if job contains pipeline tasks
            - schedule_type: Type of schedule (cron, trigger, continuous, none)
            - cron_schedule: Cron expression and timezone (if cron-based)
            - trigger_schedule: Trigger details (if trigger-based)
            - continuous_settings: Continuous job settings (if continuous)
            - schedule_status: Schedule status (ACTIVE, PAUSED, NO_SCHEDULE)
            - notifications: Email and webhook notifications

    Raises:
        ImportError: If Databricks SDK is not available
        Exception: If authentication or API call fails

    Example:
        >>> # Get all schedules
        >>> jobs = list_schedules("https://adb-123.azuredatabricks.net/")
        >>>
        >>> # Filter by pipeline ID
        >>> pipeline_jobs = list_schedules(
        ...     "https://adb-123.azuredatabricks.net/",
        ...     pipeline_id="abc123-pipeline-id"
        ... )
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    session_token = get_auth_token(datetime.now(dt_timezone.utc))[0]
    w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

    filter_pipeline_ids = []
    if pipeline_ids:
        filter_pipeline_ids = pipeline_ids
    elif pipeline_id:
        filter_pipeline_ids = [pipeline_id]

    jobs_list = w_client.jobs.list(expand_tasks=True)

    all_jobs = []

    for job_summary in jobs_list:
        try:
            # Use job_summary.settings directly — expand_tasks=True already includes
            # task details in the list response, so no individual get() call is needed.
            settings = job_summary.settings

            if not settings:
                continue

            job_name = settings.name if settings.name else f"Job-{job_summary.job_id}"

            # Determine task types and pipeline IDs
            task_types = []
            pipeline_ids = []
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

            # Apply pipeline_id filter if specified
            if filter_pipeline_ids:
                # Check if job contains ANY of the specified pipeline IDs
                has_matching_pipeline = any(pid in pipeline_ids for pid in filter_pipeline_ids)
                if not has_matching_pipeline:
                    continue  # Skip jobs that don't contain any of the specified pipelines

            # Extract schedule information
            schedule_type = "none"
            cron_schedule = None
            trigger_schedule = None
            continuous_settings = None
            schedule_status = "NO_SCHEDULE"

            # Check for cron schedule
            if settings.schedule:
                schedule_type = "cron"
                schedule_status = str(settings.schedule.pause_status) if settings.schedule.pause_status else "ACTIVE"
                cron_schedule = {
                    "cron_expression": settings.schedule.quartz_cron_expression,
                    "timezone": settings.schedule.timezone_id,
                    "pause_status": schedule_status,
                }

            # Check for trigger schedule
            elif settings.trigger:
                schedule_type = "trigger"
                schedule_status = str(settings.trigger.pause_status) if settings.trigger.pause_status else "ACTIVE"

                trigger_schedule = {
                    "pause_status": schedule_status,
                }

                # File arrival trigger
                if settings.trigger.file_arrival:
                    trigger_schedule["type"] = "file_arrival"
                    trigger_schedule["url"] = settings.trigger.file_arrival.url
                    trigger_schedule[
                        "min_time_between_triggers_seconds"
                    ] = settings.trigger.file_arrival.min_time_between_triggers_seconds
                    trigger_schedule[
                        "wait_after_last_change_seconds"
                    ] = settings.trigger.file_arrival.wait_after_last_change_seconds

                # Pipeline update trigger
                elif hasattr(settings.trigger, "table_update") and settings.trigger.table_update:
                    trigger_schedule["type"] = "table_update"
                    if hasattr(settings.trigger.table_update, "table_names"):
                        trigger_schedule["table_names"] = list(settings.trigger.table_update.table_names)
                    if hasattr(settings.trigger.table_update, "condition"):
                        trigger_schedule["condition"] = settings.trigger.table_update.condition

                # Periodic trigger
                elif hasattr(settings.trigger, "periodic") and settings.trigger.periodic:
                    trigger_schedule["type"] = "periodic"
                    trigger_schedule["interval"] = settings.trigger.periodic.interval
                    trigger_schedule["unit"] = str(settings.trigger.periodic.unit)

                else:
                    trigger_schedule["type"] = "unknown"

            # Check for continuous job
            elif settings.continuous:
                schedule_type = "continuous"
                schedule_status = (
                    str(settings.continuous.pause_status) if settings.continuous.pause_status else "ACTIVE"
                )
                continuous_settings = {
                    "pause_status": schedule_status,
                }

            # Extract notifications
            notifications = {
                "email_notifications": None,
                "notification_settings": None,
                "webhook_notifications": None,
            }

            # Email notifications (legacy)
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

            # Notification settings (new format)
            if hasattr(settings, "notification_settings") and settings.notification_settings:
                notifications["notification_settings"] = {
                    "no_alert_for_skipped_runs": settings.notification_settings.no_alert_for_skipped_runs,
                    "no_alert_for_canceled_runs": settings.notification_settings.no_alert_for_canceled_runs,
                }

            # Webhook notifications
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

            # Build job info dictionary
            job_info = {
                "job_id": job_summary.job_id,
                "job_name": job_name,
                "description": settings.description or "",
                "task_types": list(set(task_types)),
                "pipeline_ids": pipeline_ids,
                "schedule_type": schedule_type,
                "cron_schedule": cron_schedule,
                "trigger_schedule": trigger_schedule,
                "continuous_settings": continuous_settings,
                "schedule_status": schedule_status,
                "notifications": notifications,
                "tags": dict(settings.tags) if settings.tags else {},
            }
            all_jobs.append(job_info)

        except Exception:
            continue

    return all_jobs


def create_schedule_for_pipeline(
    dltshr_workspace_url: str,
    job_name: str,
    pipeline_id: str,
    cron_expression: str,
    time_zone: str = "UTC",
    paused: bool = False,
    email_notifications: Optional[List[str]] = None,
    tags: Optional[Dict[str, str]] = None,
    description: Optional[str] = None,
    notification_type: Optional[List[str]] = None,
    structured_email_notifications: Optional[Dict[str, List[str]]] = None,
) -> Dict[str, Any]:
    """
    Create a scheduled job for a Databricks DLT pipeline.

    Creates a Databricks job that triggers a pipeline update on a cron schedule.
    Supports optional email notifications for specific job events.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_name: Name for the scheduled job (must be unique in workspace)
        pipeline_id: ID of the DLT pipeline to schedule
        cron_expression: Quartz cron expression (6 fields: sec min hour day-of-month month day-of-week)
        time_zone: Timezone for schedule execution (e.g., "America/New_York", default: "UTC")
        paused: Whether the schedule should be paused initially (default: False)
        email_notifications: List of email addresses or Azure AD group names for notifications
        tags: Dictionary of key-value tags for job organization
        description: Optional description for the scheduled job
        notification_type: List of event types for notifications ('on_success', 'on_failure', 'on_start').
                         When email_notifications is provided but notification_type is omitted,
                         defaults to all three event types.
        structured_email_notifications: When set, builds per-channel ``JobEmailNotifications`` from
            this dict (keys ``on_start``, ``on_success``, ``on_failure``). Takes precedence over
            ``email_notifications`` / ``notification_type`` (used by Schedule API to merge
            pipeline DLT alerts with request emails).

    Returns:
        Dictionary containing:
            - Message: Status or error message
            - Status: "success" or "error"
            - Job_name: Job name (on success)
            - Job_id: Databricks job ID (on success)

    Example:
        result = create_schedule_for_pipeline(
            dltshr_workspace_url="https://adb-123.azuredatabricks.net",
            job_name="daily-pipeline-refresh",
            pipeline_id="abc-123-def",
            cron_expression="0 0 2 * * ?",
            time_zone="UTC",
            email_notifications=["admin@company.com"],
            notification_type=["on_failure", "on_success"]
        )
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return "Error: Databricks SDK is not available"

    try:
        session_token = get_auth_token(datetime.now(dt_timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        # Check if job already exists
        existing_jobs = list(w_client.jobs.list(name=job_name))
        if existing_jobs:
            return f"Job already exists: {job_name}"

        job_email_notifications = None
        if structured_email_notifications is not None:
            job_email_notifications = _job_notifications_from_structured(structured_email_notifications)
        elif email_notifications:
            job_email_notifications = _job_notifications_flat(email_notifications, notification_type)

        logger.debug(
            "Creating schedule job",
            job_name=job_name,
            pipeline_id=pipeline_id,
            cron_expression=cron_expression,
        )

        job = w_client.jobs.create(
            name=job_name,
            description=description,
            tasks=[
                Task(
                    task_key="run_pipeline",
                    pipeline_task=PipelineTask(pipeline_id=pipeline_id),
                )
            ],
            schedule=CronSchedule(
                quartz_cron_expression=cron_expression,
                timezone_id=time_zone,
                pause_status=PauseStatus.PAUSED if paused else PauseStatus.UNPAUSED,
            ),
            max_concurrent_runs=1,
            email_notifications=job_email_notifications,
            tags=tags,
        )
        logger.info("Schedule job created", job_name=job_name, job_id=job.job_id)
        return f"Schedule created successfully {job_name}"
    except Exception as e:
        return f"Error creating schedule for pipeline {pipeline_id}: {str(e)}"


def delete_schedule_for_pipeline(
    dltshr_workspace_url: str,
    pipeline_id: str,
    job_name: Optional[str] = None,
) -> str:
    """
    Delete scheduled job(s) for a Databricks pipeline.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        pipeline_id: ID of the pipeline
        job_name: Optional job name to delete. If not provided, deletes all schedules for the pipeline.

    Returns:
        Success or error message string
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return "Error: Databricks SDK is not available"

    try:
        session_token = get_auth_token(datetime.now(dt_timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        if job_name:
            # Delete specific job by name
            jobs = list(w_client.jobs.list(name=job_name))
            if not jobs:
                return f"Job not found: {job_name}"

            job_id = jobs[0].job_id
            w_client.jobs.delete(job_id=job_id)
            return f"Schedule deleted successfully: {job_name} (job_id: {job_id})"

        else:
            # Delete all jobs/schedules for the pipeline.
            # expand_tasks=True includes task details in list response, avoiding
            # individual jobs.get() calls for each job (N+1 query problem).
            deleted_jobs = []

            for job in w_client.jobs.list(expand_tasks=True):
                if not (job.settings and job.settings.tasks):
                    continue
                is_pipeline_job = any(
                    task.pipeline_task is not None
                    and task.pipeline_task.pipeline_id is not None
                    and str(task.pipeline_task.pipeline_id) == str(pipeline_id)
                    for task in job.settings.tasks
                )
                if is_pipeline_job:
                    w_client.jobs.delete(job_id=job.job_id)
                    deleted_jobs.append(job.settings.name or str(job.job_id))

            if not deleted_jobs:
                return f"No schedules found for pipeline: {pipeline_id}"

            return f"Deleted {len(deleted_jobs)} schedule(s) for pipeline {pipeline_id}: {', '.join(deleted_jobs)}"

    except Exception as e:
        return f"Error deleting schedule for pipeline {pipeline_id}: {str(e)}"


def update_schedule_for_pipeline(
    dltshr_workspace_url: str,
    job_id: str,
    cron_expression: str,
) -> str:
    """
    Update the cron expression for a scheduled job for a Databricks pipeline.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_id: ID of the job to update
        cron_expression: Quartz cron expression (6 fields: sec min hour day-of-month month day-of-week)

    Returns:
        Success or error message string
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return "Error: Databricks SDK is not available"

    # Clean the cron expression - remove any surrounding quotes
    cron_expression = cron_expression.strip().strip('"').strip("'")

    try:
        session_token = get_auth_token(datetime.now(dt_timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        # Get current job settings
        job = w_client.jobs.get(job_id=job_id)
        if not job.settings:
            return f"Error: Job {job_id} has no settings"

        current_settings = job.settings
        current_schedule = current_settings.schedule

        # Preserve current timezone and pause status, or use defaults (UTC)
        current_timezone = current_schedule.timezone_id if current_schedule and current_schedule.timezone_id else "UTC"
        current_pause_status = current_schedule.pause_status if current_schedule else PauseStatus.UNPAUSED

        # Create new schedule with updated cron expression
        new_schedule = CronSchedule(
            quartz_cron_expression=cron_expression,
            timezone_id=current_timezone,
            pause_status=current_pause_status if current_pause_status else PauseStatus.UNPAUSED,
        )

        # Clear other trigger types (only one can be set: schedule, trigger, or continuous)
        current_settings.trigger = None
        current_settings.continuous = None
        current_settings.schedule = new_schedule

        w_client.jobs.reset(job_id=job_id, new_settings=current_settings)
        return f"Schedule updated successfully: {job_id} with cron expression {cron_expression}"
    except Exception as e:
        return f"Error updating schedule for job {job_id} with cron expression {cron_expression}: {str(e)}"


def update_schedule_tags(
    dltshr_workspace_url: str,
    job_id: str,
    tags: Dict[str, str],
) -> str:
    """Update tags on an existing schedule job, preserving all other settings.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_id: ID of the job to update
        tags: Dictionary of tags to set on the job

    Returns:
        Success or error message string
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return "Error: Databricks SDK is not available"

    try:
        session_token = get_auth_token(datetime.now(dt_timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        job = w_client.jobs.get(job_id=job_id)
        if not job.settings:
            return f"Error: Job {job_id} has no settings"

        current_settings = job.settings
        current_settings.tags = tags
        w_client.jobs.reset(job_id=job_id, new_settings=current_settings)
        return f"Schedule tags updated successfully for job {job_id}"
    except Exception as e:
        return f"Error updating tags for job {job_id}: {str(e)}"


def update_timezone_for_schedule(
    dltshr_workspace_url: str,
    job_id: str,
    time_zone: str = "UTC",
) -> str:
    """
    Update the timezone for a scheduled job for a Databricks pipeline.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_id: ID of the job to update
        time_zone: Timezone for the schedule (default: "UTC", e.g., "America/New_York")

    Returns:
        Success or error message string
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return "Error: Databricks SDK is not available"
    try:
        session_token = get_auth_token(datetime.now(dt_timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        # Get current job settings
        job = w_client.jobs.get(job_id=job_id)
        if not job.settings:
            return f"Error: Job {job_id} has no settings"

        current_settings = job.settings
        current_schedule = current_settings.schedule

        if not current_schedule or not current_schedule.quartz_cron_expression:
            return f"Error: Job {job_id} does not have an existing schedule to update"

        # Preserve current cron expression and pause status
        current_cron = current_schedule.quartz_cron_expression
        current_pause_status = current_schedule.pause_status if current_schedule else PauseStatus.UNPAUSED

        # Create new schedule with updated timezone
        new_schedule = CronSchedule(
            quartz_cron_expression=current_cron,
            timezone_id=time_zone,
            pause_status=current_pause_status if current_pause_status else PauseStatus.UNPAUSED,
        )

        # Clear other trigger types (only one can be set: schedule, trigger, or continuous)
        current_settings.trigger = None
        current_settings.continuous = None
        current_settings.schedule = new_schedule

        w_client.jobs.reset(job_id=job_id, new_settings=current_settings)
        return f"Timezone updated successfully: {job_id} with time zone {time_zone}"
    except Exception as e:
        return f"Error updating schedule for job {job_id} with time zone {time_zone}: {str(e)}"


# =============================================================================
# Pipeline Schedule Notifications (Add / Remove)
# =============================================================================


def _validate_schedule_notification_recipients(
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
        dict with 'success' (bool) and 'message' (str)
    """
    if not recipients:
        return {"success": True, "message": "No recipients to validate"}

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
                f"{', '.join(invalid)}. Verify that group names are valid AD groups "
                f"in the Databricks workspace."
            ),
        }
    return {"success": True, "message": "All AD group recipients are valid"}


def add_schedule_notifications(
    dltshr_workspace_url: str,
    job_id: str,
    email_notifications: list[str],
    email_notification_type: list[str],
) -> dict | str:
    """
    Append email/AD group notifications to a pipeline schedule job.

    Adds the provided recipients to the specified event-type lists. Recipients
    that are already present in a given list are silently skipped (no duplicates).
    Existing notifications and recipients are never removed.

    Default event types when none provided: ``["on_failure", "on_start"]``

    Validations:
    1. Job exists
    2. AD group recipients exist in the workspace

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_id: ID of the schedule job to update
        email_notifications: List of email addresses or AD group names to add
        email_notification_type: Event types: 'on_success', 'on_start', 'on_failure'

    Returns:
        dict with updated notification details on success, error string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(dt_timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        job = w_client.jobs.get(job_id=job_id)
        if not job or not job.settings:
            return f"Schedule job not found: {job_id}"

        recipient_validation = _validate_schedule_notification_recipients(w_client, email_notifications)
        if not recipient_validation["success"]:
            return recipient_validation["message"]

        existing = job.settings.email_notifications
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

        job_name = job.settings.name or f"Job-{job_id}"
        logger.info("Schedule notifications added", job_name=job_name, job_id=job_id)
        return {
            "job_id": int(job_id),
            "job_name": job_name,
            "on_start": new_on_start,
            "on_success": new_on_success,
            "on_failure": new_on_failure,
        }

    except Exception as e:
        logger.error("Failed to add schedule notifications", job_id=job_id, error=str(e))
        return f"Failed to add notifications to schedule job '{job_id}': {str(e)}"


def remove_schedule_notifications(
    dltshr_workspace_url: str,
    job_id: str,
    email_notifications: list[str],
    email_notification_type: list[str] | None = None,
) -> dict | str:
    """
    Remove email/AD group notifications from a pipeline schedule job.

    When ``email_notification_type`` is provided, recipients are removed only
    from the specified event-type lists. When omitted, recipients are removed
    from **all** event-type lists.

    Validations:
    1. Job exists

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_id: ID of the schedule job to update
        email_notifications: List of email addresses or AD group names to remove
        email_notification_type: Event types to remove from; None means all

    Returns:
        dict with updated notification details on success, error string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(dt_timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        job = w_client.jobs.get(job_id=job_id)
        if not job or not job.settings:
            return f"Schedule job not found: {job_id}"

        existing = job.settings.email_notifications
        if not existing:
            job_name = job.settings.name or f"Job-{job_id}"
            return {
                "job_id": int(job_id),
                "job_name": job_name,
                "message": "Schedule has no existing notifications to remove",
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

        job_name = job.settings.name or f"Job-{job_id}"
        logger.info("Schedule notifications removed", job_name=job_name, job_id=job_id)
        return {
            "job_id": int(job_id),
            "job_name": job_name,
            "on_start": new_on_start,
            "on_success": new_on_success,
            "on_failure": new_on_failure,
        }

    except Exception as e:
        logger.error("Failed to remove schedule notifications", job_id=job_id, error=str(e))
        return f"Failed to remove notifications from schedule job '{job_id}': {str(e)}"


# =============================================================================
# Pause / Unpause Pipeline Schedule
# =============================================================================


def pause_schedule(
    dltshr_workspace_url: str,
    job_id: str,
    paused: bool = True,
) -> dict | str:
    """
    Pause or unpause a pipeline schedule.

    Sets the ``pause_status`` on the existing cron schedule to
    ``PAUSED`` or ``UNPAUSED``.

    Validations:
    1. Schedule job exists
    2. Job has an existing cron schedule

    Args:
        dltshr_workspace_url: Databricks workspace URL
        job_id: ID of the schedule job to update
        paused: True to pause, False to unpause (default: True)

    Returns:
        dict with job details on success, error string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(dt_timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        job = w_client.jobs.get(job_id=job_id)
        if not job or not job.settings:
            return f"Schedule job not found: {job_id}"

        current_schedule = job.settings.schedule
        if not current_schedule or not current_schedule.quartz_cron_expression:
            job_name = job.settings.name or f"Job-{job_id}"
            return f"Schedule '{job_name}' does not have a cron schedule to pause/unpause"

        target_status = PauseStatus.PAUSED if paused else PauseStatus.UNPAUSED

        if current_schedule.pause_status == target_status:
            status_word = "paused" if paused else "unpaused"
            job_name = job.settings.name or f"Job-{job_id}"
            return {
                "job_id": int(job_id),
                "job_name": job_name,
                "message": f"Schedule is already {status_word}",
                "paused": paused,
                "cron_expression": current_schedule.quartz_cron_expression,
                "timezone": current_schedule.timezone_id or "UTC",
                "unchanged": True,
            }

        new_schedule = CronSchedule(
            quartz_cron_expression=current_schedule.quartz_cron_expression,
            timezone_id=current_schedule.timezone_id or "UTC",
            pause_status=target_status,
        )

        job.settings.trigger = None
        job.settings.continuous = None
        job.settings.schedule = new_schedule

        w_client.jobs.reset(job_id=job_id, new_settings=job.settings)

        status_word = "paused" if paused else "unpaused"
        job_name = job.settings.name or f"Job-{job_id}"
        logger.info(
            f"Pipeline schedule {status_word}",
            job_name=job_name,
            job_id=job_id,
        )
        return {
            "job_id": int(job_id),
            "job_name": job_name,
            "paused": paused,
            "cron_expression": current_schedule.quartz_cron_expression,
            "timezone": current_schedule.timezone_id or "UTC",
        }

    except Exception as e:
        logger.error("Failed to pause/unpause pipeline schedule", job_id=job_id, error=str(e))
        return f"Failed to pause/unpause schedule '{job_id}': {str(e)}"


if __name__ == "__main__":
    # Example usage

    val = delete_schedule_for_pipeline(
        dltshr_workspace_url="https://adb-3328600036097005.5.azuredatabricks.net/",
        pipeline_id="a0e5fdcc-fd91-4823-ba73-b859b6462530",
        job_name="test-schedule-citibike-",
    )
    print(val)
