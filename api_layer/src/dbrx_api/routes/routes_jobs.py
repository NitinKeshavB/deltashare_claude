"""Route handlers for Databricks merge pipeline jobs (incremental and full refresh)."""

import re
from typing import Optional

from dbrx_api.dependencies import get_workspace_url
from dbrx_api.jobs.dbrx_jobs import add_job_notifications as add_job_notifications_sdk
from dbrx_api.jobs.dbrx_jobs import create_merge_full_refresh_cluster as create_full_refresh_cluster_sdk
from dbrx_api.jobs.dbrx_jobs import create_merge_full_refresh_serverless as create_full_refresh_serverless_sdk
from dbrx_api.jobs.dbrx_jobs import create_merge_incremental_cluster as create_merge_cluster_sdk
from dbrx_api.jobs.dbrx_jobs import create_merge_incremental_serverless as create_merge_serverless_sdk
from dbrx_api.jobs.dbrx_jobs import list_jobs as list_jobs_sdk
from dbrx_api.jobs.dbrx_jobs import pause_job_schedule as pause_job_schedule_sdk
from dbrx_api.jobs.dbrx_jobs import remove_job_notifications as remove_job_notifications_sdk
from dbrx_api.jobs.dbrx_jobs import update_job_cron_expression as update_job_cron_sdk
from dbrx_api.jobs.dbrx_jobs import update_job_libraries as update_job_libraries_sdk
from dbrx_api.jobs.dbrx_jobs import update_job_timezone as update_job_timezone_sdk
from dbrx_api.monitoring.structured_log import get_module_logger
from dbrx_api.schemas.schemas import AddJobNotificationsRequest
from dbrx_api.schemas.schemas import CreateMergeFullRefreshRequest
from dbrx_api.schemas.schemas import CreateMergeIncrementalRequest
from dbrx_api.schemas.schemas import MergeJobEmailNotificationModel
from dbrx_api.schemas.schemas import PauseJobScheduleRequest
from dbrx_api.schemas.schemas import RemoveJobNotificationsRequest
from dbrx_api.schemas.schemas import UpdateJobCronRequest
from dbrx_api.schemas.schemas import UpdateJobLibrariesRequest
from dbrx_api.schemas.schemas import UpdateJobTimezoneRequest
from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Path
from fastapi import Query
from fastapi import Request
from fastapi import Response
from fastapi import status
from fastapi.responses import JSONResponse

logger = get_module_logger(__name__)

ROUTER_DBRX_JOBS = APIRouter(tags=["Jobs"])


def _notification_list_struct_for_job_create(
    notifications: MergeJobEmailNotificationModel | None,
) -> dict[str, list[str]]:
    """Build ``notification_list`` for ``deltashare.jobs`` from create-body notifications.

    Uses the same event-type tokens as ``MergeJobEmailNotificationModel`` and
    ``dbrx_jobs._build_email_notifications`` (``on_success``, ``on_failure``, ``on_start``).
    """
    if not notifications or not notifications.email_notifications:
        return {}
    emails = list(notifications.email_notifications)
    types = notifications.email_notification_type or ["on_failure", "on_start"]
    return {
        "on_success": list(emails) if "on_success" in types else [],
        "on_failure": list(emails) if "on_failure" in types else [],
        "on_start": list(emails) if "on_start" in types else [],
    }


# =============================================================================
# DB Sync Helpers
# =============================================================================


async def _sync_job_create_to_db(
    request: Request,
    response: Response,
    job_name: str,
    databricks_job_id: str,
    source_asset: str,
    target_asset: str,
    job_type: str,
    load_strategy: str,
    *,
    key_columns: str = "",
    watermark_column: str = "",
    schedule_type: str | None = None,
    cron_expression: str | None = None,
    cron_timezone: str | None = None,
    serverless: bool = True,
    cluster_config: dict | None = None,
    tags: dict | None = None,
    notification_list: dict | None = None,
    source_schema: str | None = None,
) -> None:
    """Persist a newly created job to the workflow DB (best-effort)."""
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return
    try:
        from dbrx_api.workflow.db.repository_job import JobRepository

        repo = JobRepository(request.app.state.domain_db_pool.pool)
        await repo.create_or_upsert_from_api(
            job_name=job_name,
            databricks_job_id=databricks_job_id,
            source_asset=source_asset,
            target_asset=target_asset,
            job_type=job_type,
            load_strategy=load_strategy,
            key_columns=key_columns,
            watermark_column=watermark_column,
            schedule_type=schedule_type,
            cron_expression=cron_expression,
            cron_timezone=cron_timezone,
            serverless=serverless,
            cluster_config=cluster_config,
            tags=tags,
            notification_list=notification_list,
            source_schema=source_schema,
            created_by="api",
        )
        logger.info("Synced job create to workflow DB", job_name=job_name, databricks_job_id=databricks_job_id)
    except Exception as db_err:
        logger.warning(
            "Failed to sync job create to workflow DB (Databricks create succeeded)",
            job_name=job_name,
            error=str(db_err),
        )
        response.headers["X-DB-Sync-Status"] = "failed"


async def _sync_job_update_to_db(
    request: Request,
    response: Response,
    job_name: str,
    databricks_job_id: str,
    *,
    cron_expression: str | None = None,
    cron_timezone: str | None = None,
    schedule_type: str | None = None,
    notification_list: dict | None = None,
    tags: dict | None = None,
) -> None:
    """Sync a job schedule/notification update to the workflow DB (best-effort)."""
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return
    try:
        from dbrx_api.workflow.db.repository_job import JobRepository

        repo = JobRepository(request.app.state.domain_db_pool.pool)
        await repo.update_schedule_from_api(
            job_name=job_name,
            databricks_job_id=databricks_job_id,
            cron_expression=cron_expression,
            cron_timezone=cron_timezone,
            schedule_type=schedule_type,
            notification_list=notification_list,
            tags=tags,
            created_by="api",
        )
        logger.info("Synced job update to workflow DB", job_name=job_name)
    except Exception as db_err:
        logger.warning(
            "Failed to sync job update to workflow DB (Databricks update succeeded)",
            job_name=job_name,
            error=str(db_err),
        )
        response.headers["X-DB-Sync-Status"] = "failed"


# =============================================================================
# List Jobs (non-pipeline jobs only)
# =============================================================================


@ROUTER_DBRX_JOBS.get(
    "/jobs",
    summary="List Jobs",
    responses={
        status.HTTP_200_OK: {
            "description": "List of all non-pipeline jobs (auto-paginated)",
            "content": {
                "application/json": {
                    "example": {
                        "total": 2,
                        "jobs": [
                            {
                                "job_id": 123456,
                                "job_name": "dltshr-merge-incremental-sync",
                                "task_types": ["spark_python"],
                                "schedule_type": "cron",
                                "schedule_status": "ACTIVE",
                            },
                            {
                                "job_id": 789012,
                                "job_name": "dltshr-merge-full-refresh",
                                "task_types": ["spark_python"],
                                "schedule_type": "none",
                                "schedule_status": "NO_SCHEDULE",
                            },
                        ],
                    }
                }
            },
        },
    },
)
async def list_all_jobs(
    request: Request,
    response: Response,
    workspace_url: str = Depends(get_workspace_url),
    job_name_search_string: Optional[str] = Query(
        default=None,
        description="Optional search string to filter jobs by name (case-insensitive)",
    ),
) -> dict:
    """
    List all non-pipeline jobs with schedule and notification details.

    Returns only jobs that do **not** contain pipeline tasks. This includes
    merge incremental, merge full refresh, and any other spark_python / notebook /
    SQL jobs.

    Jobs that have pipeline tasks (DLT pipelines) are excluded — use the
    `/schedules` endpoint for those.

    The SDK auto-paginates through the Databricks Jobs API internally, so all
    matching jobs are returned in a single response regardless of workspace size.

    **Returned per job:**
    - `job_id`, `job_name`, `task_types`, `tags`
    - Schedule info: `schedule_type`, `cron_schedule`, `trigger_schedule`,
      `continuous_settings`, `schedule_status`
    - Notifications: `email_notifications`, `notification_settings`,
      `webhook_notifications`
    """
    logger.info(
        "Listing all jobs (non-pipeline only)",
        job_name_search_string=job_name_search_string,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    all_jobs = list_jobs_sdk(
        dltshr_workspace_url=workspace_url,
        job_name_filter=job_name_search_string,
    )

    logger.info(
        "Completed fetching all jobs",
        total_jobs=len(all_jobs),
    )

    return {
        "total": len(all_jobs),
        "jobs": all_jobs,
    }


# =============================================================================
# Merge Incremental Pipeline
# =============================================================================


@ROUTER_DBRX_JOBS.post(
    "/jobs/merge-incremental/{job_name}",
    summary="Create Merge Incremental Pipeline",
    responses={
        status.HTTP_201_CREATED: {
            "description": "Merge incremental job created successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Merge incremental job created successfully",
                        "job_id": 123456789,
                        "job_name": "dltshr-merge-incremental-sync",
                    }
                }
            },
        },
        status.HTTP_409_CONFLICT: {
            "description": "Job already exists",
            "content": {"application/json": {"example": {"detail": "Job already exists: dltshr-merge-incremental"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Invalid job name or validation failure",
            "content": {
                "application/json": {
                    "example": {"detail": "Source table 'catalog.schema.table' does not exist or is not accessible"}
                }
            },
        },
        status.HTTP_422_UNPROCESSABLE_CONTENT: {
            "description": "Validation error",
            "content": {
                "application/json": {
                    "example": {
                        "detail": [
                            {
                                "loc": ["body", "configuration", "sync.source_table"],
                                "msg": "Field required",
                                "type": "missing",
                            }
                        ]
                    }
                }
            },
        },
    },
)
async def create_merge_incremental_pipeline(
    request: Request,
    response: Response,
    create_request: CreateMergeIncrementalRequest,
    job_name: str = Path(..., min_length=1, description="Name of the job (cannot be empty)"),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Create a merge incremental pipeline job (SCD Type 1 or 2).

    Creates a Databricks job that runs `merge_pattern_load.py` to perform
    incremental data sync using watermark-based change tracking.

    **Compute modes:**
    - `serverless=true` (default): runs on serverless compute, no cluster config needed.
    - `serverless=false`: provisions a dedicated job cluster. Provide `cluster_config`
      to customise, or omit it to use defaults (Standard_D4s_v3, autoscale 1-5).

    **Validations performed at creation time:**
    1. Source table exists and is accessible
    2. Target catalog exists (auto-created if missing)
    3. Target schema exists (auto-created if missing)
    4. Key columns exist in the source table
    5. Watermark (sequence_by) column exists in the source table
    6. Spark version is valid (cluster mode only)
    7. Node type IDs are valid (cluster mode only)
    8. AD group recipients exist in the workspace (email addresses are accepted without lookup)

    **Required configuration:**
    - `sync.source_table` — 3-part name (catalog.schema.table)
    - `sync.target_table` — 3-part name (catalog.schema.table)
    - `sync.keys` — comma-separated primary key column(s)
    - `sync.scd_type` — "1" (upsert) or "2" (slowly changing dimension)
    - `sync.sequence_by` — watermark column for incremental tracking

    **Optional configuration:**
    - `sync.lookback_interval` — e.g. "1 HOUR", "30 MINUTES"
    - `sync.enable_schema_evolution_check` — default: true

    **Schedule (optional):**
    Attach a cron schedule to run the job automatically. Omit the `schedule`
    section entirely to create the job without a schedule.
    - `cron_expression` — Quartz cron (6-7 fields, e.g. `0 0 12 * * ?`)
    - `time_zone` — IANA timezone (default: `UTC`)
    - `paused` — start the schedule in a paused state (default: `false`)

    **Notifications (optional):**
    Configure email or AD group notifications for job events. Omit the
    `notifications` section entirely to create the job without notifications.
    - `email_notifications` — list of email addresses and/or AD group names
    - `email_notification_type` — list of event types: `success`, `start`,
      `failure` (default: `["failure"]`)
    """
    if job_name != job_name.strip():
        logger.warning(
            "Job name has leading or trailing spaces",
            job_name=job_name,
            stripped=job_name.strip(),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Job name cannot have leading or trailing spaces",
        )

    if not job_name.strip():
        logger.warning("Job name contains only whitespace")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Job name cannot contain only whitespace",
        )

    configuration_dict = create_request.configuration.model_dump(by_alias=True)

    logger.info(
        "Creating merge incremental pipeline job",
        job_name=job_name,
        source_table=configuration_dict.get("sync.source_table"),
        target_table=configuration_dict.get("sync.target_table"),
        scd_type=configuration_dict.get("sync.scd_type"),
        serverless=create_request.serverless,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Target collision check: ensure no other job or pipeline writes to same target
    _target_fqn = configuration_dict.get("sync.target_table", "")
    if _target_fqn and hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            from dbrx_api.workflow.db.repository_job import JobRepository as _JobRepo
            from dbrx_api.workflow.db.repository_pipeline import PipelineRepository as _PipeRepo

            _pool = request.app.state.domain_db_pool.pool
            _jr = _JobRepo(_pool)
            _pr = _PipeRepo(_pool)
            _existing_jobs = await _jr.list_by_target_asset(_target_fqn, include_deleted=False)
            if _existing_jobs:
                _jnames = ", ".join(sorted({str(r.get("job_name", "?")) for r in _existing_jobs}))
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"Target '{_target_fqn}' is already managed by job(s): {_jnames}",
                )
            _existing_pipes = await _pr.list_by_target_table(_target_fqn, include_deleted=False)
            if _existing_pipes:
                _pnames = ", ".join(sorted({str(r.get("pipeline_name", "?")) for r in _existing_pipes}))
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=(
                        f"Target '{_target_fqn}' is already managed by pipeline(s): {_pnames}. "
                        "A job and pipeline cannot write to the same target."
                    ),
                )
        except HTTPException:
            raise
        except Exception as _check_err:
            logger.debug("Target collision check skipped: {}", _check_err)

    schedule_dict = create_request.schedule.model_dump() if create_request.schedule else None
    notifications_dict = create_request.notifications.model_dump() if create_request.notifications else None

    if create_request.serverless:
        logger.info("Creating serverless merge incremental job", job_name=job_name)
        result = create_merge_serverless_sdk(
            dltshr_workspace_url=workspace_url,
            job_name=job_name,
            configuration=configuration_dict,
            tags=create_request.tags,
            schedule=schedule_dict,
            notifications=notifications_dict,
        )
    else:
        cluster_config_dict = create_request.cluster_config.model_dump() if create_request.cluster_config else None
        logger.info(
            "Creating merge incremental job with cluster",
            job_name=job_name,
            cluster_config=cluster_config_dict,
        )
        result = create_merge_cluster_sdk(
            dltshr_workspace_url=workspace_url,
            job_name=job_name,
            configuration=configuration_dict,
            tags=create_request.tags,
            cluster_config=cluster_config_dict,
            schedule=schedule_dict,
            notifications=notifications_dict,
        )

    if isinstance(result, str):
        if "already exists" in result.lower():
            logger.warning("Job already exists", job_name=job_name)
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=result,
            )
        elif "permission" in result.lower():
            logger.warning("Permission denied", job_name=job_name, error=result)
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=result,
            )
        else:
            logger.error("Failed to create merge incremental job", job_name=job_name, error=result)
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )

    response.status_code = status.HTTP_201_CREATED
    logger.info(
        "Merge incremental job created successfully",
        job_name=job_name,
        job_id=result.get("job_id"),
    )

    # DB sync: persist job to workflow database
    _scd_type = configuration_dict.get("sync.scd_type", "2")
    _load_strat = "scd1" if _scd_type == "1" else "scd2"
    _sched = create_request.schedule
    _sched_type = None
    _cron_expr, _cron_tz = None, None
    if _sched:
        _sched_type = "PAUSED" if _sched.paused else "CRON"
        _cron_expr = _sched.cron_expression
        _cron_tz = _sched.time_zone
    _notif_struct = _notification_list_struct_for_job_create(create_request.notifications)
    _cluster_cfg = create_request.cluster_config.model_dump() if create_request.cluster_config else None
    await _sync_job_create_to_db(
        request,
        response,
        job_name=job_name,
        databricks_job_id=str(result.get("job_id", "")),
        source_asset=configuration_dict.get("sync.source_table", ""),
        target_asset=configuration_dict.get("sync.target_table", ""),
        job_type="MERGE_INCREMENTAL",
        load_strategy=_load_strat,
        key_columns=configuration_dict.get("sync.keys", ""),
        watermark_column=configuration_dict.get("sync.sequence_by", ""),
        schedule_type=_sched_type,
        cron_expression=_cron_expr,
        cron_timezone=_cron_tz,
        serverless=create_request.serverless,
        cluster_config=_cluster_cfg,
        tags=create_request.tags or {},
        notification_list=_notif_struct,
    )

    return JSONResponse(
        status_code=status.HTTP_201_CREATED,
        content={
            "message": "Merge incremental job created successfully",
            "job_id": result.get("job_id"),
            "job_name": result.get("job_name"),
        },
    )


# =============================================================================
# Merge Full Refresh Pipeline
# =============================================================================


@ROUTER_DBRX_JOBS.post(
    "/jobs/merge-full-refresh/{job_name}",
    summary="Create Merge Full Refresh Pipeline",
    responses={
        status.HTTP_201_CREATED: {
            "description": "Merge full refresh job created successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Merge full refresh job created successfully",
                        "job_id": 123456789,
                        "job_name": "dltshr-merge-full-refresh",
                    }
                }
            },
        },
        status.HTTP_409_CONFLICT: {
            "description": "Job already exists",
            "content": {"application/json": {"example": {"detail": "Job already exists: dltshr-merge-full-refresh"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Invalid job name or validation failure",
            "content": {
                "application/json": {
                    "example": {"detail": "Source table 'catalog.schema.table' does not exist or is not accessible"}
                }
            },
        },
        status.HTTP_422_UNPROCESSABLE_CONTENT: {
            "description": "Validation error",
            "content": {
                "application/json": {
                    "example": {
                        "detail": [
                            {
                                "loc": ["body", "configuration", "sync.source_table"],
                                "msg": "Field required",
                                "type": "missing",
                            }
                        ]
                    }
                }
            },
        },
    },
)
async def create_merge_full_refresh_pipeline(
    request: Request,
    response: Response,
    create_request: CreateMergeFullRefreshRequest,
    job_name: str = Path(..., min_length=1, description="Name of the job (cannot be empty)"),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Create a merge full refresh pipeline job.

    Creates a Databricks job that runs `merge_pattern_load.py` to perform
    a complete overwrite of the target table from the source table.

    **Compute modes:**
    - `serverless=true` (default): runs on serverless compute, no cluster config needed.
    - `serverless=false`: provisions a dedicated job cluster. Provide `cluster_config`
      to customise, or omit it to use defaults (Standard_D4s_v3, autoscale 1-5).

    **Validations performed at creation time:**
    1. Source table exists and is accessible
    2. Target catalog exists (auto-created if missing)
    3. Target schema exists (auto-created if missing)
    4. Spark version is valid (cluster mode only)
    5. Node type IDs are valid (cluster mode only)
    6. AD group recipients exist in the workspace (email addresses are accepted without lookup)

    **Required configuration:**
    - `sync.source_table` — 3-part name (catalog.schema.table)
    - `sync.target_table` — 3-part name (catalog.schema.table)

    No keys, watermark column, or lookback interval are needed for full refresh.
    The SCD type is automatically set to `full_refresh`.

    **Schedule (optional):**
    Attach a cron schedule to run the job automatically. Omit the `schedule`
    section entirely to create the job without a schedule.
    - `cron_expression` — Quartz cron (6-7 fields, e.g. `0 0 12 * * ?`)
    - `time_zone` — IANA timezone (default: `UTC`)
    - `paused` — start the schedule in a paused state (default: `false`)

    **Notifications (optional):**
    Configure email or AD group notifications for job events. Omit the
    `notifications` section entirely to create the job without notifications.
    - `email_notifications` — list of email addresses and/or AD group names
    - `email_notification_type` — list of event types: `success`, `start`,
      `failure` (default: `["failure"]`)
    """
    if job_name != job_name.strip():
        logger.warning(
            "Job name has leading or trailing spaces",
            job_name=job_name,
            stripped=job_name.strip(),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Job name cannot have leading or trailing spaces",
        )

    if not job_name.strip():
        logger.warning("Job name contains only whitespace")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Job name cannot contain only whitespace",
        )

    configuration_dict = create_request.configuration.model_dump(by_alias=True)

    logger.info(
        "Creating merge full refresh pipeline job",
        job_name=job_name,
        source_table=configuration_dict.get("sync.source_table"),
        target_table=configuration_dict.get("sync.target_table"),
        serverless=create_request.serverless,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Target collision check: ensure no other job or pipeline writes to same target
    _target_fqn = configuration_dict.get("sync.target_table", "")
    if _target_fqn and hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            from dbrx_api.workflow.db.repository_job import JobRepository as _JobRepo
            from dbrx_api.workflow.db.repository_pipeline import PipelineRepository as _PipeRepo

            _pool = request.app.state.domain_db_pool.pool
            _jr = _JobRepo(_pool)
            _pr = _PipeRepo(_pool)
            _existing_jobs = await _jr.list_by_target_asset(_target_fqn, include_deleted=False)
            if _existing_jobs:
                _jnames = ", ".join(sorted({str(r.get("job_name", "?")) for r in _existing_jobs}))
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"Target '{_target_fqn}' is already managed by job(s): {_jnames}",
                )
            _existing_pipes = await _pr.list_by_target_table(_target_fqn, include_deleted=False)
            if _existing_pipes:
                _pnames = ", ".join(sorted({str(r.get("pipeline_name", "?")) for r in _existing_pipes}))
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=(
                        f"Target '{_target_fqn}' is already managed by pipeline(s): {_pnames}. "
                        "A job and pipeline cannot write to the same target."
                    ),
                )
        except HTTPException:
            raise
        except Exception as _check_err:
            logger.debug("Target collision check skipped: {}", _check_err)

    schedule_dict = create_request.schedule.model_dump() if create_request.schedule else None
    notifications_dict = create_request.notifications.model_dump() if create_request.notifications else None

    if create_request.serverless:
        logger.info("Creating serverless merge full refresh job", job_name=job_name)
        result = create_full_refresh_serverless_sdk(
            dltshr_workspace_url=workspace_url,
            job_name=job_name,
            configuration=configuration_dict,
            tags=create_request.tags,
            schedule=schedule_dict,
            notifications=notifications_dict,
        )
    else:
        cluster_config_dict = create_request.cluster_config.model_dump() if create_request.cluster_config else None
        logger.info(
            "Creating merge full refresh job with cluster",
            job_name=job_name,
            cluster_config=cluster_config_dict,
        )
        result = create_full_refresh_cluster_sdk(
            dltshr_workspace_url=workspace_url,
            job_name=job_name,
            configuration=configuration_dict,
            tags=create_request.tags,
            cluster_config=cluster_config_dict,
            schedule=schedule_dict,
            notifications=notifications_dict,
        )

    if isinstance(result, str):
        if "already exists" in result.lower():
            logger.warning("Job already exists", job_name=job_name)
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=result,
            )
        elif "permission" in result.lower():
            logger.warning("Permission denied", job_name=job_name, error=result)
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=result,
            )
        else:
            logger.error("Failed to create merge full refresh job", job_name=job_name, error=result)
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )

    response.status_code = status.HTTP_201_CREATED
    logger.info(
        "Merge full refresh job created successfully",
        job_name=job_name,
        job_id=result.get("job_id"),
    )

    # DB sync: persist job to workflow database
    _sched = create_request.schedule
    _sched_type = None
    _cron_expr, _cron_tz = None, None
    if _sched:
        _sched_type = "PAUSED" if _sched.paused else "CRON"
        _cron_expr = _sched.cron_expression
        _cron_tz = _sched.time_zone
    _notif_struct = _notification_list_struct_for_job_create(create_request.notifications)
    _cluster_cfg = create_request.cluster_config.model_dump() if create_request.cluster_config else None
    await _sync_job_create_to_db(
        request,
        response,
        job_name=job_name,
        databricks_job_id=str(result.get("job_id", "")),
        source_asset=configuration_dict.get("sync.source_table", ""),
        target_asset=configuration_dict.get("sync.target_table", ""),
        job_type="FULL_REFRESH",
        load_strategy="full_refresh",
        schedule_type=_sched_type,
        cron_expression=_cron_expr,
        cron_timezone=_cron_tz,
        serverless=create_request.serverless,
        cluster_config=_cluster_cfg,
        tags=create_request.tags or {},
        notification_list=_notif_struct,
    )

    return JSONResponse(
        status_code=status.HTTP_201_CREATED,
        content={
            "message": "Merge full refresh job created successfully",
            "job_id": result.get("job_id"),
            "job_name": result.get("job_name"),
        },
    )


# =============================================================================
# Job Notifications (Add / Remove)
# =============================================================================


@ROUTER_DBRX_JOBS.put(
    "/jobs/{job_name}/notifications",
    summary="Add Job Notifications",
    responses={
        status.HTTP_200_OK: {
            "description": "Notifications added successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Notifications added successfully",
                        "job_id": 123456789,
                        "job_name": "dltshr-merge-incremental-sync",
                        "on_start": ["user@example.com", "data-engineering-team"],
                        "on_success": [],
                        "on_failure": ["user@example.com", "data-engineering-team"],
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Job not found",
            "content": {"application/json": {"example": {"detail": "Job not found: my-job"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Validation failure",
            "content": {
                "application/json": {
                    "example": {"detail": "The following AD groups were not found in the workspace: fake-group"}
                }
            },
        },
    },
)
async def add_notifications_to_job(
    request: Request,
    response: Response,
    add_request: AddJobNotificationsRequest,
    job_name: str = Path(..., min_length=1, description="Name of the job"),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Append email / AD group notifications to an existing job.

    Adds the provided recipients to the specified event-type lists.
    Duplicates are silently skipped — existing recipients and their current
    event-type subscriptions are **never** removed. Use the DELETE endpoint
    to remove recipients explicitly.

    **Default event types:** ``on_success``, ``on_failure``, ``on_start``

    **Validations performed:**
    1. Job exists in the workspace
    2. AD group recipients exist in the workspace (emails accepted without lookup)

    **Request body:**
    - `email_notifications` — list of email addresses and/or AD group names to add
    - `email_notification_type` — list of event types: ``on_success``, ``on_start``,
      ``on_failure`` (default: all three)
    """
    logger.info(
        "Adding notifications to job",
        job_name=job_name,
        recipients=add_request.email_notifications,
        types=add_request.email_notification_type,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    result = add_job_notifications_sdk(
        dltshr_workspace_url=workspace_url,
        job_name=job_name,
        email_notifications=add_request.email_notifications,
        email_notification_type=add_request.email_notification_type,
    )

    if isinstance(result, str):
        if "not found" in result.lower():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=result)

    logger.info("Notifications added successfully", job_name=job_name, job_id=result.get("job_id"))

    # DB sync: persist structured notification_list
    await _sync_job_update_to_db(
        request,
        response,
        job_name=job_name,
        databricks_job_id=str(result.get("job_id", "")),
        notification_list={
            "on_success": result.get("on_success", []),
            "on_failure": result.get("on_failure", []),
            "on_start": result.get("on_start", []),
        },
    )

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "message": "Notifications added successfully",
            "job_id": result.get("job_id"),
            "job_name": result.get("job_name"),
            "on_start": result.get("on_start", []),
            "on_success": result.get("on_success", []),
            "on_failure": result.get("on_failure", []),
        },
    )


@ROUTER_DBRX_JOBS.delete(
    "/jobs/{job_name}/notifications",
    summary="Remove Job Notifications",
    responses={
        status.HTTP_200_OK: {
            "description": "Notifications removed successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Notifications removed successfully",
                        "job_id": 123456789,
                        "job_name": "dltshr-merge-incremental-sync",
                        "on_start": [],
                        "on_success": [],
                        "on_failure": [],
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Job not found",
            "content": {"application/json": {"example": {"detail": "Job not found: my-job"}}},
        },
    },
)
async def remove_notifications_from_job(
    request: Request,
    response: Response,
    remove_request: RemoveJobNotificationsRequest,
    job_name: str = Path(..., min_length=1, description="Name of the job"),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Remove email or AD group notifications from an existing job.

    Recipients are removed from the lists named by ``email_notification_type``.
    When the field is omitted from the body, the default is **all** lists
    (``on_success``, ``on_failure``, ``on_start``). Matching is case-insensitive;
    recipients not currently configured are silently skipped.

    **Validations performed:**
    1. Job exists in the workspace

    **Request body:**
    - `email_notifications` — list of email addresses and/or AD group names to remove
    - `email_notification_type` *(optional)* — list: ``on_success``, ``on_start``,
      ``on_failure``. Omit to use the default (all three).
    """
    logger.info(
        "Removing notifications from job",
        job_name=job_name,
        recipients=remove_request.email_notifications,
        types=remove_request.email_notification_type,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    result = remove_job_notifications_sdk(
        dltshr_workspace_url=workspace_url,
        job_name=job_name,
        email_notifications=remove_request.email_notifications,
        email_notification_type=remove_request.email_notification_type,
    )

    if isinstance(result, str):
        if "not found" in result.lower():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=result)

    logger.info("Notifications removed successfully", job_name=job_name, job_id=result.get("job_id"))

    # DB sync: persist structured notification_list
    await _sync_job_update_to_db(
        request,
        response,
        job_name=job_name,
        databricks_job_id=str(result.get("job_id", "")),
        notification_list={
            "on_success": result.get("on_success", []),
            "on_failure": result.get("on_failure", []),
            "on_start": result.get("on_start", []),
        },
    )

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "message": "Notifications removed successfully",
            "job_id": result.get("job_id"),
            "job_name": result.get("job_name"),
            "on_start": result.get("on_start", []),
            "on_success": result.get("on_success", []),
            "on_failure": result.get("on_failure", []),
        },
    )


# =============================================================================
# Cron validation helper (same as routes_schedule.py)
# =============================================================================

QUARTZ_CRON_PATTERN = re.compile(r"^(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)(\s+\S+)?$")


def _validate_quartz_cron(cron_expression: str) -> bool:
    """Validate Quartz cron expression format (6-7 fields)."""
    cron_expression = cron_expression.strip().strip('"').strip("'")
    if not QUARTZ_CRON_PATTERN.match(cron_expression):
        return False
    parts = cron_expression.split()
    if len(parts) < 6 or len(parts) > 7:
        return False
    for part in parts[:6]:
        if not re.match(r"^[0-9a-zA-Z\*\?\-\/\,LW#]+$", part):
            return False
    return True


# =============================================================================
# Update Job Libraries
# =============================================================================


@ROUTER_DBRX_JOBS.patch(
    "/jobs/{job_name}/libraries",
    summary="Update Job Libraries",
    responses={
        status.HTTP_200_OK: {
            "description": "Libraries updated successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Job libraries updated successfully",
                        "job_id": 123456789,
                        "job_name": "dltshr-merge-incremental-sync",
                        "python_file": "/Workspace/Shared/dltshr/dbrx_patterns/prod/files/src/merge_pattern_load.py",
                        "tasks_updated": 1,
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Job not found",
            "content": {"application/json": {"example": {"detail": "Job not found: my-job"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Validation failure",
            "content": {
                "application/json": {"example": {"detail": "Job 'my-job' has no spark_python_task to update"}}
            },
        },
    },
)
async def update_job_libraries_path(
    request: Request,
    response: Response,
    lib_request: UpdateJobLibrariesRequest,
    job_name: str = Path(..., min_length=1, description="Name of the job"),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Update the python_file (library) path for a spark_python_task job.

    Replaces the ``python_file`` in every ``spark_python_task`` within
    the job's task list. Pipeline jobs are rejected — use the pipeline
    API for those.

    **Validations performed:**
    1. Job exists in the workspace
    2. Job is not a pipeline job
    3. Job has at least one spark_python_task
    4. Library path is a valid absolute path to a .py file

    **Request body:**
    - `library_path` — Workspace path to the python file
    """
    logger.info(
        "Updating job libraries",
        job_name=job_name,
        python_file=lib_request.python_file,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    result = update_job_libraries_sdk(
        dltshr_workspace_url=workspace_url,
        job_name=job_name,
        python_file=lib_request.python_file,
    )

    if isinstance(result, str):
        if "not found" in result.lower():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=result)

    logger.info("Job libraries updated successfully", job_name=job_name, job_id=result.get("job_id"))
    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "message": "Job libraries updated successfully",
            "job_id": result.get("job_id"),
            "job_name": result.get("job_name"),
            "python_file": result.get("python_file"),
            "tasks_updated": result.get("tasks_updated"),
        },
    )


# =============================================================================
# Update Job Cron Expression
# =============================================================================


@ROUTER_DBRX_JOBS.patch(
    "/jobs/{job_name}/schedule/cron",
    summary="Update Job Cron Expression",
    responses={
        status.HTTP_200_OK: {
            "description": "Cron expression updated successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Cron expression updated successfully",
                        "job_id": 123456789,
                        "job_name": "dltshr-merge-incremental-sync",
                        "cron_expression": "0 0 12 * * ?",
                        "timezone": "UTC",
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Job not found",
            "content": {"application/json": {"example": {"detail": "Job not found: my-job"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Invalid cron expression",
            "content": {"application/json": {"example": {"detail": "Invalid Quartz cron expression: bad-cron"}}},
        },
        status.HTTP_409_CONFLICT: {
            "description": "Schedule already has this cron expression",
            "content": {
                "application/json": {"example": {"detail": "Schedule already has cron expression: 0 0 12 * * ?"}}
            },
        },
    },
)
async def update_job_cron(
    request: Request,
    response: Response,
    cron_request: UpdateJobCronRequest,
    job_name: str = Path(..., min_length=1, description="Name of the job"),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Update the cron expression for a job's schedule.

    Preserves the existing timezone and pause status. Pipeline jobs are
    rejected — use the schedule API for those.

    **Validations performed:**
    1. Valid Quartz cron expression (6-7 fields)
    2. Job exists in the workspace
    3. Job is not a pipeline job

    **Request body:**
    - `cron_expression` — Quartz cron expression (e.g. ``0 0 12 * * ?``)
    """
    cron_expression = cron_request.cron_expression

    if not _validate_quartz_cron(cron_expression):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid Quartz cron expression: {cron_expression}",
        )

    logger.info(
        "Updating job cron expression",
        job_name=job_name,
        cron_expression=cron_expression,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    result = update_job_cron_sdk(
        dltshr_workspace_url=workspace_url,
        job_name=job_name,
        cron_expression=cron_expression,
    )

    if isinstance(result, str):
        if "not found" in result.lower():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=result)

    if isinstance(result, dict) and result.get("unchanged"):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Schedule already has cron expression: {cron_expression}",
        )

    logger.info("Job cron expression updated", job_name=job_name, job_id=result.get("job_id"))
    # DB sync: cron update
    await _sync_job_update_to_db(
        request,
        response,
        job_name=job_name,
        databricks_job_id=str(result.get("job_id", "")),
        cron_expression=result.get("cron_expression"),
        cron_timezone=result.get("timezone"),
        schedule_type="CRON",
    )

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "message": "Cron expression updated successfully",
            "job_id": result.get("job_id"),
            "job_name": result.get("job_name"),
            "cron_expression": result.get("cron_expression"),
            "timezone": result.get("timezone"),
        },
    )


# =============================================================================
# Update Job Timezone
# =============================================================================


@ROUTER_DBRX_JOBS.patch(
    "/jobs/{job_name}/schedule/timezone",
    summary="Update Job Timezone",
    responses={
        status.HTTP_200_OK: {
            "description": "Timezone updated successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Timezone updated successfully",
                        "job_id": 123456789,
                        "job_name": "dltshr-merge-incremental-sync",
                        "cron_expression": "0 0 12 * * ?",
                        "timezone": "America/New_York",
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Job not found",
            "content": {"application/json": {"example": {"detail": "Job not found: my-job"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Job has no existing schedule",
            "content": {
                "application/json": {
                    "example": {"detail": "Job 'my-job' does not have an existing schedule to update"}
                }
            },
        },
        status.HTTP_409_CONFLICT: {
            "description": "Schedule already has this timezone",
            "content": {"application/json": {"example": {"detail": "Schedule already has timezone: UTC"}}},
        },
    },
)
async def update_job_schedule_timezone(
    request: Request,
    response: Response,
    tz_request: UpdateJobTimezoneRequest,
    job_name: str = Path(..., min_length=1, description="Name of the job"),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Update the timezone for a job's schedule.

    Preserves the existing cron expression and pause status. Pipeline jobs
    are rejected — use the schedule API for those.

    **Validations performed:**
    1. Job exists in the workspace
    2. Job is not a pipeline job
    3. Job has an existing cron schedule

    **Request body:**
    - `time_zone` — IANA timezone (e.g. ``America/New_York``, ``UTC``)
    """
    time_zone = tz_request.time_zone

    logger.info(
        "Updating job timezone",
        job_name=job_name,
        time_zone=time_zone,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    result = update_job_timezone_sdk(
        dltshr_workspace_url=workspace_url,
        job_name=job_name,
        time_zone=time_zone,
    )

    if isinstance(result, str):
        if "not found" in result.lower():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=result)

    if isinstance(result, dict) and result.get("unchanged"):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Schedule already has timezone: {time_zone}",
        )

    logger.info("Job timezone updated", job_name=job_name, job_id=result.get("job_id"))
    # DB sync: timezone update
    await _sync_job_update_to_db(
        request,
        response,
        job_name=job_name,
        databricks_job_id=str(result.get("job_id", "")),
        cron_expression=result.get("cron_expression"),
        cron_timezone=result.get("timezone"),
        schedule_type="CRON",
    )

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "message": "Timezone updated successfully",
            "job_id": result.get("job_id"),
            "job_name": result.get("job_name"),
            "cron_expression": result.get("cron_expression"),
            "timezone": result.get("timezone"),
        },
    )


# =============================================================================
# Pause / Unpause Job Schedule
# =============================================================================


@ROUTER_DBRX_JOBS.patch(
    "/jobs/{job_name}/schedule/pause",
    summary="Pause / Unpause Job Schedule",
    responses={
        status.HTTP_200_OK: {
            "description": "Schedule paused/unpaused successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Job schedule paused successfully",
                        "job_id": 123456789,
                        "job_name": "dltshr-merge-incremental-sync",
                        "paused": True,
                        "cron_expression": "0 0 12 * * ?",
                        "timezone": "UTC",
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Job not found",
            "content": {"application/json": {"example": {"detail": "Job not found: my-job"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Job has no schedule",
            "content": {
                "application/json": {"example": {"detail": "Job 'my-job' does not have a schedule to pause/unpause"}}
            },
        },
        status.HTTP_409_CONFLICT: {
            "description": "Schedule is already in the requested state",
            "content": {"application/json": {"example": {"detail": "Schedule is already paused"}}},
        },
    },
)
async def pause_or_unpause_job_schedule(
    request: Request,
    response: Response,
    pause_request: PauseJobScheduleRequest,
    job_name: str = Path(..., min_length=1, description="Name of the job"),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Pause or unpause a job's cron schedule.

    Only non-pipeline jobs can be updated through this endpoint.
    Pipeline schedules should be managed through the schedule API.

    **Validations performed:**
    1. Job exists in the workspace
    2. Job is not a pipeline job
    3. Job has an existing cron schedule

    **Request body:**
    - `paused` — ``true`` to pause, ``false`` to unpause (default: ``true``)
    """
    paused = pause_request.paused

    logger.info(
        "Pausing/unpausing job schedule",
        job_name=job_name,
        paused=paused,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    result = pause_job_schedule_sdk(
        dltshr_workspace_url=workspace_url,
        job_name=job_name,
        paused=paused,
    )

    if isinstance(result, str):
        if "not found" in result.lower():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=result)

    if isinstance(result, dict) and result.get("unchanged"):
        status_word = "paused" if paused else "unpaused"
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Schedule is already {status_word}",
        )

    status_word = "paused" if paused else "unpaused"
    logger.info(f"Job schedule {status_word}", job_name=job_name, job_id=result.get("job_id"))

    # DB sync: pause/unpause state
    _sched_st = "PAUSED" if result.get("paused") else "CRON"
    if not result.get("cron_expression"):
        _sched_st = None  # unscheduled job
    await _sync_job_update_to_db(
        request,
        response,
        job_name=job_name,
        databricks_job_id=str(result.get("job_id", "")),
        cron_expression=result.get("cron_expression"),
        cron_timezone=result.get("timezone"),
        schedule_type=_sched_st,
    )

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "message": f"Job schedule {status_word} successfully",
            "job_id": result.get("job_id"),
            "job_name": result.get("job_name"),
            "paused": result.get("paused"),
            "cron_expression": result.get("cron_expression"),
            "timezone": result.get("timezone"),
        },
    )
