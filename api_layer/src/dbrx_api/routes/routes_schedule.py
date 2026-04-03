"""Schedule API routes for managing Databricks pipeline schedules."""

import re
from typing import Dict
from typing import List
from typing import Optional

from dbrx_api.dependencies import get_workspace_url
from dbrx_api.jobs.dbrx_pipelines import get_pipeline_by_name as get_pipeline_by_name_sdk
from dbrx_api.jobs.dbrx_pipelines import list_pipelines_with_search_criteria as list_pipelines_with_search_sdk
from dbrx_api.jobs.dbrx_schedule import add_schedule_notifications as add_schedule_notifications_sdk
from dbrx_api.jobs.dbrx_schedule import create_schedule_for_pipeline as create_schedule_for_pipeline_sdk
from dbrx_api.jobs.dbrx_schedule import delete_schedule_for_pipeline as delete_schedule_for_pipeline_sdk
from dbrx_api.jobs.dbrx_schedule import list_schedules as list_schedules_sdk
from dbrx_api.jobs.dbrx_schedule import pause_schedule as pause_schedule_sdk
from dbrx_api.jobs.dbrx_schedule import remove_schedule_notifications as remove_schedule_notifications_sdk
from dbrx_api.jobs.dbrx_schedule import update_schedule_for_pipeline as update_cron_expression_for_schedule_sdk
from dbrx_api.jobs.dbrx_schedule import update_timezone_for_schedule as update_timezone_for_schedule_sdk
from dbrx_api.schemas.schemas import AddJobNotificationsRequest
from dbrx_api.schemas.schemas import PauseJobScheduleRequest
from dbrx_api.schemas.schemas import RemoveJobNotificationsRequest
from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Path
from fastapi import Query
from fastapi import Request
from fastapi import Response
from fastapi import status
from fastapi.responses import JSONResponse
from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)
from pydantic import BaseModel
from pydantic import Field
from pydantic import field_validator

ROUTER_DBRX_SCHEDULE = APIRouter(tags=["Schedule"])

DATABRICKS_JOB_NAME_PATTERN = re.compile(r"^[a-zA-Z0-9_\-\s\.]+$")
DATABRICKS_JOB_NAME_MAX_LENGTH = 256

# Quartz cron pattern: 6 required fields + optional 7th (year)
QUARTZ_CRON_PATTERN = re.compile(r"^(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)(\s+\S+)?$")


def validate_quartz_cron(cron_expression: str) -> bool:
    """Validate Quartz cron expression format."""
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


class CreateScheduleRequest(BaseModel):
    """Request model for creating a schedule for a pipeline."""

    job_name: str = Field(
        ...,
        description="Name for the scheduled job (alphanumeric, hyphens, underscores, spaces, dots; max 256 chars)",
        min_length=1,
        max_length=DATABRICKS_JOB_NAME_MAX_LENGTH,
    )
    cron_expression: str = Field(
        ...,
        description="Quartz cron expression (6 fields: sec min hour day-of-month month day-of-week)",
        examples=["0 0 12 * * ?", "0 30 9 ? * MON-FRI"],
    )
    time_zone: str = Field(default="UTC", description="Timezone for the schedule (e.g., 'America/New_York', 'UTC')")
    paused: bool = Field(default=False, description="Whether the schedule should be paused initially")
    email_notifications: Optional[List[str]] = Field(
        default=None, description="List of email addresses for notifications"
    )
    tags: Optional[Dict[str, str]] = Field(default=None, description="Dictionary of tags for the job")

    @field_validator("job_name")
    @classmethod
    def validate_job_name(cls, v: str) -> str:
        """Validate job name follows Databricks naming conventions."""
        v = v.strip()
        if not v:
            raise ValueError("Job name cannot be empty or whitespace only")
        if not DATABRICKS_JOB_NAME_PATTERN.match(v):
            raise ValueError(
                "Job name must contain only alphanumeric characters, hyphens, underscores, spaces, and dots"
            )
        return v

    @field_validator("cron_expression")
    @classmethod
    def validate_cron_expression(cls, v: str) -> str:
        """Validate cron expression is valid Quartz format."""
        # Strip quotes that might be passed
        v = v.strip().strip('"').strip("'")
        if not validate_quartz_cron(v):
            raise ValueError(
                "Invalid Quartz cron expression. Must have 6-7 fields "
                "(seconds minutes hours day-of-month month day-of-week [year]). "
                "Example: '0 0 12 * * ?' for daily at noon."
            )
        return v


# =============================================================================
# LIST SCHEDULES ENDPOINTS
# =============================================================================


@ROUTER_DBRX_SCHEDULE.get(
    "/schedules",
    responses={
        status.HTTP_200_OK: {
            "description": "List of all schedules (auto-paginated)",
            "content": {
                "application/json": {
                    "example": {
                        "total": 2,
                        "schedules": [
                            {"job_id": "123", "job_name": "daily-etl"},
                            {"job_id": "456", "job_name": "hourly-sync"},
                        ],
                    }
                }
            },
        },
    },
)
async def list_schedules_all(
    request: Request,
    response: Response,
    workspace_url: str = Depends(get_workspace_url),
    pipeline_name_search_string: Optional[str] = Query(
        default=None, description="Optional search string to filter pipelines by name"
    ),
) -> dict:
    """
    List all schedules across all pipelines.

    The SDK auto-paginates through the Databricks Jobs API internally, so all
    matching schedules are returned in a single response regardless of workspace size.

    Args:
        pipeline_name_search_string: Optional search string to filter pipelines by name

    Returns:
        Complete list of all schedules
    """
    logger.info(
        "Listing all schedules",
        pipeline_name_search_string=pipeline_name_search_string,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    pipeline_ids = None
    if pipeline_name_search_string:
        pipelines = list_pipelines_with_search_sdk(
            dltshr_workspace_url=workspace_url,
            filter_expr=pipeline_name_search_string,
        )
        if pipelines:
            pipeline_ids = [p.pipeline_id for p in pipelines if p.pipeline_id]
        else:
            return {
                "total": 0,
                "schedules": [],
            }

    all_schedules = list_schedules_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_ids=pipeline_ids,
    )

    logger.info(
        "Completed fetching all schedules",
        total_schedules=len(all_schedules),
    )

    return {
        "total": len(all_schedules),
        "schedules": all_schedules,
    }


@ROUTER_DBRX_SCHEDULE.get(
    "/schedules/pipeline/{pipeline_name}",
    responses={
        status.HTTP_200_OK: {
            "description": "List of schedules for the pipeline (auto-paginated)",
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {"application/json": {"example": {"detail": "Pipeline not found: my-pipeline"}}},
        },
    },
)
async def list_schedules_for_pipeline(
    request: Request,
    response: Response,
    pipeline_name: str,
    workspace_url: str = Depends(get_workspace_url),
) -> dict:
    """
    List all schedules for a specific pipeline.

    The SDK auto-paginates through the Databricks Jobs API internally, so all
    matching schedules are returned in a single response.

    Args:
        pipeline_name: Name of the pipeline

    Returns:
        Complete list of all schedules for the pipeline
    """
    logger.info(
        "Listing schedules for pipeline",
        pipeline_name=pipeline_name,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    pipeline = get_pipeline_by_name_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_name=pipeline_name,
    )
    if not pipeline:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found: {pipeline_name}",
        )

    pipeline_id = pipeline.pipeline_id

    all_schedules = list_schedules_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_ids=[pipeline_id],
    )

    logger.info(
        "Completed fetching all schedules for pipeline",
        pipeline_name=pipeline_name,
        total_schedules=len(all_schedules),
    )

    return {
        "pipeline_name": pipeline_name,
        "pipeline_id": pipeline_id,
        "total": len(all_schedules),
        "schedules": all_schedules,
    }


# =============================================================================
# CREATE SCHEDULE ENDPOINT
# =============================================================================


@ROUTER_DBRX_SCHEDULE.post(
    "/pipelines/{pipeline_name}/schedules",
    responses={
        status.HTTP_201_CREATED: {
            "description": "Schedule created successfully",
            "content": {"application/json": {"example": {"message": "Schedule created successfully"}}},
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {"application/json": {"example": {"detail": "Pipeline not found: my-pipeline"}}},
        },
        status.HTTP_409_CONFLICT: {
            "description": "Schedule already exists or job name conflict",
            "content": {"application/json": {"example": {"detail": "Schedule already exists: my-scheduled-job"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Failed to create schedule",
            "content": {"application/json": {"example": {"detail": "Failed to create schedule"}}},
        },
    },
)
async def create_schedule_for_pipeline(
    request: Request,
    response: Response,
    pipeline_name: str,
    schedule_request: CreateScheduleRequest,
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Create a scheduled job for a pipeline.

    Args:
        pipeline_name: Name of the pipeline
        schedule_request: Schedule configuration including job name, cron expression, timezone, etc.

    Returns:
        Success message with job details
    """
    logger.info(
        "Creating schedule for pipeline",
        pipeline_name=pipeline_name,
        job_name=schedule_request.job_name,
        cron_expression=schedule_request.cron_expression,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Check if pipeline exists
    pipeline = get_pipeline_by_name_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_name=pipeline_name,
    )
    if not pipeline:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found: {pipeline_name}",
        )

    pipeline_id = pipeline.pipeline_id

    # Check if a schedule with the same cron expression already exists for this pipeline
    existing_schedules = list_schedules_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_ids=[pipeline_id],
    )

    # Clean the cron expression for comparison
    cron_clean = schedule_request.cron_expression.strip().strip('"').strip("'")

    for schedule in existing_schedules:
        if schedule.get("cron_schedule", {}).get("cron_expression") == cron_clean:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"A schedule with cron expression '{cron_clean}' already exists for pipeline '{pipeline_name}'",
            )

    # Create the schedule
    result = create_schedule_for_pipeline_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_id=pipeline_id,
        job_name=schedule_request.job_name,
        cron_expression=cron_clean,
        time_zone=schedule_request.time_zone,
        paused=schedule_request.paused,
        email_notifications=schedule_request.email_notifications,
        tags=schedule_request.tags,
    )

    # Handle result (SDK returns string messages)
    if isinstance(result, str):
        if "already exists" in result.lower():
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=result,
            )
        if "error" in result.lower():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )

    # Log schedule to workflow DB for API-created pipelines (best-effort)
    if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            schedules_after = list_schedules_sdk(
                dltshr_workspace_url=workspace_url,
                pipeline_ids=[pipeline_id],
            )
            job_id = None
            for s in schedules_after:
                if s.get("job_name") == schedule_request.job_name:
                    job_id = str(s.get("job_id", ""))
                    break
            if job_id:
                from dbrx_api.workflow.db.repository_pipeline import PipelineRepository

                repo = PipelineRepository(request.app.state.domain_db_pool.pool)
                await repo.update_schedule_from_api(
                    pipeline_name=pipeline_name,
                    databricks_job_id=job_id,
                    cron_expression=cron_clean,
                    timezone_str=schedule_request.time_zone,
                    created_by="api",
                )
                logger.info(
                    "Logged schedule to workflow DB", pipeline_name=pipeline_name, job_name=schedule_request.job_name
                )
        except Exception as db_err:
            logger.warning(
                "Failed to log schedule to workflow DB (Databricks create succeeded)",
                pipeline_name=pipeline_name,
                job_name=schedule_request.job_name,
                error=str(db_err),
            )

    return JSONResponse(
        status_code=status.HTTP_201_CREATED,
        content={
            "message": "Schedule created successfully",
            "pipeline_name": pipeline_name,
            "pipeline_id": pipeline_id,
            "job_name": schedule_request.job_name,
            "cron_expression": cron_clean,
            "time_zone": schedule_request.time_zone,
            "paused": schedule_request.paused,
        },
    )


# =============================================================================
# UPDATE SCHEDULE ENDPOINTS
# =============================================================================


@ROUTER_DBRX_SCHEDULE.patch(
    "/pipelines/{pipeline_name}/schedules/{job_name}/cron",
    responses={
        status.HTTP_200_OK: {
            "description": "Cron expression updated successfully",
            "content": {"application/json": {"example": {"message": "Cron expression updated successfully"}}},
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline or schedule not found",
            "content": {"application/json": {"example": {"detail": "Schedule not found: my-job"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Failed to update cron expression",
            "content": {"application/json": {"example": {"detail": "Failed to update cron expression"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied",
            "content": {"application/json": {"example": {"detail": "Permission denied: User is not the owner"}}},
        },
        status.HTTP_409_CONFLICT: {
            "description": "Schedule already has this cron expression",
            "content": {
                "application/json": {"example": {"detail": "Schedule already has cron expression: 0 0 12 * * ?"}}
            },
        },
    },
)
async def update_cron_expression_for_schedule(
    request: Request,
    response: Response,
    pipeline_name: str,
    job_name: str,
    cron_expression: str = Query(..., description="New Quartz cron expression"),
    workspace_url: str = Depends(get_workspace_url),
) -> dict:
    """
    Update the cron expression for a scheduled job.

    Args:
        pipeline_name: Name of the pipeline
        job_name: Name of the scheduled job to update
        cron_expression: New Quartz cron expression (6 fields: sec min hour day-of-month month day-of-week)

    Returns:
        Success message with updated schedule details
    """
    logger.info(
        "Updating cron expression for schedule",
        pipeline_name=pipeline_name,
        job_name=job_name,
        cron_expression=cron_expression,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Clean the cron expression
    cron_expression = cron_expression.strip().strip('"').strip("'")

    # Validate cron expression
    if not validate_quartz_cron(cron_expression):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid Quartz cron expression: {cron_expression}",
        )

    # Check if pipeline exists
    pipeline = get_pipeline_by_name_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_name=pipeline_name,
    )
    if not pipeline:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found: {pipeline_name}",
        )

    pipeline_id = pipeline.pipeline_id

    # Find the schedule/job by name
    schedules = list_schedules_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_ids=[pipeline_id],
    )

    job_id = None
    existing_cron = None
    for schedule in schedules:
        if schedule.get("job_name") == job_name:
            job_id = schedule.get("job_id")
            # Get existing cron expression from schedule
            cron_schedule = schedule.get("cron_schedule", {})
            existing_cron = cron_schedule.get("cron_expression") if cron_schedule else None
            break

    if not job_id:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Schedule not found: {job_name} for pipeline {pipeline_name}",
        )

    # Check if the new cron expression is the same as the existing one
    if existing_cron and existing_cron == cron_expression:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Schedule '{job_name}' already has cron expression: {cron_expression}",
        )

    # Update the cron expression
    result = update_cron_expression_for_schedule_sdk(
        dltshr_workspace_url=workspace_url,
        job_id=job_id,
        cron_expression=cron_expression,
    )

    # Handle result
    if isinstance(result, str):
        if "permission denied" in result.lower():
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=result,
            )
        if "error" in result.lower():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )

    # Log schedule update to workflow DB for API-created pipelines (best-effort)
    if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            from dbrx_api.workflow.db.repository_pipeline import PipelineRepository

            repo = PipelineRepository(request.app.state.domain_db_pool.pool)
            await repo.update_schedule_from_api(
                pipeline_name=pipeline_name,
                databricks_job_id=str(job_id),
                cron_expression=cron_expression,
                created_by="api",
            )
            logger.info(
                "Logged schedule cron update to workflow DB",
                pipeline_name=pipeline_name,
                job_name=job_name,
            )
        except Exception as db_err:
            logger.warning(
                "Failed to log schedule update to workflow DB (Databricks update succeeded)",
                pipeline_name=pipeline_name,
                job_name=job_name,
                error=str(db_err),
            )

    return {
        "message": "Cron expression updated successfully",
        "pipeline_name": pipeline_name,
        "job_name": job_name,
        "job_id": job_id,
        "cron_expression": cron_expression,
    }


@ROUTER_DBRX_SCHEDULE.patch(
    "/pipelines/{pipeline_name}/schedules/{job_name}/timezone",
    responses={
        status.HTTP_200_OK: {
            "description": "Timezone updated successfully",
            "content": {"application/json": {"example": {"message": "Timezone updated successfully"}}},
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline or schedule not found",
            "content": {"application/json": {"example": {"detail": "Schedule not found: my-job"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Failed to update timezone",
            "content": {"application/json": {"example": {"detail": "Failed to update timezone"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied",
            "content": {"application/json": {"example": {"detail": "Permission denied: User is not the owner"}}},
        },
        status.HTTP_409_CONFLICT: {
            "description": "Schedule already has this timezone",
            "content": {"application/json": {"example": {"detail": "Schedule already has timezone: UTC"}}},
        },
    },
)
async def update_timezone_for_schedule(
    request: Request,
    response: Response,
    pipeline_name: str,
    job_name: str,
    time_zone: str = Query(default="UTC", description="New timezone (e.g., 'America/New_York', 'UTC')"),
    workspace_url: str = Depends(get_workspace_url),
) -> dict:
    """
    Update the timezone for a scheduled job.

    Args:
        pipeline_name: Name of the pipeline
        job_name: Name of the scheduled job to update
        time_zone: New timezone for the schedule (default: "UTC")

    Returns:
        Success message with updated schedule details
    """
    logger.info(
        "Updating timezone for schedule",
        pipeline_name=pipeline_name,
        job_name=job_name,
        time_zone=time_zone,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Check if pipeline exists
    pipeline = get_pipeline_by_name_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_name=pipeline_name,
    )
    if not pipeline:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found: {pipeline_name}",
        )

    pipeline_id = pipeline.pipeline_id

    # Find the schedule/job by name
    schedules = list_schedules_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_ids=[pipeline_id],
    )

    job_id = None
    existing_timezone = None
    for schedule in schedules:
        if schedule.get("job_name") == job_name:
            job_id = schedule.get("job_id")
            # Get existing timezone from schedule (field is "timezone" in SDK response)
            cron_schedule = schedule.get("cron_schedule", {})
            existing_timezone = cron_schedule.get("timezone") if cron_schedule else None
            break

    if not job_id:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Schedule not found: {job_name} for pipeline {pipeline_name}",
        )

    # Check if the new timezone is the same as the existing one
    if existing_timezone and existing_timezone == time_zone:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Schedule '{job_name}' already has timezone: {time_zone}",
        )

    # Update the timezone
    result = update_timezone_for_schedule_sdk(
        dltshr_workspace_url=workspace_url,
        job_id=job_id,
        time_zone=time_zone,
    )

    # Handle result
    if isinstance(result, str):
        if "permission denied" in result.lower():
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=result,
            )
        if "error" in result.lower():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )

    # Log schedule update to workflow DB for API-created pipelines (best-effort)
    if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            from dbrx_api.workflow.db.repository_pipeline import PipelineRepository

            repo = PipelineRepository(request.app.state.domain_db_pool.pool)
            await repo.update_schedule_from_api(
                pipeline_name=pipeline_name,
                databricks_job_id=str(job_id),
                timezone_str=time_zone,
                created_by="api",
            )
            logger.info(
                "Logged schedule timezone update to workflow DB",
                pipeline_name=pipeline_name,
                job_name=job_name,
            )
        except Exception as db_err:
            logger.warning(
                "Failed to log schedule update to workflow DB (Databricks update succeeded)",
                pipeline_name=pipeline_name,
                job_name=job_name,
                error=str(db_err),
            )

    return {
        "message": "Timezone updated successfully",
        "pipeline_name": pipeline_name,
        "job_name": job_name,
        "job_id": job_id,
        "time_zone": time_zone,
    }


# =============================================================================
# DELETE SCHEDULE ENDPOINTS
# =============================================================================


@ROUTER_DBRX_SCHEDULE.delete(
    "/pipelines/{pipeline_name}/schedules/{job_name}",
    responses={
        status.HTTP_200_OK: {
            "description": "Schedule deleted successfully",
            "content": {"application/json": {"example": {"message": "Schedule deleted successfully"}}},
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline or schedule not found",
            "content": {"application/json": {"example": {"detail": "Schedule not found: my-job"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied",
            "content": {"application/json": {"example": {"detail": "Permission denied: User is not the owner"}}},
        },
    },
)
async def delete_schedule_by_job_name(
    request: Request,
    response: Response,
    pipeline_name: str,
    job_name: str,
    workspace_url: str = Depends(get_workspace_url),
) -> dict:
    """
    Delete a specific schedule for a pipeline by job name.

    Args:
        pipeline_name: Name of the pipeline
        job_name: Name of the scheduled job to delete

    Returns:
        Success message confirming deletion
    """
    logger.info(
        "Deleting schedule for pipeline",
        pipeline_name=pipeline_name,
        job_name=job_name,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Check if pipeline exists
    pipeline = get_pipeline_by_name_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_name=pipeline_name,
    )
    if not pipeline:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found: {pipeline_name}",
        )

    pipeline_id = pipeline.pipeline_id

    # Find the schedule/job by name and validate it's associated with this pipeline
    schedules = list_schedules_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_ids=[pipeline_id],
    )

    job_id = None
    for schedule in schedules:
        if schedule.get("job_name") == job_name:
            job_id = schedule.get("job_id")
            break

    if not job_id:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Schedule '{job_name}' is not associated with pipeline '{pipeline_name}'",
        )

    # Delete the schedule
    result = delete_schedule_for_pipeline_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_id=pipeline_id,
        job_name=job_name,
    )

    # Handle result
    if isinstance(result, str):
        if "not found" in result.lower():
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=result,
            )
        if "permission denied" in result.lower():
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=result,
            )

    if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            from dbrx_api.workflow.db.repository_pipeline import PipelineRepository

            repo = PipelineRepository(request.app.state.domain_db_pool.pool)
            await repo.update_schedule_from_api(
                pipeline_name=pipeline_name,
                databricks_job_id="",
                cron_expression="",
                timezone_str="UTC",
                created_by="api",
            )
            logger.info(
                "Cleared schedule in workflow DB after deletion",
                pipeline_name=pipeline_name,
                job_name=job_name,
            )
        except Exception as db_err:
            logger.warning(
                "Failed to clear schedule in workflow DB (Databricks delete succeeded)",
                pipeline_name=pipeline_name,
                job_name=job_name,
                error=str(db_err),
            )

    return {
        "message": f"Schedule '{job_name}' deleted successfully",
        "pipeline_name": pipeline_name,
        "pipeline_id": pipeline_id,
        "job_name": job_name,
    }


@ROUTER_DBRX_SCHEDULE.delete(
    "/pipelines/{pipeline_name}/schedules",
    responses={
        status.HTTP_200_OK: {
            "description": "All schedules deleted successfully",
            "content": {"application/json": {"example": {"message": "Deleted 3 schedule(s)"}}},
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {"application/json": {"example": {"detail": "Pipeline not found: my-pipeline"}}},
        },
    },
)
async def delete_all_schedules_for_pipeline(
    request: Request,
    response: Response,
    pipeline_name: str,
    workspace_url: str = Depends(get_workspace_url),
) -> dict:
    """
    Delete all schedules for a pipeline.

    Args:
        pipeline_name: Name of the pipeline

    Returns:
        Success message with count of deleted schedules
    """
    logger.info(
        "Deleting all schedules for pipeline",
        pipeline_name=pipeline_name,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Check if pipeline exists
    pipeline = get_pipeline_by_name_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_name=pipeline_name,
    )
    if not pipeline:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found: {pipeline_name}",
        )

    pipeline_id = pipeline.pipeline_id

    # Delete all schedules (passing None for job_name deletes all)
    result = delete_schedule_for_pipeline_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_id=pipeline_id,
        job_name=None,
    )

    if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            from dbrx_api.workflow.db.repository_pipeline import PipelineRepository

            repo = PipelineRepository(request.app.state.domain_db_pool.pool)
            await repo.update_schedule_from_api(
                pipeline_name=pipeline_name,
                databricks_job_id="",
                cron_expression="",
                timezone_str="UTC",
                created_by="api",
            )
            logger.info(
                "Cleared all schedules in workflow DB after deletion",
                pipeline_name=pipeline_name,
            )
        except Exception as db_err:
            logger.warning(
                "Failed to clear schedules in workflow DB (Databricks delete succeeded)",
                pipeline_name=pipeline_name,
                error=str(db_err),
            )

    return {
        "message": result if isinstance(result, str) else "Schedules deleted successfully",
        "pipeline_name": pipeline_name,
        "pipeline_id": pipeline_id,
    }


# =============================================================================
# SCHEDULE NOTIFICATION ENDPOINTS (Add / Remove)
# =============================================================================


@ROUTER_DBRX_SCHEDULE.put(
    "/pipelines/{pipeline_name}/schedules/{job_name}/notifications",
    summary="Add Schedule Notifications",
    responses={
        status.HTTP_200_OK: {
            "description": "Notifications added successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Notifications added successfully",
                        "pipeline_name": "my-pipeline",
                        "job_id": 123456789,
                        "job_name": "my-pipeline-schedule",
                        "on_start": ["user@example.com"],
                        "on_success": [],
                        "on_failure": ["user@example.com", "data-engineering-team"],
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline or schedule not found",
            "content": {
                "application/json": {"example": {"detail": "Schedule not found: my-schedule for pipeline my-pipeline"}}
            },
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
async def add_schedule_notifications_route(
    request: Request,
    response: Response,
    add_request: AddJobNotificationsRequest,
    pipeline_name: str = Path(..., min_length=1, description="Name of the pipeline"),
    job_name: str = Path(..., min_length=1, description="Name of the scheduled job"),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Append email / AD group notifications to a pipeline schedule.

    Adds the provided recipients to the specified event-type lists.
    Duplicates are silently skipped — existing recipients and their current
    event-type subscriptions are **never** removed. Use the DELETE endpoint
    to remove recipients explicitly.

    **Default event types:** ``failure``, ``start``

    **Validations performed:**
    1. Pipeline exists in the workspace
    2. Schedule (job) exists for the pipeline
    3. AD group recipients exist in the workspace (emails accepted without lookup)

    **Request body:**
    - `email_notifications` — list of email addresses and/or AD group names to add
    - `email_notification_type` — list of event types: `success`, `start`,
      `failure` (default: `["failure", "start"]`)
    """
    logger.info(
        "Adding notifications to pipeline schedule",
        pipeline_name=pipeline_name,
        job_name=job_name,
        recipients=add_request.email_notifications,
        types=add_request.email_notification_type,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    pipeline = get_pipeline_by_name_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_name=pipeline_name,
    )
    if not pipeline:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found: {pipeline_name}",
        )

    pipeline_id = pipeline.pipeline_id

    schedules = list_schedules_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_ids=[pipeline_id],
    )

    job_id = None
    for schedule in schedules:
        if schedule.get("job_name") == job_name:
            job_id = schedule.get("job_id")
            break

    if not job_id:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Schedule not found: {job_name} for pipeline {pipeline_name}",
        )

    result = add_schedule_notifications_sdk(
        dltshr_workspace_url=workspace_url,
        job_id=str(job_id),
        email_notifications=add_request.email_notifications,
        email_notification_type=add_request.email_notification_type,
    )

    if isinstance(result, str):
        if "not found" in result.lower():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=result)

    logger.info(
        "Schedule notifications added successfully",
        pipeline_name=pipeline_name,
        job_name=job_name,
        job_id=result.get("job_id"),
    )
    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "message": "Notifications added successfully",
            "pipeline_name": pipeline_name,
            "job_id": result.get("job_id"),
            "job_name": result.get("job_name"),
            "on_start": result.get("on_start", []),
            "on_success": result.get("on_success", []),
            "on_failure": result.get("on_failure", []),
        },
    )


@ROUTER_DBRX_SCHEDULE.delete(
    "/pipelines/{pipeline_name}/schedules/{job_name}/notifications",
    summary="Remove Schedule Notifications",
    responses={
        status.HTTP_200_OK: {
            "description": "Notifications removed successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Notifications removed successfully",
                        "pipeline_name": "my-pipeline",
                        "job_id": 123456789,
                        "job_name": "my-pipeline-schedule",
                        "on_start": [],
                        "on_success": [],
                        "on_failure": [],
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline or schedule not found",
            "content": {
                "application/json": {"example": {"detail": "Schedule not found: my-schedule for pipeline my-pipeline"}}
            },
        },
    },
)
async def remove_schedule_notifications_route(
    request: Request,
    response: Response,
    remove_request: RemoveJobNotificationsRequest,
    pipeline_name: str = Path(..., min_length=1, description="Name of the pipeline"),
    job_name: str = Path(..., min_length=1, description="Name of the scheduled job"),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Remove email / AD group notifications from a pipeline schedule.

    When ``email_notification_type`` is provided, the recipients are removed
    only from the specified event-type lists. When omitted, the recipients
    are removed from **all** event-type lists (on_start, on_success,
    on_failure). Matching is case-insensitive; recipients not currently
    configured are silently skipped.

    **Validations performed:**
    1. Pipeline exists in the workspace
    2. Schedule (job) exists for the pipeline

    **Request body:**
    - `email_notifications` — list of email addresses and/or AD group names to remove
    - `email_notification_type` *(optional)* — list of event types to remove from:
      `success`, `start`, `failure`. Omit to remove from all types.
    """
    logger.info(
        "Removing notifications from pipeline schedule",
        pipeline_name=pipeline_name,
        job_name=job_name,
        recipients=remove_request.email_notifications,
        types=remove_request.email_notification_type,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    pipeline = get_pipeline_by_name_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_name=pipeline_name,
    )
    if not pipeline:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found: {pipeline_name}",
        )

    pipeline_id = pipeline.pipeline_id

    schedules = list_schedules_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_ids=[pipeline_id],
    )

    job_id = None
    for schedule in schedules:
        if schedule.get("job_name") == job_name:
            job_id = schedule.get("job_id")
            break

    if not job_id:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Schedule not found: {job_name} for pipeline {pipeline_name}",
        )

    result = remove_schedule_notifications_sdk(
        dltshr_workspace_url=workspace_url,
        job_id=str(job_id),
        email_notifications=remove_request.email_notifications,
        email_notification_type=remove_request.email_notification_type,
    )

    if isinstance(result, str):
        if "not found" in result.lower():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=result)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=result)

    logger.info(
        "Schedule notifications removed successfully",
        pipeline_name=pipeline_name,
        job_name=job_name,
        job_id=result.get("job_id"),
    )
    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "message": "Notifications removed successfully",
            "pipeline_name": pipeline_name,
            "job_id": result.get("job_id"),
            "job_name": result.get("job_name"),
            "on_start": result.get("on_start", []),
            "on_success": result.get("on_success", []),
            "on_failure": result.get("on_failure", []),
        },
    )


# =============================================================================
# PAUSE / UNPAUSE SCHEDULE ENDPOINT
# =============================================================================


@ROUTER_DBRX_SCHEDULE.patch(
    "/pipelines/{pipeline_name}/schedules/{job_name}/pause",
    summary="Pause / Unpause Pipeline Schedule",
    responses={
        status.HTTP_200_OK: {
            "description": "Schedule paused/unpaused successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Schedule paused successfully",
                        "pipeline_name": "my-pipeline",
                        "job_id": 123456789,
                        "job_name": "my-pipeline-schedule",
                        "paused": True,
                        "cron_expression": "0 0 12 * * ?",
                        "timezone": "UTC",
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline or schedule not found",
            "content": {
                "application/json": {"example": {"detail": "Schedule not found: my-schedule for pipeline my-pipeline"}}
            },
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Schedule has no cron expression",
            "content": {
                "application/json": {
                    "example": {"detail": "Schedule 'my-schedule' does not have a cron schedule to pause/unpause"}
                }
            },
        },
        status.HTTP_409_CONFLICT: {
            "description": "Schedule is already in the requested state",
            "content": {"application/json": {"example": {"detail": "Schedule is already paused"}}},
        },
    },
)
async def pause_or_unpause_pipeline_schedule(
    request: Request,
    response: Response,
    pause_request: PauseJobScheduleRequest,
    pipeline_name: str = Path(..., min_length=1, description="Name of the pipeline"),
    job_name: str = Path(..., min_length=1, description="Name of the scheduled job"),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Pause or unpause a pipeline schedule.

    Only pipeline schedules can be updated through this endpoint.
    Non-pipeline jobs should use the Jobs API.

    **Validations performed:**
    1. Pipeline exists in the workspace
    2. Schedule (job) exists for the pipeline
    3. Schedule has an existing cron expression

    **Request body:**
    - `paused` — ``true`` to pause, ``false`` to unpause (default: ``true``)
    """
    paused = pause_request.paused

    logger.info(
        "Pausing/unpausing pipeline schedule",
        pipeline_name=pipeline_name,
        job_name=job_name,
        paused=paused,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    pipeline = get_pipeline_by_name_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_name=pipeline_name,
    )
    if not pipeline:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pipeline not found: {pipeline_name}",
        )

    pipeline_id = pipeline.pipeline_id

    schedules = list_schedules_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_ids=[pipeline_id],
    )

    job_id = None
    for schedule in schedules:
        if schedule.get("job_name") == job_name:
            job_id = schedule.get("job_id")
            break

    if not job_id:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Schedule not found: {job_name} for pipeline {pipeline_name}",
        )

    result = pause_schedule_sdk(
        dltshr_workspace_url=workspace_url,
        job_id=str(job_id),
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
    logger.info(
        f"Pipeline schedule {status_word}",
        pipeline_name=pipeline_name,
        job_name=job_name,
        job_id=result.get("job_id"),
    )
    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "message": f"Schedule {status_word} successfully",
            "pipeline_name": pipeline_name,
            "job_id": result.get("job_id"),
            "job_name": result.get("job_name"),
            "paused": result.get("paused"),
            "cron_expression": result.get("cron_expression"),
            "timezone": result.get("timezone"),
        },
    )
