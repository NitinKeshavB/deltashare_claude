"""Databricks DLT pipeline update metrics and related job run metrics."""

from typing import Optional

from dbrx_api.dependencies import get_workspace_url
from dbrx_api.jobs.dbrx_pipelines import get_pipeline_by_name as get_pipeline_by_name_sdk
from dbrx_api.metrics.pipeline_metrics import get_job_run_metrics as get_job_run_metrics_sdk
from dbrx_api.metrics.pipeline_metrics import get_pipeline_metrics as get_pipeline_metrics_sdk
from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Query
from fastapi import Request
from fastapi import Response
from fastapi import status
from loguru import logger

ROUTER_DBRX_METRICS = APIRouter(tags=["Metrics"])


@ROUTER_DBRX_METRICS.get(
    "/pipelines/{pipeline_name}/metrics",
    summary="List DLT pipeline update runs",
    description=(
        "Returns pipeline update runs (all statuses) with timing and table metrics when available. "
        "Optional start_timestamp filters to runs on or after that instant (ISO-8601)."
    ),
    responses={
        status.HTTP_200_OK: {
            "description": "Runs returned",
            "content": {
                "application/json": {
                    "example": {
                        "pipeline_name": "my-pipeline",
                        "pipeline_id": "abc-123-pipeline-id",
                        "total_runs": 1,
                        "runs": [
                            {
                                "pipeline_id": "abc-123-pipeline-id",
                                "pipeline_name": "my-pipeline",
                                "pipeline_state": "RUNNING",
                                "catalog": "main",
                                "target_schema": "dbx_schema",
                                "update_id": "12345",
                                "run_status": "COMPLETED",
                                "is_full_refresh": False,
                                "triggered_by": "user@example.com",
                                "start_time": "2026-01-23T10:30:00+00:00",
                                "end_time": "2026-01-23T10:45:00+00:00",
                                "duration_seconds": 900.0,
                                "creation_time": "2026-01-23T10:29:55+00:00",
                                "tables": [],
                                "total_rows_output": 0,
                                "total_rows_upserted": 0,
                                "total_rows_deleted": 0,
                                "total_rows_failed": 0,
                            }
                        ],
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline missing or no runs",
            "content": {
                "application/json": {
                    "examples": {
                        "missing": {"value": {"detail": "Pipeline not found: my-pipeline"}},
                        "no_runs": {"value": {"detail": "No pipeline runs found for pipeline abc"}},
                    }
                }
            },
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Bad filter or SDK error string",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "Invalid timestamp format. Expected ISO format (e.g., '2026-01-23T10:30:00Z')"
                    }
                }
            },
        },
        status.HTTP_401_UNAUTHORIZED: {
            "description": "Databricks auth failed",
            "content": {"application/json": {"example": {"detail": "Authentication failed"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Insufficient permission",
            "content": {"application/json": {"example": {"detail": "Permission denied for pipeline abc"}}},
        },
    },
)
async def get_pipeline_run_metrics(
    request: Request,
    response: Response,
    pipeline_name: str,
    workspace_url: str = Depends(get_workspace_url),
    start_timestamp: Optional[str] = Query(
        default=None,
        description="ISO-8601 lower bound; if omitted, all runs are returned.",
        examples=["2026-01-23T10:30:00Z", "2026-01-23T10:30:00+00:00"],
    ),
) -> dict:
    """Retrieve DLT pipeline update run metrics.

    Returns pipeline_name, pipeline_id, total_runs, and a runs list
    with timing, status, and per-table row counts for each update.

    Query parameters:
        start_timestamp: Optional ISO-8601 lower bound to filter runs.
    """
    logger.info(
        "Extracting pipeline run metrics",
        pipeline_name=pipeline_name,
        start_timestamp=start_timestamp,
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

    result = get_pipeline_metrics_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_id=pipeline_id,
        start_timestamp=start_timestamp,
    )

    if isinstance(result, str):
        result_lower = result.lower()

        if "invalid timestamp" in result_lower:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )

        if "pipeline not found" in result_lower:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=result,
            )

        if "no pipeline runs found" in result_lower:
            logger.info(
                "No pipeline runs found",
                pipeline_name=pipeline_name,
                pipeline_id=pipeline_id,
                start_timestamp=start_timestamp,
            )
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=result,
            )

        if "permission denied" in result_lower:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=result,
            )

        if "authentication failed" in result_lower:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail=result,
            )

        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=result,
        )

    logger.info(
        "Successfully extracted pipeline run metrics",
        pipeline_name=pipeline_name,
        pipeline_id=pipeline_id,
        total_runs=len(result),
    )

    return {
        "pipeline_name": pipeline_name,
        "pipeline_id": pipeline_id,
        "total_runs": len(result),
        "runs": result,
    }


@ROUTER_DBRX_METRICS.get(
    "/pipelines/{pipeline_name}/job-runs/metrics",
    summary="List job runs that trigger a pipeline",
    description=(
        "Finds jobs whose tasks include this pipeline, then returns job runs with schedule and result_state. "
        "Optional start_timestamp filters runs on or after that instant."
    ),
    responses={
        status.HTTP_200_OK: {
            "description": "Job runs returned",
            "content": {
                "application/json": {
                    "example": {
                        "pipeline_name": "my-pipeline",
                        "pipeline_id": "abc-123-pipeline-id",
                        "total_runs": 1,
                        "runs": [
                            {
                                "job_name": "my-scheduled-job",
                                "pipeline_name": "my-pipeline",
                                "pipeline_id": "abc-123-pipeline-id",
                                "job_id": 12345,
                                "run_id": 67890,
                                "run_by": "USER:user@example.com",
                                "start_time": "2026-01-23T10:30:00+00:00",
                                "end_time": "2026-01-23T10:45:00+00:00",
                                "duration_seconds": 900.0,
                                "job_schedule": "Cron: 0 0 12 * * ?",
                                "run_status": "TERMINATED",
                                "result_state": "SUCCESS",
                                "error_message": None,
                            }
                        ],
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline, jobs, or runs not found",
            "content": {
                "application/json": {
                    "examples": {
                        "no_jobs": {"value": {"detail": "No jobs found for this pipeline"}},
                        "no_runs": {"value": {"detail": "No job runs found for pipeline"}},
                    }
                }
            },
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Invalid timestamp or SDK error",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "Invalid timestamp format. Expected ISO format (e.g., '2026-01-23T10:30:00Z')"
                    }
                }
            },
        },
        status.HTTP_401_UNAUTHORIZED: {
            "description": "Databricks auth failed",
            "content": {"application/json": {"example": {"detail": "Authentication failed"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Insufficient permission",
            "content": {"application/json": {"example": {"detail": "Permission denied"}}},
        },
    },
)
async def get_job_run_metrics(
    request: Request,
    response: Response,
    pipeline_name: str,
    workspace_url: str = Depends(get_workspace_url),
    start_timestamp: Optional[str] = Query(
        default=None,
        description="ISO-8601 lower bound; if omitted, all matching job runs are returned.",
        examples=["2026-01-23T10:30:00Z", "2026-01-23T10:30:00+00:00"],
    ),
) -> dict:
    """Retrieve job trigger run metrics for a DLT pipeline.

    Returns pipeline_name, pipeline_id, total_runs, and a runs list
    with schedule info, result state, and duration for each job run
    that includes this pipeline as a task.

    Query parameters:
        start_timestamp: Optional ISO-8601 lower bound to filter runs.
    """
    logger.info(
        "Extracting job run metrics",
        pipeline_name=pipeline_name,
        start_timestamp=start_timestamp,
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

    result = get_job_run_metrics_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_id=pipeline_id,
        start_timestamp=start_timestamp,
    )

    if isinstance(result, str):
        result_lower = result.lower()

        if "invalid timestamp" in result_lower:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )

        if "pipeline not found" in result_lower:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=result,
            )

        if "no jobs found" in result_lower:
            logger.info(
                "No jobs found for pipeline",
                pipeline_name=pipeline_name,
                pipeline_id=pipeline_id,
            )
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=result,
            )

        if "no job runs found" in result_lower:
            logger.info(
                "No job runs found",
                pipeline_name=pipeline_name,
                pipeline_id=pipeline_id,
                start_timestamp=start_timestamp,
            )
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=result,
            )

        if "failed to fetch jobs" in result_lower:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )

        if "permission denied" in result_lower:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=result,
            )

        if "authentication failed" in result_lower:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail=result,
            )

        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=result,
        )

    logger.info(
        "Successfully extracted job run metrics",
        pipeline_name=pipeline_name,
        pipeline_id=pipeline_id,
        total_runs=len(result),
    )

    return {
        "pipeline_name": pipeline_name,
        "pipeline_id": pipeline_id,
        "total_runs": len(result),
        "runs": result,
    }
