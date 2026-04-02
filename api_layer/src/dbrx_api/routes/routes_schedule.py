"""Schedule API routes for managing Databricks pipeline schedules."""

import re
from datetime import datetime
from datetime import timezone
from typing import Any
from typing import Dict
from typing import List
from typing import Literal
from typing import Optional

from databricks.sdk import WorkspaceClient
from dbrx_api.dbrx_auth.token_gen import get_auth_token
from dbrx_api.dependencies import get_workspace_url
from dbrx_api.jobs.dbrx_pipelines import get_pipeline_by_name as get_pipeline_by_name_sdk
from dbrx_api.jobs.dbrx_pipelines import list_pipelines_with_search_criteria as list_pipelines_with_search_sdk
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_notifications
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
from dbrx_api.workflow.db.pipeline_notification_structured import pipeline_notifications_from_get_spec
from dbrx_api.workflow.db.pipeline_notification_structured import schedule_request_notifications_structured
from dbrx_api.workflow.db.pipeline_notification_structured import union_notification_structured
from dbrx_api.workflow.db.repository_pipeline import PipelineRepository
from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Path
from fastapi import Query
from fastapi import Request
from fastapi import Response
from fastapi import status
from fastapi.responses import JSONResponse
from loguru import logger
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


_DETAIL_SHARE_PACK_SCHEDULE_CREATE = (
    "This pipeline is managed by a share pack. Create schedules by uploading an "
    "updated share pack YAML via the workflow API, not via this endpoint."
)
_DETAIL_SHARE_PACK_SCHEDULE_NOTIFICATIONS = (
    "This pipeline is managed by a share pack. Change schedule notifications by uploading an "
    "updated share pack YAML via the workflow API, not via this endpoint."
)


async def _require_not_share_pack_schedule_api(
    request: Request,
    pipeline_name: str,
    workspace_url: str,
    *,
    operation: Literal["create", "notifications"],
) -> None:
    """Raise 409 when workflow DB classifies pipeline as share-pack managed."""
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return
    pool = request.app.state.domain_db_pool
    workspace_pl = get_pipeline_by_name_sdk(workspace_url, pipeline_name)
    if workspace_pl is None:
        return
    repo = PipelineRepository(pool.pool)
    if await repo.is_share_pack_managed(pipeline_name, workspace_pl.pipeline_id):
        detail = (
            _DETAIL_SHARE_PACK_SCHEDULE_CREATE if operation == "create" else _DETAIL_SHARE_PACK_SCHEDULE_NOTIFICATIONS
        )
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=detail)


def _dlt_pipeline_spec_continuous(workspace_url: str, pipeline_id: str) -> bool:
    """Return True when the DLT pipeline spec has continuous mode enabled."""
    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)
        full = w_client.pipelines.get(pipeline_id=pipeline_id)
        return bool(full.spec and getattr(full.spec, "continuous", False))
    except Exception as exc:
        logger.warning(
            "Could not read pipeline spec for schedule_type (defaulting to non-continuous)",
            pipeline_id=pipeline_id,
            error=str(exc),
        )
        return False


def _db_schedule_type_from_listing(schedule_row: Dict[str, Any]) -> str:
    """Map list_schedules_sdk row to deltashare.pipelines.schedule_type."""
    cs = schedule_row.get("cron_schedule") or {}
    raw = str(cs.get("pause_status") or "").strip()
    if not raw:
        return "CRON"
    # list_schedules uses str(enum) e.g. "PauseStatus.UNPAUSED". UNPAUSED contains
    # the substring "PAUSED"; do not use substring checks.
    token = raw.split(".")[-1].strip().upper()
    if token == "PAUSED":
        return "PAUSED"
    return "CRON"


async def _persist_schedule_db_after_job_deleted(
    request: Request,
    workspace_url: str,
    pipeline_name: str,
    pipeline_id: str,
) -> None:
    """After a schedule job was removed, sync job id, cron/tz, and schedule_type in workflow DB."""
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return
    schedules = list_schedules_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_ids=[pipeline_id],
    )
    repo = PipelineRepository(request.app.state.domain_db_pool.pool)
    if not schedules:
        schedule_type = "CONTINUOUS" if _dlt_pipeline_spec_continuous(workspace_url, pipeline_id) else "DELETED"
        await repo.update_schedule_from_api(
            pipeline_name=pipeline_name,
            databricks_job_id="",
            cron_expression="",
            timezone_str="UTC",
            schedule_type=schedule_type,
            created_by="api",
        )
        logger.info(
            "Workflow DB schedule cleared after delete",
            pipeline_name=pipeline_name,
            schedule_type=schedule_type,
        )
        return
    row = schedules[0]
    job_id = str(row.get("job_id", "") or "")
    cs = row.get("cron_schedule") or {}
    await repo.update_schedule_from_api(
        pipeline_name=pipeline_name,
        databricks_job_id=job_id,
        cron_expression=cs.get("cron_expression") or "",
        timezone_str=cs.get("timezone") or "UTC",
        schedule_type=_db_schedule_type_from_listing(row),
        created_by="api",
    )


async def _persist_schedule_db_from_listing_row(
    request: Request,
    pipeline_name: str,
    schedule_row: Dict[str, Any],
) -> None:
    """Update workflow DB from a single list_schedules_sdk row."""
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return
    job_id = str(schedule_row.get("job_id", "") or "")
    cs = schedule_row.get("cron_schedule") or {}
    repo = PipelineRepository(request.app.state.domain_db_pool.pool)
    await repo.update_schedule_from_api(
        pipeline_name=pipeline_name,
        databricks_job_id=job_id,
        cron_expression=cs.get("cron_expression"),
        timezone_str=cs.get("timezone"),
        schedule_type=_db_schedule_type_from_listing(schedule_row),
        created_by="api",
    )


async def _persist_schedule_snapshot_from_listing(
    request: Request,
    workspace_url: str,
    pipeline_name: str,
    pipeline_id: str,
    job_name: Optional[str] = None,
) -> None:
    """Re-list schedule from Databricks and persist full snapshot to pipeline DB.

    Writes: databricks_job_id, cron, timezone, schedule_type,
    notification_list (structured), tags. All other pipeline fields carry-forward.
    """
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return

    schedules = list_schedules_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_ids=[pipeline_id],
    )
    repo = PipelineRepository(request.app.state.domain_db_pool.pool)

    if not schedules:
        # No schedule remains — delegate to existing delete handler
        schedule_type = "CONTINUOUS" if _dlt_pipeline_spec_continuous(workspace_url, pipeline_id) else "DELETED"
        await repo.update_schedule_from_api(
            pipeline_name=pipeline_name,
            databricks_job_id="",
            cron_expression="",
            timezone_str="UTC",
            schedule_type=schedule_type,
            created_by="api",
        )
        return

    # Find target row by job_name if provided, else first
    row = schedules[0]
    if job_name:
        row = next((s for s in schedules if s.get("job_name") == job_name), schedules[0])

    # Extract structured notifications from listing
    email_notifs = (row.get("notifications") or {}).get("email_notifications") or {}
    notif_structured = {
        "on_success": email_notifs.get("on_success") or [],
        "on_failure": email_notifs.get("on_failure") or [],
        "on_start": email_notifs.get("on_start") or [],
    }

    cs = row.get("cron_schedule") or {}
    await repo.update_schedule_from_api(
        pipeline_name=pipeline_name,
        databricks_job_id=str(row.get("job_id", "") or ""),
        cron_expression=cs.get("cron_expression") or "",
        timezone_str=cs.get("timezone") or "UTC",
        schedule_type=_db_schedule_type_from_listing(row),
        notification_list=notif_structured,
        tags=row.get("tags") or {},
        created_by="api",
    )


class CreateScheduleRequest(BaseModel):
    """Body for the first (only) pipeline-linked job: Quartz cron, optional tags and job emails.

    On create, existing DLT pipeline notification recipients merge onto the job per channel;
    pipeline-level DLT alerts are then cleared. Omit ``notification_type`` with recipients → all channels.
    """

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
        default=None,
        description=(
            "List of email addresses or Azure AD group names to receive job notifications. "
            "Examples: ['admin@company.com', 'data-engineering-team', 'oncall-alerts']"
        ),
    )
    tags: Optional[Dict[str, str]] = Field(
        default=None,
        description="Dictionary of key-value tags for job organization and cost tracking (e.g., {'env': 'prod', 'team': 'de'})",
    )
    notification_type: Optional[List[str]] = Field(
        default=None,
        description=(
            "Event types for notifications: 'on_success', 'on_failure', 'on_start'. "
            "When email_notifications is provided but notification_type is omitted, "
            "defaults to all three event types. "
            "Example: ['on_failure'] for failure-only notifications."
        ),
    )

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
    summary="List all schedules",
    description="Jobs API listing with optional pipeline name filter query; total + schedules array.",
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
    """List all pipeline schedules across the workspace.

    Retrieves every DLT pipeline schedule job visible in the Databricks workspace.
    When the optional ``pipeline_name_search_string`` query parameter is provided,
    only schedules belonging to pipelines whose names match the search string are
    returned. The search first resolves matching pipeline IDs via the Pipelines API,
    then filters the Jobs API listing to those IDs. If no pipelines match, an empty
    result set is returned immediately.

    **Example request:**
    ```
    GET /api/schedules?pipeline_name_search_string=daily_etl
    X-Workspace-URL: https://adb-1234567890.azuredatabricks.net
    ```

    **Example success response (200):**
    ```json
    {
      "total": 2,
      "schedules": [
        {
          "job_id": "112233445566",
          "job_name": "daily_etl_schedule",
          "cron_schedule": {
            "cron_expression": "0 0 8 * * ?",
            "timezone": "America/New_York",
            "pause_status": "UNPAUSED"
          },
          "notifications": {
            "email_notifications": {
              "on_success": ["team@company.com"],
              "on_failure": ["oncall@company.com"],
              "on_start": []
            }
          },
          "tags": {"env": "prod", "team": "data-engineering"}
        },
        {
          "job_id": "998877665544",
          "job_name": "daily_etl_v2_schedule",
          "cron_schedule": {
            "cron_expression": "0 30 9 ? * MON-FRI",
            "timezone": "UTC",
            "pause_status": "UNPAUSED"
          },
          "notifications": {"email_notifications": {}},
          "tags": {}
        }
      ]
    }
    ```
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
    summary="List schedules for one pipeline",
    description="Resolves pipeline by name; 404 if missing. Response includes pipeline_id and schedules.",
    responses={
        status.HTTP_200_OK: {
            "description": "List of schedules for the pipeline (auto-paginated)",
            "content": {
                "application/json": {
                    "example": {
                        "pipeline_name": "my-pipeline",
                        "pipeline_id": "01234567-89ab-cdef-0123-456789abcdef",
                        "total": 1,
                        "schedules": [{"job_id": "123", "job_name": "my-pipeline-schedule"}],
                    }
                }
            },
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
    """List all schedules for a specific pipeline.

    Resolves the pipeline by name via the Databricks Pipelines API. If the pipeline
    does not exist, raises 404. Otherwise queries the Jobs API for schedule jobs
    linked to that pipeline's ID and returns them along with the pipeline metadata.

    **Example request:**
    ```
    GET /api/schedules/pipeline/daily_etl_pipeline
    X-Workspace-URL: https://adb-1234567890.azuredatabricks.net
    ```

    **Example success response (200):**
    ```json
    {
      "pipeline_name": "daily_etl_pipeline",
      "pipeline_id": "01234567-89ab-cdef-0123-456789abcdef",
      "total": 1,
      "schedules": [
        {
          "job_id": "112233445566",
          "job_name": "daily_etl_schedule",
          "cron_schedule": {
            "cron_expression": "0 0 8 * * ?",
            "timezone": "America/New_York",
            "pause_status": "UNPAUSED"
          },
          "notifications": {
            "email_notifications": {
              "on_success": ["team@company.com"],
              "on_failure": ["oncall@company.com"],
              "on_start": []
            }
          },
          "tags": {"env": "prod"}
        }
      ]
    }
    ```

    **Example error response (404):**
    ```json
    {
      "detail": "Pipeline not found: daily_etl_pipeline"
    }
    ```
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
    summary="Create pipeline schedule job",
    description=(
        "One schedule per pipeline. Share-pack managed → 409. Merges DLT notifications onto job then clears pipeline alerts."
    ),
    responses={
        status.HTTP_201_CREATED: {
            "description": "Schedule created successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Schedule created successfully",
                        "pipeline_name": "my-pipeline",
                        "pipeline_id": "01234567-89ab-cdef-0123-456789abcdef",
                        "job_name": "my-pipeline-schedule",
                        "cron_expression": "0 0 12 * * ?",
                        "time_zone": "UTC",
                        "paused": False,
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Pipeline not found",
            "content": {"application/json": {"example": {"detail": "Pipeline not found: my-pipeline"}}},
        },
        status.HTTP_409_CONFLICT: {
            "description": "Conflict (duplicate schedule/job, or share-pack–managed pipeline)",
            "content": {
                "application/json": {
                    "examples": {
                        "duplicate": {
                            "summary": "Second schedule",
                            "value": {
                                "detail": (
                                    "Pipeline 'my-pipeline' already has a schedule. "
                                    "Only one schedule per pipeline is allowed."
                                )
                            },
                        },
                        "share_pack": {
                            "summary": "Share-pack managed",
                            "value": {"detail": _DETAIL_SHARE_PACK_SCHEDULE_CREATE},
                        },
                    }
                }
            },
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
    """Create a cron-based schedule job for a DLT pipeline.

    Creates a single Databricks job that triggers the pipeline on a Quartz cron
    schedule. Only one schedule per pipeline is allowed; attempting to create a
    second returns 409 Conflict. Pipelines managed by a share pack also return
    409 -- schedule changes for those must go through the workflow YAML.

    On creation, existing DLT pipeline-level notification recipients are merged
    onto the new job's email notification channels (on_success, on_failure,
    on_start). After the schedule job is created, the pipeline-level DLT alerts
    are cleared so that notifications flow exclusively through the schedule job.

    **Example request:**
    ```
    POST /api/pipelines/daily_etl_pipeline/schedules
    X-Workspace-URL: https://adb-1234567890.azuredatabricks.net
    Content-Type: application/json

    {
      "job_name": "daily_etl_schedule",
      "cron_expression": "0 0 8 * * ?",
      "time_zone": "America/New_York",
      "paused": false,
      "email_notifications": ["oncall@company.com", "data-engineering-team"],
      "tags": {"env": "prod", "team": "data-engineering"},
      "notification_type": ["on_failure", "on_start"]
    }
    ```

    **Example success response (201):**
    ```json
    {
      "message": "Schedule created successfully",
      "pipeline_name": "daily_etl_pipeline",
      "pipeline_id": "01234567-89ab-cdef-0123-456789abcdef",
      "job_name": "daily_etl_schedule",
      "cron_expression": "0 0 8 * * ?",
      "time_zone": "America/New_York",
      "paused": false
    }
    ```

    **Example error response (409 -- duplicate schedule):**
    ```json
    {
      "detail": "Pipeline 'daily_etl_pipeline' already has a schedule. Only one schedule per pipeline is allowed."
    }
    ```

    **Example error response (409 -- share-pack managed):**
    ```json
    {
      "detail": "This pipeline is managed by a share pack. Create schedules by uploading an updated share pack YAML via the workflow API, not via this endpoint."
    }
    ```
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

    await _require_not_share_pack_schedule_api(
        request,
        pipeline_name,
        workspace_url,
        operation="create",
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

    # Enforce one schedule per pipeline
    existing_schedules = list_schedules_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_ids=[pipeline_id],
    )
    if existing_schedules:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"Pipeline '{pipeline_name}' already has a schedule. " "Only one schedule per pipeline is allowed."
            ),
        )

    # Clean the cron expression
    cron_clean = schedule_request.cron_expression.strip().strip('"').strip("'")

    _spec = getattr(pipeline, "spec", None)
    _spec_notif = getattr(_spec, "notifications", None) if _spec is not None else None
    merged_notifications = union_notification_structured(
        pipeline_notifications_from_get_spec(_spec_notif),
        schedule_request_notifications_structured(
            schedule_request.email_notifications,
            schedule_request.notification_type,
        ),
    )

    # Create the schedule (merged schedules: pipeline DLT + request, per channel)
    result = create_schedule_for_pipeline_sdk(
        dltshr_workspace_url=workspace_url,
        pipeline_id=pipeline_id,
        job_name=schedule_request.job_name,
        cron_expression=cron_clean,
        time_zone=schedule_request.time_zone,
        paused=schedule_request.paused,
        email_notifications=None,
        tags=schedule_request.tags,
        notification_type=None,
        structured_email_notifications=merged_notifications,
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

    # Persist full schedule snapshot to workflow DB (re-list from Databricks)
    try:
        await _persist_schedule_snapshot_from_listing(
            request,
            workspace_url,
            pipeline_name,
            pipeline_id,
            job_name=schedule_request.job_name,
        )
        logger.info("Logged schedule to workflow DB", pipeline_name=pipeline_name, job_name=schedule_request.job_name)
    except Exception as db_err:
        logger.warning(
            "Failed to log schedule to workflow DB (Databricks create succeeded)",
            pipeline_name=pipeline_name,
            job_name=schedule_request.job_name,
            error=str(db_err),
        )

    # Schedule owns email notifications — clear DLT pipeline-level alerts
    clear_err = update_pipeline_notifications(workspace_url, pipeline_name, [])
    if clear_err:
        logger.warning(
            "Schedule created but failed to clear pipeline DLT notifications",
            pipeline_name=pipeline_name,
            detail=clear_err,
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
    summary="Update schedule cron expression",
    description="Query param cron_expression (Quartz). 409 if unchanged.",
    responses={
        status.HTTP_200_OK: {
            "description": "Cron expression updated successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Cron expression updated successfully",
                        "pipeline_name": "my-pipeline",
                        "job_name": "my-schedule",
                        "job_id": "123",
                        "cron_expression": "0 0 12 * * ?",
                    }
                }
            },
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
    """Update the cron expression for a pipeline's schedule job.

    Changes the Quartz cron expression on an existing schedule job identified by
    ``job_name`` under the given pipeline. The cron expression is validated for
    Quartz format (6-7 fields: seconds minutes hours dayOfMonth month dayOfWeek
    [year]). Returns 409 Conflict if the new expression is identical to the current
    one, preventing no-op updates.

    **Example request:**
    ```
    PATCH /api/pipelines/daily_etl_pipeline/schedules/daily_etl_schedule/cron?cron_expression=0 30 9 ? * MON-FRI
    X-Workspace-URL: https://adb-1234567890.azuredatabricks.net
    ```

    **Example success response (200):**
    ```json
    {
      "message": "Cron expression updated successfully",
      "pipeline_name": "daily_etl_pipeline",
      "job_name": "daily_etl_schedule",
      "job_id": "112233445566",
      "cron_expression": "0 30 9 ? * MON-FRI"
    }
    ```

    **Example error response (409 -- unchanged):**
    ```json
    {
      "detail": "Schedule 'daily_etl_schedule' already has cron expression: 0 30 9 ? * MON-FRI"
    }
    ```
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

    if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            schedules_after = list_schedules_sdk(
                dltshr_workspace_url=workspace_url,
                pipeline_ids=[pipeline_id],
            )
            row = next((s for s in schedules_after if s.get("job_name") == job_name), None)
            if row:
                await _persist_schedule_db_from_listing_row(request, pipeline_name, row)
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
    summary="Update schedule timezone",
    description="Query time_zone (IANA). 409 if same as current.",
    responses={
        status.HTTP_200_OK: {
            "description": "Timezone updated successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Timezone updated successfully",
                        "pipeline_name": "my-pipeline",
                        "job_name": "my-schedule",
                        "job_id": "123",
                        "time_zone": "America/New_York",
                    }
                }
            },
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
    """Update the timezone for a pipeline's schedule job.

    Changes the IANA timezone on an existing schedule job identified by
    ``job_name`` under the given pipeline. The timezone controls when the cron
    expression fires (e.g. ``"America/New_York"``, ``"Europe/London"``, ``"UTC"``).
    Returns 409 Conflict if the new timezone matches the current one.

    **Example request:**
    ```
    PATCH /api/pipelines/daily_etl_pipeline/schedules/daily_etl_schedule/timezone?time_zone=Australia/Sydney
    X-Workspace-URL: https://adb-1234567890.azuredatabricks.net
    ```

    **Example success response (200):**
    ```json
    {
      "message": "Timezone updated successfully",
      "pipeline_name": "daily_etl_pipeline",
      "job_name": "daily_etl_schedule",
      "job_id": "112233445566",
      "time_zone": "Australia/Sydney"
    }
    ```

    **Example error response (409 -- unchanged):**
    ```json
    {
      "detail": "Schedule 'daily_etl_schedule' already has timezone: Australia/Sydney"
    }
    ```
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

    if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            schedules_after = list_schedules_sdk(
                dltshr_workspace_url=workspace_url,
                pipeline_ids=[pipeline_id],
            )
            row = next((s for s in schedules_after if s.get("job_name") == job_name), None)
            if row:
                await _persist_schedule_db_from_listing_row(request, pipeline_name, row)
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
    summary="Delete one schedule job",
    description="Deletes job by name for this pipeline; updates workflow DB schedule snapshot.",
    responses={
        status.HTTP_200_OK: {
            "description": "Schedule deleted successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Schedule 'my-schedule' deleted successfully",
                        "pipeline_name": "my-pipeline",
                        "pipeline_id": "01234567-89ab-cdef-0123-456789abcdef",
                        "job_name": "my-schedule",
                    }
                }
            },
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
    """Delete a specific schedule job by name from a pipeline.

    Removes the Databricks job identified by ``job_name`` that is linked to the
    given pipeline. The endpoint first validates that the pipeline exists and that
    the named job is actually associated with it before issuing the delete.

    **Example request:**
    ```
    DELETE /api/pipelines/daily_etl_pipeline/schedules/daily_etl_schedule
    X-Workspace-URL: https://adb-1234567890.azuredatabricks.net
    ```

    **Example success response (200):**
    ```json
    {
      "message": "Schedule 'daily_etl_schedule' deleted successfully",
      "pipeline_name": "daily_etl_pipeline",
      "pipeline_id": "01234567-89ab-cdef-0123-456789abcdef",
      "job_name": "daily_etl_schedule"
    }
    ```

    **Example error response (404):**
    ```json
    {
      "detail": "Schedule 'daily_etl_schedule' is not associated with pipeline 'daily_etl_pipeline'"
    }
    ```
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
            await _persist_schedule_db_after_job_deleted(
                request,
                workspace_url,
                pipeline_name,
                pipeline_id,
            )
            logger.info(
                "Updated workflow DB after schedule deletion",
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
    summary="Delete all schedules for pipeline",
    description="Passes through SDK result message when string; else generic success.",
    responses={
        status.HTTP_200_OK: {
            "description": "All schedules deleted successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Schedules deleted successfully",
                        "pipeline_name": "my-pipeline",
                        "pipeline_id": "01234567-89ab-cdef-0123-456789abcdef",
                    }
                }
            },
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
    """Delete all schedule jobs for a pipeline.

    Removes every Databricks schedule job associated with the given pipeline.
    This is a bulk-delete operation that passes ``job_name=None`` to the SDK,
    which iterates and deletes all matching jobs. The SDK result message is
    forwarded in the response when it returns a string; otherwise a generic
    success message is used.

    **Example request:**
    ```
    DELETE /api/pipelines/daily_etl_pipeline/schedules
    X-Workspace-URL: https://adb-1234567890.azuredatabricks.net
    ```

    **Example success response (200):**
    ```json
    {
      "message": "Schedules deleted successfully",
      "pipeline_name": "daily_etl_pipeline",
      "pipeline_id": "01234567-89ab-cdef-0123-456789abcdef"
    }
    ```

    **Example error response (404):**
    ```json
    {
      "detail": "Pipeline not found: daily_etl_pipeline"
    }
    ```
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
            await _persist_schedule_db_after_job_deleted(
                request,
                workspace_url,
                pipeline_name,
                pipeline_id,
            )
            logger.info(
                "Updated workflow DB after deleting all schedules",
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
    summary="Add schedule notification recipients",
    description="Append-only merge on job emails; validates AD groups when applicable. 409 if share-pack managed.",
    responses={
        status.HTTP_200_OK: {
            "description": "Notifications added successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Notifications added successfully",
                        "pipeline_name": "my-pipeline",
                        "job_id": "123456789",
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
        status.HTTP_409_CONFLICT: {
            "description": "Share-pack managed: use workflow YAML for schedule notifications",
            "content": {
                "application/json": {"example": {"detail": _DETAIL_SHARE_PACK_SCHEDULE_NOTIFICATIONS}},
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
    """Add notification recipients to a pipeline's schedule job.

    Appends email addresses and/or Azure AD group names to the schedule job's
    notification channels using an append-only merge. Existing recipients on each
    channel are preserved; new ones are added. If ``email_notification_type`` is
    omitted in the request body, recipients are added to all three channels
    (on_success, on_failure, on_start). Pipelines managed by a share pack return
    409 Conflict -- notification changes for those must go through the workflow YAML.

    **Example request:**
    ```
    PUT /api/pipelines/daily_etl_pipeline/schedules/daily_etl_schedule/notifications
    X-Workspace-URL: https://adb-1234567890.azuredatabricks.net
    Content-Type: application/json

    {
      "email_notifications": ["oncall@company.com", "data-engineering-team"],
      "email_notification_type": ["on_failure", "on_start"]
    }
    ```

    **Example success response (200):**
    ```json
    {
      "message": "Notifications added successfully",
      "pipeline_name": "daily_etl_pipeline",
      "job_id": "112233445566",
      "job_name": "daily_etl_schedule",
      "on_start": ["oncall@company.com", "data-engineering-team"],
      "on_success": ["team@company.com"],
      "on_failure": ["oncall@company.com", "data-engineering-team", "team@company.com"]
    }
    ```

    **Example error response (409 -- share-pack managed):**
    ```json
    {
      "detail": "This pipeline is managed by a share pack. Change schedule notifications by uploading an updated share pack YAML via the workflow API, not via this endpoint."
    }
    ```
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

    # Persist schedule snapshot (including structured notifications) to workflow DB
    try:
        await _persist_schedule_snapshot_from_listing(
            request,
            workspace_url,
            pipeline_name,
            pipeline_id,
            job_name=job_name,
        )
    except Exception as db_err:
        logger.warning(
            "Failed to sync schedule notifications to DB (Databricks update succeeded)",
            pipeline_name=pipeline_name,
            job_name=job_name,
            error=str(db_err),
        )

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
    summary="Remove schedule notification recipients",
    description="Omit email_notification_type to strip from all channels. 409 if share-pack managed.",
    responses={
        status.HTTP_200_OK: {
            "description": "Notifications removed successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Notifications removed successfully",
                        "pipeline_name": "my-pipeline",
                        "job_id": "123456789",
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
        status.HTTP_409_CONFLICT: {
            "description": "Share-pack managed: use workflow YAML for schedule notifications",
            "content": {
                "application/json": {"example": {"detail": _DETAIL_SHARE_PACK_SCHEDULE_NOTIFICATIONS}},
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
    """Remove notification recipients from a pipeline's schedule job.

    Removes the specified email addresses and/or Azure AD group names from the
    schedule job's notification channels. If ``email_notification_type`` is omitted
    in the request body, the recipients are removed from all three channels
    (on_success, on_failure, on_start). Pipelines managed by a share pack return
    409 Conflict -- notification changes for those must go through the workflow YAML.

    **Example request:**
    ```
    DELETE /api/pipelines/daily_etl_pipeline/schedules/daily_etl_schedule/notifications
    X-Workspace-URL: https://adb-1234567890.azuredatabricks.net
    Content-Type: application/json

    {
      "email_notifications": ["oncall@company.com"],
      "email_notification_type": ["on_failure"]
    }
    ```

    **Example success response (200):**
    ```json
    {
      "message": "Notifications removed successfully",
      "pipeline_name": "daily_etl_pipeline",
      "job_id": "112233445566",
      "job_name": "daily_etl_schedule",
      "on_start": ["data-engineering-team"],
      "on_success": ["team@company.com"],
      "on_failure": ["team@company.com"]
    }
    ```

    **Example error response (404):**
    ```json
    {
      "detail": "Schedule not found: daily_etl_schedule for pipeline daily_etl_pipeline"
    }
    ```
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

    # Persist schedule snapshot (including structured notifications) to workflow DB
    try:
        await _persist_schedule_snapshot_from_listing(
            request,
            workspace_url,
            pipeline_name,
            pipeline_id,
            job_name=job_name,
        )
    except Exception as db_err:
        logger.warning(
            "Failed to sync schedule notifications to DB (Databricks update succeeded)",
            pipeline_name=pipeline_name,
            job_name=job_name,
            error=str(db_err),
        )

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
    summary="Pause or unpause pipeline schedule",
    description="Body paused true/false. 409 if already in target state. Persists PAUSED vs CRON to workflow DB.",
    responses={
        status.HTTP_200_OK: {
            "description": "Schedule paused/unpaused successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Schedule paused successfully",
                        "pipeline_name": "my-pipeline",
                        "job_id": "123456789",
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
    """Pause or unpause a pipeline's schedule job.

    Toggles the pause status of an existing cron-based schedule job. A paused
    schedule retains its cron expression and timezone but does not trigger pipeline
    runs. Returns 409 Conflict if the schedule is already in the requested state
    (e.g. pausing an already-paused schedule). Returns 400 if the schedule has no
    cron expression (e.g. a continuous-mode pipeline).

    **Example request (pause):**
    ```
    PATCH /api/pipelines/daily_etl_pipeline/schedules/daily_etl_schedule/pause
    X-Workspace-URL: https://adb-1234567890.azuredatabricks.net
    Content-Type: application/json

    {
      "paused": true
    }
    ```

    **Example success response (200):**
    ```json
    {
      "message": "Schedule paused successfully",
      "pipeline_name": "daily_etl_pipeline",
      "job_id": "112233445566",
      "job_name": "daily_etl_schedule",
      "paused": true,
      "cron_expression": "0 0 8 * * ?",
      "timezone": "America/New_York"
    }
    ```

    **Example request (unpause):**
    ```
    PATCH /api/pipelines/daily_etl_pipeline/schedules/daily_etl_schedule/pause
    Content-Type: application/json

    {
      "paused": false
    }
    ```

    **Example error response (409 -- already in target state):**
    ```json
    {
      "detail": "Schedule is already paused"
    }
    ```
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

    if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
        try:
            schedule_st = "PAUSED" if result.get("paused") else "CRON"
            repo = PipelineRepository(request.app.state.domain_db_pool.pool)
            await repo.update_schedule_from_api(
                pipeline_name=pipeline_name,
                databricks_job_id=str(job_id),
                cron_expression=result.get("cron_expression"),
                timezone_str=result.get("timezone"),
                schedule_type=schedule_st,
                created_by="api",
            )
        except Exception as db_err:
            logger.warning(
                "Failed to log pause/unpause to workflow DB (Databricks update succeeded)",
                pipeline_name=pipeline_name,
                job_name=job_name,
                error=str(db_err),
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
