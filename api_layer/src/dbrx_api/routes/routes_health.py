"""Health check endpoints for monitoring application status."""

from datetime import datetime
from datetime import timezone

from fastapi import APIRouter
from fastapi import Request
from fastapi import status
from fastapi.responses import JSONResponse
from loguru import logger

ROUTER_HEALTH = APIRouter(tags=["Health"])


@ROUTER_HEALTH.get(
    "/health",
    summary="Return application health and build metadata",
    description=(
        "Lightweight liveness probe: no database or Databricks calls. "
        "Use with load balancers, Azure Web App health checks, or Kubernetes probes."
    ),
    responses={
        status.HTTP_200_OK: {
            "description": "Application is healthy",
            "content": {
                "application/json": {
                    "example": {
                        "status": "healthy",
                        "timestamp": "2026-01-05T12:00:00+00:00",
                        "service": "Delta Share API",
                        "version": "v1",
                        "build_marker": "2026-01-01",
                        "git_sha": "abc123def",
                        "workspace_url": "https://adb-0000000000000000.0.azuredatabricks.net",
                    }
                }
            },
        }
    },
)
async def health_check(request: Request):
    """Check application health.

    Returns version, build marker, git SHA, status, timestamp,
    and the configured reference workspace URL. No database or
    Databricks calls are made.
    """
    settings = request.app.state.settings

    response_data = {
        "status": "healthy",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": "Delta Share API",
        "version": getattr(request.app.state, "version", "v1"),
        "build_marker": getattr(request.app.state, "build_marker", "unknown"),
        "git_sha": getattr(request.app.state, "git_sha", "unknown"),
        "workspace_url": settings.dltshr_workspace_url,
    }

    logger.debug("Health check requested", status="healthy")

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content=response_data,
    )


@ROUTER_HEALTH.post(
    "/health/logging/test",
    summary="Upload a test log blob",
    description=(
        "Verifies Azure Blob logging when enabled (SAS, connection string, or managed identity). "
        "Returns 503 if the blob handler is not initialized."
    ),
    responses={
        status.HTTP_200_OK: {
            "description": "Test upload succeeded",
            "content": {
                "application/json": {
                    "example": {
                        "timestamp": "2026-01-05T12:00:00+00:00",
                        "test_result": {
                            "success": True,
                            "blob_name": "test-logs/test.log",
                            "error": None,
                        },
                    }
                }
            },
        },
        status.HTTP_503_SERVICE_UNAVAILABLE: {
            "description": "Blob logging not enabled or handler failed to initialize",
            "content": {
                "application/json": {
                    "example": {
                        "error": "Azure Blob Storage handler not initialized",
                        "message": "Blob logging is not enabled or failed to initialize",
                    }
                }
            },
        },
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "description": "Upload failed or unexpected error",
            "content": {
                "application/json": {
                    "examples": {
                        "upload_failed": {
                            "summary": "Upload returned failure",
                            "value": {
                                "timestamp": "2026-01-05T12:00:00+00:00",
                                "test_result": {
                                    "success": False,
                                    "error": "Upload rejected",
                                },
                            },
                        },
                        "exception": {
                            "summary": "Unhandled exception",
                            "value": {
                                "error": "Connection reset",
                                "timestamp": "2026-01-05T12:00:00+00:00",
                            },
                        },
                    }
                }
            },
        },
    },
)
async def test_blob_logging(request: Request):
    """Test the Azure Blob Storage logging sink.

    Returns the upload result including blob name on success.
    Responds with 503 if the blob handler is not initialized,
    or 500 if the test upload fails.
    """
    from dbrx_api.monitoring.logger import _azure_blob_handler

    if not _azure_blob_handler:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "error": "Azure Blob Storage handler not initialized",
                "message": "Blob logging is not enabled or failed to initialize",
            },
        )

    try:
        test_result = _azure_blob_handler.test_upload()

        response_data = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "test_result": test_result,
        }

        if test_result["success"]:
            logger.info("Blob storage test upload successful", blob_name=test_result["blob_name"])
            return JSONResponse(
                status_code=status.HTTP_200_OK,
                content=response_data,
            )
        else:
            logger.warning("Blob storage test upload failed", error=test_result.get("error"))
            return JSONResponse(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                content=response_data,
            )
    except Exception as e:
        import traceback

        logger.error("Error during blob storage test", error=str(e), traceback=traceback.format_exc())
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={
                "error": str(e),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            },
        )
