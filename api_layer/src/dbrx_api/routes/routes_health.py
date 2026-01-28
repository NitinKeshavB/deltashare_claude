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
    summary="Health check endpoint",
    description="Basic health check that returns application status and metadata",
    responses={
        status.HTTP_200_OK: {
            "description": "Application is healthy",
            "content": {
                "application/json": {
                    "example": {
                        "status": "healthy",
                        "timestamp": "2026-01-05T12:00:00.000000Z",
                        "service": "Delta Share API",
                        "version": "v1",
                    }
                }
            },
        }
    },
)
async def health_check(request: Request):
    """
    Basic health check endpoint.

    Returns application status and metadata. This endpoint is lightweight
    and does not perform any external dependency checks.

    Used by:
    - Azure Web App health monitoring
    - Load balancers
    - Kubernetes liveness probes
    """
    settings = request.app.state.settings

    response_data = {
        "status": "healthy",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": "Delta Share API",
        "version": "v1",
        "workspace_url": settings.dltshr_workspace_url,
    }

    logger.debug("Health check requested", status="healthy")

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content=response_data,
    )


@ROUTER_HEALTH.get(
    "/health/ready",
    summary="Readiness check endpoint",
    description="Readiness check that verifies the application can access critical dependencies",
    responses={
        status.HTTP_200_OK: {
            "description": "Application is ready to serve requests",
            "content": {
                "application/json": {
                    "example": {
                        "status": "ready",
                        "timestamp": "2026-01-05T12:00:00.000000Z",
                        "service": "Delta Share API",
                        "checks": {
                            "settings": "ok",
                            "authentication": "ok",
                        },
                    }
                }
            },
        },
        status.HTTP_503_SERVICE_UNAVAILABLE: {
            "description": "Application is not ready to serve requests",
            "content": {
                "application/json": {
                    "example": {
                        "status": "not_ready",
                        "timestamp": "2026-01-05T12:00:00.000000Z",
                        "service": "Delta Share API",
                        "checks": {
                            "settings": "ok",
                            "authentication": "failed",
                        },
                        "error": "Authentication configuration missing",
                    }
                }
            },
        },
    },
)
async def readiness_check(request: Request):
    """
    Readiness check endpoint.

    Verifies that the application is ready to serve requests by checking:
    - Settings are loaded
    - Authentication credentials are configured

    Used by:
    - Kubernetes readiness probes
    - Load balancers to determine if instance should receive traffic
    """
    settings = request.app.state.settings

    checks = {
        "settings": "ok",
        "authentication": "ok",
    }

    is_ready = True
    error_message = None

    # Check if critical settings are configured
    if not settings.dltshr_workspace_url:
        checks["settings"] = "failed"
        is_ready = False
        error_message = "Workspace URL not configured"

    # Check if authentication credentials are configured
    if not all([settings.client_id, settings.client_secret, settings.account_id]):
        checks["authentication"] = "failed"
        is_ready = False
        error_message = "Authentication credentials not configured"

    response_data = {
        "status": "ready" if is_ready else "not_ready",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": "Delta Share API",
        "checks": checks,
    }

    if error_message:
        response_data["error"] = error_message

    response_status = status.HTTP_200_OK if is_ready else status.HTTP_503_SERVICE_UNAVAILABLE

    logger.debug(
        "Readiness check requested",
        status=response_data["status"],
        checks=checks,
        is_ready=is_ready,
    )

    return JSONResponse(
        status_code=response_status,
        content=response_data,
    )


@ROUTER_HEALTH.get(
    "/health/live",
    summary="Liveness check endpoint",
    description="Simple liveness check to verify the application is running",
    responses={
        status.HTTP_200_OK: {
            "description": "Application is alive",
            "content": {
                "application/json": {
                    "example": {
                        "status": "alive",
                        "timestamp": "2026-01-05T12:00:00.000000Z",
                    }
                }
            },
        }
    },
)
async def liveness_check():
    """
    Liveness check endpoint.

    Minimal endpoint that simply returns OK if the application process is running.
    This endpoint performs no dependency checks and should always succeed if the
    application is running.

    Used by:
    - Kubernetes liveness probes
    - Container orchestration platforms to determine if app should be restarted
    """
    response_data = {
        "status": "alive",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content=response_data,
    )


@ROUTER_HEALTH.get(
    "/health/logging",
    summary="Logging status check",
    description="Check the status of logging to Azure Blob Storage and PostgreSQL",
    responses={
        status.HTTP_200_OK: {
            "description": "Logging status information",
        }
    },
)
async def logging_status_check(request: Request):
    """
    Check the status of logging systems.

    Returns information about:
    - Azure Blob Storage logging status
    - PostgreSQL logging status
    - Upload counts and errors
    """
    from dbrx_api.monitoring.logger import _azure_blob_handler
    from dbrx_api.monitoring.logger import _postgresql_handler

    settings = request.app.state.settings
    status_info = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "blob_storage": {},
        "postgresql": {},
    }

    # Check Azure Blob Storage status
    if _azure_blob_handler:
        try:
            blob_status = _azure_blob_handler.verify_logging_status()
            status_info["blob_storage"] = {
                "enabled": True,
                "configured": settings.enable_blob_logging,
                "container_name": blob_status.get("container_name"),
                "container_exists": blob_status.get("container_exists", False),
                "client_initialized": blob_status.get("client_initialized", False),
                "blob_count": blob_status.get("blob_count", 0),
                "upload_count": blob_status.get("upload_count", 0),
                "failed_upload_count": blob_status.get("failed_upload_count", 0),
                "last_error": blob_status.get("last_error"),
                "sample_blobs": blob_status.get("sample_blobs", []),
            }
        except Exception as e:
            status_info["blob_storage"] = {
                "enabled": True,
                "configured": settings.enable_blob_logging,
                "error": str(e),
            }
    else:
        status_info["blob_storage"] = {
            "enabled": False,
            "configured": settings.enable_blob_logging,
        }

    # Check PostgreSQL status
    if _postgresql_handler:
        try:
            status_info["postgresql"] = {
                "enabled": True,
                "configured": settings.enable_postgresql_logging,
                "pool_initialized": _postgresql_handler.pool is not None,
                "table_name": _postgresql_handler.table_name,
            }
        except Exception as e:
            status_info["postgresql"] = {
                "enabled": True,
                "configured": settings.enable_postgresql_logging,
                "error": str(e),
            }
    else:
        status_info["postgresql"] = {
            "enabled": False,
            "configured": settings.enable_postgresql_logging,
        }

    logger.info("Logging status check requested", blob_enabled=status_info["blob_storage"].get("enabled"))

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content=status_info,
    )


@ROUTER_HEALTH.post(
    "/health/logging/test",
    summary="Test blob storage logging",
    description="Force a test log upload to verify blob storage is working correctly",
    responses={
        status.HTTP_200_OK: {
            "description": "Test upload completed",
        }
    },
)
async def test_blob_logging(request: Request):
    """
    Test blob storage logging by forcing a test log upload.

    This endpoint creates a test log entry and attempts to upload it to blob storage.
    Use this to verify that:
    - Authentication is working (SAS token, connection string, or managed identity)
    - Container exists or can be created
    - Write permissions are correct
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
