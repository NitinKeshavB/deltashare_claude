"""Routes for Unity Catalog management."""

from typing import Optional

from dbrx_api.dependencies import get_workspace_url
from dbrx_api.jobs.dbrx_catalog import check_catalog_binding as check_catalog_binding_sdk
from dbrx_api.jobs.dbrx_catalog import create_catalog as create_catalog_sdk
from dbrx_api.jobs.dbrx_catalog import get_catalog as get_catalog_sdk
from dbrx_api.jobs.dbrx_catalog import is_catalog_bound_to_workspace as is_catalog_bound_to_workspace_sdk
from dbrx_api.jobs.dbrx_catalog import list_catalogs as list_catalogs_sdk
from dbrx_api.schemas.schemas import CreateCatalogRequest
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

ROUTER_CATALOG = APIRouter(tags=["Catalogs"])


@ROUTER_CATALOG.post(
    "/catalogs/{catalog_name}",
    responses={
        status.HTTP_201_CREATED: {
            "description": "Catalog created successfully",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Catalog 'my_catalog' created successfully and privileges granted to service principal",
                        "catalog_name": "my_catalog",
                        "created": True,
                    }
                }
            },
        },
        status.HTTP_409_CONFLICT: {
            "description": "Catalog already exists",
            "content": {"application/json": {"example": {"detail": "Catalog 'my_catalog' already exists"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Catalog creation failed",
            "content": {
                "application/json": {
                    "examples": {
                        "no_warehouse": {
                            "summary": "No SQL warehouse available",
                            "value": {
                                "detail": "Cannot create catalog 'my_catalog': No SQL warehouse available. Please create a SQL warehouse first."
                            },
                        },
                        "permission_denied": {
                            "summary": "Permission denied",
                            "value": {
                                "detail": "Permission denied: Service principal does not have permission to create catalog 'my_catalog'. Please ensure the service principal has 'CREATE CATALOG' privilege."
                            },
                        },
                    }
                }
            },
        },
    },
)
async def create_catalog(
    request: Request,
    response: Response,
    catalog_name: str = Path(..., min_length=1, description="Name of the catalog (cannot be empty)"),
    workspace_url: str = Depends(get_workspace_url),
    create_request: CreateCatalogRequest = None,
) -> JSONResponse:
    """
    Create a new Unity Catalog.

    This endpoint creates a new Unity Catalog in Databricks and grants privileges to the service principal.

    **What it does:**
    - Creates a catalog using Unity Catalog's default storage (if enabled)
    - Grants ALL PRIVILEGES to the configured service principal
    - Validates catalog name format

    **Requirements:**
    - SQL Warehouse must be available in the workspace
    - Service principal must have CREATE CATALOG privilege
    - Unity Catalog must be enabled with default storage configured

    **Note:**
    This endpoint should be called BEFORE creating pipelines that reference this catalog.
    """
    # Validate catalog name (no leading/trailing spaces)
    if catalog_name != catalog_name.strip():
        logger.warning(
            "Catalog name has leading or trailing spaces",
            catalog_name=catalog_name,
            stripped=catalog_name.strip(),
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Catalog name cannot have leading or trailing spaces",
        )

    # Additional validation for whitespace-only strings
    if not catalog_name.strip():
        logger.warning("Catalog name contains only whitespace")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Catalog name cannot contain only whitespace",
        )

    comment = "Catalog created via Delta Share API"
    external_location = None

    if create_request:
        if create_request.comment:
            comment = create_request.comment
        if create_request.external_location:
            external_location = create_request.external_location

    logger.info(
        "Creating catalog",
        catalog_name=catalog_name,
        comment=comment,
        external_location=external_location,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    # Create the catalog
    result = create_catalog_sdk(
        workspace_url=workspace_url,
        catalog_name=catalog_name,
        comment=comment,
        external_location=external_location,
    )

    # Handle result
    if isinstance(result, dict):
        if result["success"]:
            response.status_code = status.HTTP_201_CREATED
            logger.info(
                "Catalog created successfully",
                catalog_name=catalog_name,
                created=result["created"],
            )
            return JSONResponse(
                status_code=status.HTTP_201_CREATED,
                content={
                    "message": result["message"],
                    "catalog_name": catalog_name,
                    "created": result["created"],
                },
            )
        else:
            # Determine appropriate status code based on error message
            error_msg_lower = result["message"].lower()
            if "already exists" in error_msg_lower:
                status_code = status.HTTP_409_CONFLICT
            elif "permission" in error_msg_lower or "forbidden" in error_msg_lower:
                status_code = status.HTTP_403_FORBIDDEN
            else:
                status_code = status.HTTP_400_BAD_REQUEST

            logger.error("Failed to create catalog", catalog_name=catalog_name, error=result["message"])
            raise HTTPException(status_code=status_code, detail=result["message"])
    else:
        logger.error("Unexpected result from create_catalog_sdk", result=result)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Unexpected error creating catalog",
        )


@ROUTER_CATALOG.get(
    "/catalogs/{catalog_name}",
    responses={
        status.HTTP_200_OK: {
            "description": "Catalog found",
            "content": {
                "application/json": {
                    "example": {
                        "catalog_name": "my_catalog",
                        "exists": True,
                        "owner": "service_principal_id",
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Catalog not found",
            "content": {"application/json": {"example": {"detail": "Catalog 'my_catalog' does not exist"}}},
        },
    },
)
async def get_catalog(
    request: Request,
    catalog_name: str = Path(..., min_length=1, description="Name of the catalog"),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Get catalog details.

    Checks if a catalog exists and returns its information.
    """
    logger.info(
        "Getting catalog",
        catalog_name=catalog_name,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    result = get_catalog_sdk(workspace_url=workspace_url, catalog_name=catalog_name)

    if isinstance(result, dict):
        if result["exists"]:
            return JSONResponse(
                status_code=status.HTTP_200_OK,
                content={
                    "catalog_name": catalog_name,
                    "exists": True,
                    "owner": result.get("owner"),
                },
            )
        else:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Catalog '{catalog_name}' does not exist",
            )
    else:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Unexpected error checking catalog",
        )


@ROUTER_CATALOG.get(
    "/catalogs",
    responses={
        status.HTTP_200_OK: {
            "description": "Catalogs retrieved successfully",
            "content": {
                "application/json": {
                    "example": {
                        "catalogs": [
                            {"name": "catalog1", "owner": "user1"},
                            {"name": "catalog2", "owner": "user2"},
                        ],
                        "count": 2,
                    }
                }
            },
        }
    },
)
async def list_catalogs(
    request: Request,
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    List all catalogs in the workspace.

    Returns a list of all Unity Catalogs accessible to the service principal.
    """
    logger.info(
        "Listing catalogs",
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    catalogs = list_catalogs_sdk(workspace_url=workspace_url)

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "catalogs": catalogs,
            "count": len(catalogs),
        },
    )


# =============================================================================
# CATALOG BINDING CHECK
# =============================================================================


@ROUTER_CATALOG.get(
    "/catalogs/{catalog_name}/binding",
    summary="Check Catalog Workspace Binding",
    responses={
        status.HTTP_200_OK: {
            "description": "Catalog is bound and accessible",
            "content": {
                "application/json": {
                    "example": {
                        "bound": True,
                        "catalog_name": "dltshr_prod",
                        "catalog_exists": True,
                        "schema_name": "02_silver",
                        "schema_accessible": True,
                        "accessible_catalogs": ["dltshr_dev", "dltshr_prod", "hive_metastore"],
                        "diagnosis": "Catalog 'dltshr_prod' is accessible. Schema 'dltshr_prod.02_silver' is accessible.",
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Catalog not found or not bound",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "Catalog is not accessible from this workspace",
                        "bound": False,
                        "catalog_exists": False,
                        "accessible_catalogs": ["dltshr_dev", "hive_metastore"],
                        "diagnosis": "Catalog 'dltshr_prod' was not found. It either does not exist or is not bound to this workspace.",
                    }
                }
            },
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied — possible binding issue",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "Catalog exists but is not accessible — possible binding issue",
                        "bound": False,
                        "catalog_exists": True,
                        "accessible_catalogs": ["dltshr_dev", "hive_metastore"],
                        "diagnosis": "Catalog 'dltshr_prod' exists but the service principal does not have permission.",
                    }
                }
            },
        },
    },
)
async def check_catalog_binding(
    request: Request,
    catalog_name: str = Path(..., min_length=1, description="Name of the catalog to check"),
    schema_name: Optional[str] = Query(
        default=None,
        description="Optional schema name to check within the catalog (e.g. '02_silver')",
    ),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """
    Check whether a catalog and optional schema are accessible from this workspace.

    Diagnoses workspace-catalog binding issues by:
    1. Checking if the catalog can be accessed (indicates binding)
    2. Optionally checking if a schema exists within the catalog
    3. Listing all catalogs visible from the workspace for comparison

    The response includes a ``diagnosis`` field with a human-readable
    explanation of any issues found, helping identify whether the root cause
    is a missing catalog, a binding issue, or a permissions problem.

    **Parameters:**
    - `catalog_name` (path) — catalog to check
    - `schema_name` (query, optional) — schema to verify within the catalog
    """
    logger.info(
        "Checking catalog workspace binding",
        catalog_name=catalog_name,
        schema_name=schema_name,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    result = check_catalog_binding_sdk(
        workspace_url=workspace_url,
        catalog_name=catalog_name,
        schema_name=schema_name,
    )

    bound = result.get("bound", False)
    catalog_exists = result.get("catalog_exists", False)

    response_content = {
        "bound": bound,
        "catalog_name": catalog_name,
        "catalog_exists": catalog_exists,
        "schema_name": schema_name,
        "schema_accessible": result.get("schema_accessible"),
        "accessible_catalogs": result.get("accessible_catalogs", []),
        "diagnosis": result.get("diagnosis", ""),
    }

    if bound:
        logger.info("Catalog binding check passed", catalog_name=catalog_name)
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content=response_content,
        )

    if catalog_exists and not bound:
        logger.warning("Catalog exists but not accessible (binding issue)", catalog_name=catalog_name)
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "message": "Catalog exists but is not accessible — possible binding issue",
                **response_content,
            },
        )

    logger.warning("Catalog not found / not bound", catalog_name=catalog_name)
    raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail={
            "message": "Catalog is not accessible from this workspace",
            **response_content,
        },
    )


@ROUTER_CATALOG.get(
    "/catalogs/{catalog_name}/workspace-bindings",
    summary="Check Catalog Workspace Binding",
    responses={
        status.HTTP_200_OK: {
            "description": "Binding check completed",
            "content": {
                "application/json": {
                    "example": {
                        "bound": True,
                        "binding_type": "READ_WRITE",
                        "isolation_mode": "ISOLATED",
                        "catalog_name": "finance",
                        "workspace_id": 123456789,
                        "message": "Catalog 'finance' is ISOLATED and workspace 123456789 has READ_WRITE access",
                    }
                }
            },
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Invalid workspace parameter",
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Permission denied — metastore admin or catalog owner required",
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Catalog not found",
        },
    },
)
async def check_workspace_binding(
    request: Request,
    catalog_name: str = Path(
        ...,
        min_length=1,
        description="Name of the catalog to check",
    ),
    workspace: str = Query(
        ...,
        min_length=1,
        description=(
            "Target workspace — accepts a Databricks workspace URL "
            "(e.g. https://adb-123456789.19.azuredatabricks.net) or a numeric workspace ID"
        ),
    ),
    workspace_url: str = Depends(get_workspace_url),
) -> JSONResponse:
    """Check whether a catalog is bound to a specific workspace.

    Determines if the given catalog is accessible from the target workspace and
    what type of access it has:

    - **OPEN** catalogs are accessible from **all** workspaces in the metastore.
      The response will always show ``bound=true`` with ``binding_type=READ_WRITE``.
    - **ISOLATED** catalogs are only accessible from explicitly bound workspaces.
      The response shows ``bound=true/false`` and the ``binding_type``
      (``READ_WRITE`` or ``READ_ONLY``) when bound.

    The ``workspace`` query parameter accepts either a full Databricks workspace
    URL (e.g. ``https://adb-123456789.19.azuredatabricks.net``) or a plain
    numeric workspace ID (e.g. ``123456789``).

    **Permission note:** Reading workspace bindings for ISOLATED catalogs
    requires metastore admin or catalog owner privileges.
    """
    logger.info(
        "Checking catalog workspace binding",
        catalog_name=catalog_name,
        target_workspace=workspace,
    )

    result = is_catalog_bound_to_workspace_sdk(
        workspace_url=workspace_url,
        catalog_name=catalog_name,
        target_workspace=workspace,
    )

    error = result.get("error")

    if error == "invalid_workspace":
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=result["message"],
        )

    if error == "catalog_not_found":
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=result["message"],
        )

    if error in ("permission_denied", "bindings_permission_denied"):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=result["message"],
        )

    if error == "sdk_unavailable":
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=result["message"],
        )

    if error == "unexpected_error":
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=result["message"],
        )

    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content={
            "bound": result["bound"],
            "binding_type": result.get("binding_type"),
            "isolation_mode": result.get("isolation_mode"),
            "catalog_name": result["catalog_name"],
            "workspace_id": result.get("workspace_id"),
            "message": result["message"],
        },
    )
