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
from loguru import logger

ROUTER_CATALOG = APIRouter(tags=["Catalogs"])


@ROUTER_CATALOG.post(
    "/catalogs/{catalog_name}",
    summary="Create Unity Catalog and grant SP privileges",
    description=(
        "Creates the catalog (default UC storage), grants ALL PRIVILEGES to the service principal. "
        "Requires a SQL warehouse and CREATE CATALOG. Call before pipelines reference this catalog."
    ),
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
            "description": "Validation or creation failed",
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
        status.HTTP_403_FORBIDDEN: {
            "description": "Insufficient privilege to create catalog",
            "content": {
                "application/json": {
                    "example": {"detail": "Permission denied: Service principal cannot create catalog 'my_catalog'."}
                }
            },
        },
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "description": "Unexpected SDK or server error",
            "content": {"application/json": {"example": {"detail": "Unexpected error creating catalog"}}},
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
    """Create catalog in Databricks and grant privileges; optional body sets comment or external location."""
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
    summary="Get catalog existence and owner",
    description="Returns whether the catalog exists and the owner when present.",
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
    """Return catalog_name, exists, and owner (if known)."""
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
    summary="List catalogs visible to the service principal",
    description="All Unity Catalogs the credential can see in the workspace.",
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
    """Return catalogs array and count."""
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
    summary="Diagnose catalog and optional schema access from workspace",
    description=(
        "Uses the API workspace credential to verify catalog visibility, optional schema access, "
        "and lists accessible catalogs. 403 when catalog exists but is not accessible (binding)."
    ),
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
            "description": "Catalog not found or not accessible from this workspace",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Catalog is not accessible from this workspace",
                        "bound": False,
                        "catalog_name": "dltshr_prod",
                        "catalog_exists": False,
                        "schema_name": None,
                        "schema_accessible": None,
                        "accessible_catalogs": ["dltshr_dev", "hive_metastore"],
                        "diagnosis": "Catalog 'dltshr_prod' was not found or is not bound to this workspace.",
                    }
                }
            },
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Catalog exists but credential cannot access it (binding or ACL)",
            "content": {
                "application/json": {
                    "example": {
                        "message": "Catalog exists but is not accessible — possible binding issue",
                        "bound": False,
                        "catalog_name": "dltshr_prod",
                        "catalog_exists": True,
                        "schema_name": None,
                        "schema_accessible": None,
                        "accessible_catalogs": ["dltshr_dev", "hive_metastore"],
                        "diagnosis": "Catalog exists but the service principal does not have access.",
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
    """Return binding flags, optional schema check, accessible_catalogs, and diagnosis text."""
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
    summary="Check catalog isolation and binding to a target workspace",
    description=(
        "Query param `workspace` is a workspace URL or numeric ID. OPEN catalogs report bound=true; "
        "ISOLATED catalogs require an explicit binding. Metastore admin or catalog owner may be required."
    ),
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
            "description": "Invalid workspace URL or ID",
            "content": {"application/json": {"example": {"detail": "Invalid workspace: could not parse"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Cannot read bindings for this catalog",
            "content": {
                "application/json": {
                    "example": {"detail": "Permission denied: metastore admin or catalog owner required"}
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Catalog not found",
            "content": {"application/json": {"example": {"detail": "Catalog 'finance' does not exist"}}},
        },
        status.HTTP_503_SERVICE_UNAVAILABLE: {
            "description": "Databricks SDK unavailable",
            "content": {"application/json": {"example": {"detail": "Databricks SDK is not available"}}},
        },
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "description": "Unexpected SDK error",
            "content": {"application/json": {"example": {"detail": "Unexpected error checking binding"}}},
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
    """Return bound, binding_type, isolation_mode, workspace_id, and message for the target workspace."""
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
