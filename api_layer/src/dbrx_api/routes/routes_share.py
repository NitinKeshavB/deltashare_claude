import re
from typing import Optional

from databricks.sdk.service.sharing import ShareInfo
from databricks.sdk.service.sharing import UpdateSharePermissionsResponse
from dbrx_api.dependencies import get_workspace_url
from dbrx_api.dltshr.share import add_data_object_to_share
from dbrx_api.dltshr.share import add_recipients_to_share as adding_recipients_to_share
from dbrx_api.dltshr.share import all_share_asset_fqns
from dbrx_api.dltshr.share import create_share as create_share_func
from dbrx_api.dltshr.share import delete_share
from dbrx_api.dltshr.share import get_share_objects
from dbrx_api.dltshr.share import get_share_recipients
from dbrx_api.dltshr.share import get_shares
from dbrx_api.dltshr.share import list_shares_all
from dbrx_api.dltshr.share import remove_recipients_from_share as removing_recipients_from_share
from dbrx_api.dltshr.share import revoke_data_object_from_share
from dbrx_api.schemas.schemas import AddDataObjectsRequest
from dbrx_api.schemas.schemas import GetSharesQueryParams
from dbrx_api.schemas.schemas import GetSharesResponse
from fastapi import APIRouter
from fastapi import Body
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Query
from fastapi import Request
from fastapi import Response
from fastapi import status
from fastapi.responses import JSONResponse
from loguru import logger

ROUTER_SHARE = APIRouter(tags=["Shares"])


async def _sync_share_to_db(request: Request, share_name: str, workspace_url: str) -> dict:
    """Re-read Databricks share and upsert workflow DB; one retry; returns synced flag and error."""
    if not (hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None):
        return {"synced": False, "error": "No DB pool configured"}

    import asyncio

    from dbrx_api.workflow.db.repository_share import ShareRepository

    max_attempts = 2
    last_error = None

    for attempt in range(1, max_attempts + 1):
        try:
            repo = ShareRepository(request.app.state.domain_db_pool.pool)
            share_info = get_shares(share_name, workspace_url)
            if not share_info:
                return {"synced": False, "error": f"Share '{share_name}' not found in Databricks after mutation"}
            databricks_share_id = str(getattr(share_info, "id", share_name) or share_name)
            desc = ""
            if hasattr(share_info, "comment") and share_info.comment:
                desc = share_info.comment.strip()
            objects = get_share_objects(share_name=share_name, dltshr_workspace_url=workspace_url)
            actual_assets = all_share_asset_fqns(objects)
            actual_recipients = get_share_recipients(share_name=share_name, dltshr_workspace_url=workspace_url)
            await repo.create_or_upsert_from_api(
                share_name=share_name,
                databricks_share_id=databricks_share_id,
                share_assets=actual_assets,
                recipients_attached=actual_recipients,
                description=desc,
                created_by="api",
            )
            logger.info("Synced share state to workflow DB after API update", share_name=share_name)
            return {"synced": True, "error": None}
        except Exception as db_err:
            last_error = str(db_err)
            if attempt < max_attempts:
                logger.warning(
                    "DB sync failed for share (attempt %d/%d), retrying...",
                    attempt,
                    max_attempts,
                    share_name=share_name,
                    error=last_error,
                )
                await asyncio.sleep(1)
            else:
                logger.error(
                    "DB sync failed for share after %d attempts — Databricks and DB may be out of sync",
                    max_attempts,
                    share_name=share_name,
                    error=last_error,
                )

    return {"synced": False, "error": last_error}


@ROUTER_SHARE.get(
    "/shares/{share_name}",
    summary="Get share by name",
    description="Returns Databricks ShareInfo for the named Delta Sharing share.",
    responses={
        status.HTTP_200_OK: {"description": "Share metadata (ShareInfo)"},
        status.HTTP_404_NOT_FOUND: {
            "description": "Unknown share",
            "content": {"application/json": {"example": {"detail": "Share not found: finance_share"}}},
        },
    },
)
async def get_shares_by_name(
    request: Request,
    share_name: str,
    response: Response,
    workspace_url: str = Depends(get_workspace_url),
) -> ShareInfo:
    """Retrieve a Databricks Delta Sharing share by name.

    Looks up the share in the Databricks workspace specified by the
    X-Workspace-URL header and returns the full ShareInfo object from
    the Databricks SDK, including owner, comment, and creation timestamp.

    **Example request:**
    ```
    GET /api/shares/finance_share
    X-Workspace-URL: https://adb-123456789.azuredatabricks.net
    Ocp-Apim-Subscription-Key: <subscription-key>
    ```

    **Example success response (200):**
    ```json
    {
        "name": "finance_share",
        "owner": "6f3c22a1-b8e4-4d5a-9c7f-abc123def456",
        "full_name": "finance_share",
        "comment": "Monthly finance data for downstream consumers",
        "created_at": 1700000000000,
        "created_by": "6f3c22a1-b8e4-4d5a-9c7f-abc123def456"
    }
    ```

    **Example error response (404):**
    ```json
    {"detail": "Share not found: finance_share"}
    ```
    """
    logger.info("Getting share by name", share_name=share_name, workspace_url=workspace_url)
    share = get_shares(share_name=share_name, dltshr_workspace_url=workspace_url)

    if share is None:
        logger.warning(
            "Share not found",
            share_name=share_name,
            http_status=404,
            http_method=request.method,
            url_path=str(request.url.path),
        )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Share not found: {share_name}",
        )
    else:
        response.status_code = status.HTTP_200_OK
        logger.info("Share retrieved successfully", share_name=share_name, owner=share.owner)
    return share


@ROUTER_SHARE.get(
    "/shares",
    summary="List shares",
    description="Optional prefix and page_size query params; empty result yields 204 with detail body.",
    responses={
        status.HTTP_200_OK: {
            "description": "GetSharesResponse",
            "content": {
                "application/json": {
                    "example": {
                        "Message": "Fetched 1 shares!",
                        "Share": [
                            {
                                "name": "finance_share",
                                "owner": "service_principal_uuid",
                                "full_name": "finance_share",
                            }
                        ],
                    }
                }
            },
        },
        status.HTTP_204_NO_CONTENT: {
            "description": "No matching shares",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "No shares found for search criteria.",
                    }
                }
            },
        },
    },
)
async def list_shares_all_or_with_prefix(
    request: Request,
    response: Response,
    query_params: GetSharesQueryParams = Depends(),
    workspace_url: str = Depends(get_workspace_url),
):
    """List all Delta Sharing shares, optionally filtered by name prefix.

    Returns a GetSharesResponse containing a message with the count and
    a list of ShareInfo objects. When no shares match, returns 204 No
    Content with a detail body explaining the empty result.

    **Example request (all shares):**
    ```
    GET /api/shares
    X-Workspace-URL: https://adb-123456789.azuredatabricks.net
    Ocp-Apim-Subscription-Key: <subscription-key>
    ```

    **Example request (filtered by prefix):**
    ```
    GET /api/shares?prefix=finance&page_size=10
    X-Workspace-URL: https://adb-123456789.azuredatabricks.net
    Ocp-Apim-Subscription-Key: <subscription-key>
    ```

    **Example success response (200):**
    ```json
    {
        "Message": "Fetched 2 shares!",
        "Share": [
            {
                "name": "finance_share",
                "owner": "6f3c22a1-b8e4-4d5a-9c7f-abc123def456",
                "full_name": "finance_share"
            },
            {
                "name": "finance_share_emea",
                "owner": "6f3c22a1-b8e4-4d5a-9c7f-abc123def456",
                "full_name": "finance_share_emea"
            }
        ]
    }
    ```

    **Example empty response (204):**
    ```json
    {"detail": "No shares found for search criteria."}
    ```
    """
    logger.info(
        "Listing shares",
        prefix=query_params.prefix,
        page_size=query_params.page_size,
        workspace_url=workspace_url,
    )
    shares = list_shares_all(
        prefix=query_params.prefix,
        max_results=query_params.page_size,
        dltshr_workspace_url=workspace_url,
    )

    if len(shares) == 0:
        logger.info("No shares found", prefix=query_params.prefix)
        return JSONResponse(
            status_code=status.HTTP_204_NO_CONTENT, content={"detail": "No shares found for search criteria."}
        )

    response.status_code = status.HTTP_200_OK
    message = f"Fetched {len(shares)} shares!"
    logger.info("Shares retrieved successfully", count=len(shares), prefix=query_params.prefix)
    return GetSharesResponse(Message=message, Share=shares)


@ROUTER_SHARE.delete(
    "/shares/{share_name}",
    summary="Delete share",
    description="Databricks delete plus soft-delete workflow DB rows when configured. Response body uses lowercase message.",
    responses={
        status.HTTP_404_NOT_FOUND: {
            "description": "Share not found",
            "content": {"application/json": {"example": {"detail": "Share not found: finance_share"}}},
        },
        status.HTTP_200_OK: {
            "description": "Deleted",
            "content": {"application/json": {"example": {"message": "Deleted Share successfully!"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Not owner",
            "content": {
                "application/json": {
                    "example": {"detail": "Permission denied to delete share as user is not the owner: finance_share"}
                }
            },
        },
    },
)
async def delete_share_by_name(
    request: Request,
    share_name: str,
    workspace_url: str = Depends(get_workspace_url),
):
    """Delete a Delta Sharing share by name.

    Performs a hard delete of the share in the Databricks workspace. If a
    workflow database pool is configured, all matching share records are
    soft-deleted in the domain database after the Databricks deletion
    succeeds. The Databricks deletion is the authoritative operation; a
    DB soft-delete failure is logged but does not change the HTTP response.

    **Example request:**
    ```
    DELETE /api/shares/finance_share
    X-Workspace-URL: https://adb-123456789.azuredatabricks.net
    Ocp-Apim-Subscription-Key: <subscription-key>
    ```

    **Example success response (200):**
    ```json
    {"message": "Deleted Share successfully!"}
    ```

    **Example error response (404):**
    ```json
    {"detail": "Share not found: finance_share"}
    ```

    **Example error response (403):**
    ```json
    {"detail": "Permission denied to delete share as user is not the owner: finance_share"}
    ```
    """
    logger.info(
        "Deleting share",
        share_name=share_name,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )
    share = get_shares(share_name, workspace_url)
    if share:
        res = delete_share(share_name=share_name, dltshr_workspace_url=workspace_url)
        if isinstance(res, str) and ("User is not an owner of Share" in res):
            logger.warning(
                "Permission denied to delete share",
                share_name=share_name,
                error=res,
                http_status=403,
                http_method=request.method,
                url_path=str(request.url.path),
            )
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Permission denied to delete share as user is not the owner: {share_name}",
            )
        elif isinstance(res, str) and "not found" in res:
            logger.warning(
                "Share not found for deletion",
                share_name=share_name,
                error=res,
                http_status=404,
                http_method=request.method,
                url_path=str(request.url.path),
            )
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Share not found: {share_name}",
            )
        else:
            logger.info("Share deleted successfully", share_name=share_name, status_code=status.HTTP_200_OK)
            if hasattr(request.app.state, "domain_db_pool") and request.app.state.domain_db_pool is not None:
                try:
                    from dbrx_api.workflow.db.repository_share import ShareRepository

                    repo = ShareRepository(request.app.state.domain_db_pool.pool)
                    records = await repo.list_by_share_name(share_name)
                    for rec in records:
                        await repo.soft_delete(
                            rec["share_id"],
                            deleted_by="api",
                            deletion_reason="Deleted via API (delete share by name)",
                            request_source="api",
                        )
                    if records:
                        logger.info(
                            "Soft-deleted share records in data model",
                            share_name=share_name,
                            count=len(records),
                        )
                except Exception as db_err:
                    logger.warning(
                        "Failed to soft-delete share in data model (Databricks delete succeeded)",
                        share_name=share_name,
                        error=str(db_err),
                    )
            return JSONResponse(
                status_code=status.HTTP_200_OK,
                content={"message": "Deleted Share successfully!"},
            )
    logger.warning(
        "Share not found for deletion",
        share_name=share_name,
        http_status=404,
        http_method=request.method,
        url_path=str(request.url.path),
    )
    raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=f"Share not found: {share_name}",
    )


@ROUTER_SHARE.post(
    "/shares/{share_name:path}",
    summary="Create share",
    description="Query: description (required), optional storage_root. Returns ShareInfo; X-DB-Sync-Status on workflow sync failure.",
    responses={
        status.HTTP_201_CREATED: {
            "description": "ShareInfo body",
            "content": {
                "application/json": {
                    "example": {
                        "name": "finance_share",
                        "owner": "service_principal_uuid",
                        "full_name": "finance_share",
                        "comment": "optional",
                    }
                }
            },
        },
        status.HTTP_409_CONFLICT: {
            "description": "Name taken",
            "content": {"application/json": {"example": {"detail": "Share already exists: finance_share"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Validation or Databricks name error",
            "content": {
                "application/json": {
                    "example": {"detail": "Share name must be provided and cannot be empty."},
                }
            },
        },
    },
)
async def create_share(
    request: Request,
    response: Response,
    share_name: str,
    description: str,
    storage_root: Optional[str] = Query(
        default=None,
        description="Optional storage root URL for the share. Leave empty or omit to use default storage.",
    ),
    workspace_url: str = Depends(get_workspace_url),
) -> ShareInfo:
    """Create a new Delta Sharing share in the Databricks workspace.

    Validates the share name format (alphanumeric, underscores, hyphens
    only), checks for name conflicts, then creates the share via the
    Databricks SDK. On success, syncs the new share state to the workflow
    database via _sync_share_to_db(). If the DB sync fails after the
    Databricks share is created, an X-DB-Sync-Status: failed header is
    set on the response.

    **Example request:**
    ```
    POST /api/shares/finance_share?description=Monthly+finance+data+for+downstream+consumers
    X-Workspace-URL: https://adb-123456789.azuredatabricks.net
    Ocp-Apim-Subscription-Key: <subscription-key>
    ```

    **Example request (with storage root):**
    ```
    POST /api/shares/finance_share?description=Finance+data&storage_root=abfss://container@account.dfs.core.windows.net/shares
    X-Workspace-URL: https://adb-123456789.azuredatabricks.net
    Ocp-Apim-Subscription-Key: <subscription-key>
    ```

    **Example success response (201):**
    ```json
    {
        "name": "finance_share",
        "owner": "6f3c22a1-b8e4-4d5a-9c7f-abc123def456",
        "full_name": "finance_share",
        "comment": "Monthly finance data for downstream consumers",
        "created_at": 1700000000000,
        "created_by": "6f3c22a1-b8e4-4d5a-9c7f-abc123def456"
    }
    ```

    **Example error response (409):**
    ```json
    {"detail": "Share already exists: finance_share"}
    ```

    **Example error response (400):**
    ```json
    {"detail": "Share name must be provided and cannot be empty."}
    ```
    """
    # Convert empty string to None for storage_root
    if storage_root is not None and storage_root.strip() == "":
        storage_root = None

    logger.info(
        "Creating share",
        share_name=share_name,
        description=description,
        storage_root=storage_root,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )

    if not share_name or not share_name.strip():
        logger.warning("Invalid share creation request - empty share name")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Share name must be provided and cannot be empty.",
        )

    # Validate share name format
    if not re.match(r"^[a-zA-Z0-9_-]+$", share_name):
        logger.warning("Invalid share name format", share_name=share_name)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(
                "Invalid share name - Valid names must contain only "
                "alphanumeric characters, underscores, and hyphens, and "
                "cannot contain spaces, periods, forward slashes, or "
                f"control characters: {share_name}"
            ),
        )

    share_resp = get_shares(share_name, workspace_url)

    if share_resp:
        logger.warning("Share already exists", share_name=share_name)
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Share already exists: {share_name}",
        )

    share_resp = create_share_func(
        share_name=share_name,
        description=description,
        storage_root=storage_root,
        dltshr_workspace_url=workspace_url,
    )

    if isinstance(share_resp, str) and ("is not a valid name" in share_resp):
        logger.error("Share creation failed - invalid name", share_name=share_name, error=share_resp)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(
                f"Invalid share name - Valid names must contain only "
                f"alphanumeric characters and underscores, and cannot "
                f"contain spaces, periods, forward slashes, or control "
                f"character: {share_name}"
            ),
        )

    response.status_code = status.HTTP_201_CREATED
    logger.info("Share created successfully", share_name=share_name, owner=share_resp.owner)
    sync_result = await _sync_share_to_db(request, share_name, workspace_url)
    if not sync_result.get("synced"):
        response.headers["X-DB-Sync-Status"] = "failed"
    return share_resp


@ROUTER_SHARE.put(
    "/shares/{share_name}/dataobject/add",
    summary="Add tables, views, or schemas to share",
    description="Body: AddDataObjectsRequest. Updates ShareInfo; X-DB-Sync-Status if domain sync fails.",
    responses={
        status.HTTP_200_OK: {"description": "Updated ShareInfo"},
        status.HTTP_404_NOT_FOUND: {
            "description": "Share or asset missing",
            "content": {"application/json": {"example": {"detail": "Share not found: finance_share"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Invalid payload or generic failure",
            "content": {"application/json": {"example": {"detail": "No data objects provided in request"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Not allowed",
            "content": {"application/json": {"example": {"detail": "Permission denied"}}},
        },
        status.HTTP_409_CONFLICT: {
            "description": "Object already in share",
            "content": {"application/json": {"example": {"detail": "Data object already exists in share"}}},
        },
    },
)
async def add_data_objects_to_share(
    request: Request,
    share_name: str,
    response: Response,
    objects_to_add: AddDataObjectsRequest = Body(
        ...,
        examples=[
            {
                "tables": ["catalog.schema.table1", "catalog.schema.table2"],
                "views": ["catalog.schema.view1"],
                "schemas": ["catalog.schema"],
            }
        ],
    ),
    workspace_url: str = Depends(get_workspace_url),
) -> ShareInfo:
    """Add data objects (tables, views, or schemas) to an existing share.

    Accepts a JSON body listing fully-qualified names (3-tier: catalog.schema.object
    for tables/views, 2-tier: catalog.schema for schemas) to attach to the share.
    Each object is added via the Databricks SDK using SharedDataObjectUpdateAction.ADD.
    Object types (TABLE, VIEW, SCHEMA) are inferred from the request field names.
    If the DB sync fails after the Databricks operation succeeds, an
    X-DB-Sync-Status: failed header is set on the response.

    **Example request:**
    ```
    PUT /api/shares/finance_share/dataobject/add
    X-Workspace-URL: https://adb-123456789.azuredatabricks.net
    Ocp-Apim-Subscription-Key: <subscription-key>
    Content-Type: application/json

    {
        "tables": ["prod_catalog.sales.orders", "prod_catalog.sales.invoices"],
        "views": ["prod_catalog.sales.revenue_summary"],
        "schemas": ["prod_catalog.marketing"]
    }
    ```

    **Example success response (200):**
    ```json
    {
        "name": "finance_share",
        "owner": "6f3c22a1-b8e4-4d5a-9c7f-abc123def456",
        "objects": [
            {"name": "prod_catalog.sales.orders", "data_object_type": "TABLE"},
            {"name": "prod_catalog.sales.invoices", "data_object_type": "TABLE"},
            {"name": "prod_catalog.sales.revenue_summary", "data_object_type": "VIEW"},
            {"name": "prod_catalog.marketing", "data_object_type": "SCHEMA"}
        ]
    }
    ```

    **Example error response (404):**
    ```json
    {"detail": "Share not found: finance_share"}
    ```

    **Example error response (409):**
    ```json
    {"detail": "Data object already exists in share"}
    ```

    **Example error response (400):**
    ```json
    {"detail": "No data objects provided in request"}
    ```
    """
    logger.info(
        "Adding data objects to share",
        share_name=share_name,
        tables=objects_to_add.tables,
        views=objects_to_add.views,
        schemas=objects_to_add.schemas,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )
    share = get_shares(share_name, workspace_url)

    if not share:
        logger.warning(
            "Share not found for adding data objects",
            share_name=share_name,
            http_status=404,
            http_method=request.method,
            url_path=str(request.url.path),
        )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Share not found: {share_name}",
        )

    result = add_data_object_to_share(
        share_name=share_name,
        objects_to_add=objects_to_add.model_dump(),
        dltshr_workspace_url=workspace_url,
    )

    # Handle error responses (string messages)
    if isinstance(result, str):
        if "already exists" in result:
            logger.warning(
                "Data object already exists in share",
                share_name=share_name,
                error=result,
                http_status=409,
                http_method=request.method,
                url_path=str(request.url.path),
            )
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=result,
            )
        elif "Permission denied" in result:
            logger.warning(
                "Permission denied to add data objects",
                share_name=share_name,
                error=result,
                http_status=403,
                http_method=request.method,
                url_path=str(request.url.path),
            )
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=result,
            )
        elif "not found" in result or "does not exist" in result:
            logger.warning(
                "Data object not found",
                share_name=share_name,
                error=result,
                http_status=404,
                http_method=request.method,
                url_path=str(request.url.path),
            )
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=result,
            )
        elif "No data objects provided" in result:
            logger.warning(
                "No data objects provided",
                share_name=share_name,
                http_status=400,
                http_method=request.method,
                url_path=str(request.url.path),
            )
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )
        elif "Cannot add schemas" in result or "Invalid parameter" in result:
            logger.error(
                "Invalid parameter for adding data objects",
                share_name=share_name,
                error=result,
                http_status=400,
                http_method=request.method,
                url_path=str(request.url.path),
            )
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )
        else:
            logger.error(
                "Failed to add data objects to share",
                share_name=share_name,
                error=result,
                http_status=400,
                http_method=request.method,
                url_path=str(request.url.path),
            )
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )

    response.status_code = status.HTTP_200_OK
    logger.info("Data objects added successfully to share", share_name=share_name)
    sync_result = await _sync_share_to_db(request, share_name, workspace_url)
    if not sync_result.get("synced"):
        response.headers["X-DB-Sync-Status"] = "failed"
    return result


@ROUTER_SHARE.put(
    "/shares/{share_name}/dataobject/revoke",
    summary="Revoke tables, views, or schemas from share",
    description="Same body shape as add. X-DB-Sync-Status if domain sync fails.",
    responses={
        status.HTTP_200_OK: {"description": "Updated ShareInfo"},
        status.HTTP_404_NOT_FOUND: {
            "description": "Share or object missing",
            "content": {"application/json": {"example": {"detail": "Share not found: finance_share"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Validation error",
            "content": {"application/json": {"example": {"detail": "No data objects provided in request"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Not owner",
            "content": {"application/json": {"example": {"detail": "Permission denied"}}},
        },
    },
)
async def revoke_data_objects_from_share(
    request: Request,
    share_name: str,
    response: Response,
    objects_to_revoke: AddDataObjectsRequest = Body(
        ...,
        examples=[
            {
                "tables": ["catalog.schema.table1", "catalog.schema.table2"],
                "views": ["catalog.schema.view1"],
                "schemas": ["catalog.schema"],
            }
        ],
    ),
    workspace_url: str = Depends(get_workspace_url),
) -> ShareInfo:
    """Revoke (remove) data objects from an existing share.

    Accepts the same JSON body shape as the add endpoint, listing
    fully-qualified names for tables, views, and schemas to remove.
    Each object is removed via the Databricks SDK using
    SharedDataObjectUpdateAction.REMOVE. If the DB sync fails after the
    Databricks operation succeeds, an X-DB-Sync-Status: failed header is
    set on the response.

    **Example request:**
    ```
    PUT /api/shares/finance_share/dataobject/revoke
    X-Workspace-URL: https://adb-123456789.azuredatabricks.net
    Ocp-Apim-Subscription-Key: <subscription-key>
    Content-Type: application/json

    {
        "tables": ["prod_catalog.sales.orders"],
        "views": ["prod_catalog.sales.revenue_summary"],
        "schemas": []
    }
    ```

    **Example success response (200):**
    ```json
    {
        "name": "finance_share",
        "owner": "6f3c22a1-b8e4-4d5a-9c7f-abc123def456",
        "objects": [
            {"name": "prod_catalog.sales.invoices", "data_object_type": "TABLE"}
        ]
    }
    ```

    **Example error response (404):**
    ```json
    {"detail": "Share not found: finance_share"}
    ```

    **Example error response (403):**
    ```json
    {"detail": "Permission denied"}
    ```

    **Example error response (400):**
    ```json
    {"detail": "No data objects provided in request"}
    ```
    """
    logger.info(
        "Revoking data objects from share",
        share_name=share_name,
        tables=objects_to_revoke.tables,
        views=objects_to_revoke.views,
        schemas=objects_to_revoke.schemas,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )
    share = get_shares(share_name, workspace_url)

    if not share:
        logger.warning("Share not found for revoking data objects", share_name=share_name)
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Share not found: {share_name}",
        )

    result = revoke_data_object_from_share(
        share_name=share_name,
        objects_to_revoke=objects_to_revoke.model_dump(),
        dltshr_workspace_url=workspace_url,
    )

    # Handle error responses (string messages)
    if isinstance(result, str):
        if "Permission denied" in result or "User is not an owner" in result:
            logger.warning("Permission denied to revoke data objects", share_name=share_name, error=result)
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=result,
            )
        elif "not found" in result or "does not exist" in result:
            logger.warning("Data object not found for revocation", share_name=share_name, error=result)
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=result,
            )
        elif "No data objects provided" in result:
            logger.warning("No data objects provided for revocation", share_name=share_name)
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )
        elif "Cannot remove schemas" in result or "Invalid parameter" in result:
            logger.error("Invalid parameter for revoking data objects", share_name=share_name, error=result)
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )
        else:
            logger.error("Failed to revoke data objects from share", share_name=share_name, error=result)
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )

    response.status_code = status.HTTP_200_OK
    logger.info("Data objects revoked successfully from share", share_name=share_name)
    sync_result = await _sync_share_to_db(request, share_name, workspace_url)
    if not sync_result.get("synced"):
        response.headers["X-DB-Sync-Status"] = "failed"
    return result


@ROUTER_SHARE.put(
    "/shares/{share_name}/recipients/add",
    summary="Grant recipient access to share",
    description="Query recipient_name. Returns UpdateSharePermissionsResponse; X-DB-Sync-Status on sync failure.",
    responses={
        status.HTTP_200_OK: {
            "description": "Permissions updated",
            "content": {
                "application/json": {
                    "example": {
                        "privilege_assignments": [],
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Unknown share or recipient",
            "content": {"application/json": {"example": {"detail": "Recipient not found"}}},
        },
        status.HTTP_409_CONFLICT: {
            "description": "Already granted",
            "content": {"application/json": {"example": {"detail": "Recipient already has access"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Not owner",
            "content": {"application/json": {"example": {"detail": "Permission denied"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Other SDK error",
            "content": {"application/json": {"example": {"detail": "Failed to add recipient"}}},
        },
    },
)
async def add_recipient_to_share(
    share_name: str,
    recipient_name: str,
    request: Request,
    response: Response,
    workspace_url: str = Depends(get_workspace_url),
) -> UpdateSharePermissionsResponse:
    """Grant a recipient SELECT access to a share.

    Adds the named recipient to the share's permission list in Databricks
    by granting the SELECT privilege. The recipient must already exist as
    a Databricks sharing recipient (D2D or D2O). If the DB sync fails
    after the Databricks operation succeeds, an X-DB-Sync-Status: failed
    header is set on the response.

    **Example request:**
    ```
    PUT /api/shares/finance_share/recipients/add?recipient_name=acme_corp_recipient
    X-Workspace-URL: https://adb-123456789.azuredatabricks.net
    Ocp-Apim-Subscription-Key: <subscription-key>
    ```

    **Example success response (200):**
    ```json
    {
        "privilege_assignments": []
    }
    ```

    **Example error response (404):**
    ```json
    {"detail": "Recipient not found"}
    ```

    **Example error response (409):**
    ```json
    {"detail": "Recipient already has access"}
    ```

    **Example error response (403):**
    ```json
    {"detail": "Permission denied"}
    ```
    """
    logger.info(
        "Adding recipient to share",
        share_name=share_name,
        recipient_name=recipient_name,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )
    # Call SDK function directly
    result = adding_recipients_to_share(
        dltshr_workspace_url=workspace_url,
        share_name=share_name,
        recipient_name=recipient_name,
    )

    # Handle error responses (string messages from SDK)
    if isinstance(result, str):
        result_lower = result.lower()
        if "already has" in result_lower or "already exists" in result_lower:
            logger.warning(
                "Recipient already has access to share", share_name=share_name, recipient_name=recipient_name
            )
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=result,
            )
        elif "Permission denied" in result or "not an owner" in result:
            logger.warning("Permission denied to add recipient to share", share_name=share_name, error=result)
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=result,
            )
        elif "not found" in result or "does not exist" in result:
            logger.warning(
                "Share or recipient not found", share_name=share_name, recipient_name=recipient_name, error=result
            )
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=result,
            )
        else:
            logger.error(
                "Failed to add recipient to share", share_name=share_name, recipient_name=recipient_name, error=result
            )
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )

    # Success - return UpdateSharePermissionsResponse object
    response.status_code = status.HTTP_200_OK
    logger.info("Recipient added successfully to share", share_name=share_name, recipient_name=recipient_name)
    sync_result = await _sync_share_to_db(request, share_name, workspace_url)
    if not sync_result.get("synced"):
        response.headers["X-DB-Sync-Status"] = "failed"
    return result


@ROUTER_SHARE.put(
    "/shares/{share_name}/recipients/remove",
    summary="Revoke recipient access to share",
    description="Query recipient_name. X-DB-Sync-Status if workflow sync fails.",
    responses={
        status.HTTP_200_OK: {
            "description": "Permissions updated",
            "content": {
                "application/json": {
                    "example": {
                        "privilege_assignments": [],
                    }
                }
            },
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Share, recipient, or no access",
            "content": {"application/json": {"example": {"detail": "Recipient does not have access"}}},
        },
        status.HTTP_403_FORBIDDEN: {
            "description": "Not owner",
            "content": {"application/json": {"example": {"detail": "Permission denied"}}},
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Removal failed",
            "content": {"application/json": {"example": {"detail": "Failed to remove recipient"}}},
        },
    },
)
async def remove_recipients_from_share(
    share_name: str,
    recipient_name: str,
    request: Request,
    response: Response,
    workspace_url: str = Depends(get_workspace_url),
) -> UpdateSharePermissionsResponse:
    """Revoke a recipient's SELECT access from a share.

    Removes the named recipient from the share's permission list in
    Databricks by revoking the SELECT privilege. After revocation the
    recipient can no longer query any data objects in the share. If the
    DB sync fails after the Databricks operation succeeds, an
    X-DB-Sync-Status: failed header is set on the response.

    **Example request:**
    ```
    PUT /api/shares/finance_share/recipients/remove?recipient_name=acme_corp_recipient
    X-Workspace-URL: https://adb-123456789.azuredatabricks.net
    Ocp-Apim-Subscription-Key: <subscription-key>
    ```

    **Example success response (200):**
    ```json
    {
        "privilege_assignments": []
    }
    ```

    **Example error response (404):**
    ```json
    {"detail": "Recipient does not have access"}
    ```

    **Example error response (403):**
    ```json
    {"detail": "Permission denied"}
    ```

    **Example error response (400):**
    ```json
    {"detail": "Failed to remove recipient"}
    ```
    """
    logger.info(
        "Removing recipient from share",
        share_name=share_name,
        recipient_name=recipient_name,
        method=request.method,
        path=request.url.path,
        workspace_url=workspace_url,
    )
    # Call SDK function directly
    result = removing_recipients_from_share(
        dltshr_workspace_url=workspace_url,
        share_name=share_name,
        recipient_name=recipient_name,
    )

    # Handle error responses (string messages from SDK)
    if isinstance(result, str):
        result.lower()
        if "Permission denied" in result or "not an owner" in result:
            logger.warning("Permission denied to remove recipient from share", share_name=share_name, error=result)
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=result,
            )
        elif "not found" in result or "does not exist" in result or "does not have access" in result:
            logger.warning(
                "Share or recipient not found", share_name=share_name, recipient_name=recipient_name, error=result
            )
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=result,
            )
        else:
            logger.error(
                "Failed to remove recipient from share",
                share_name=share_name,
                recipient_name=recipient_name,
                error=result,
            )
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=result,
            )

    # Success - return UpdateSharePermissionsResponse object
    response.status_code = status.HTTP_200_OK
    logger.info("Recipient removed successfully from share", share_name=share_name, recipient_name=recipient_name)
    sync_result = await _sync_share_to_db(request, share_name, workspace_url)
    if not sync_result.get("synced"):
        response.headers["X-DB-Sync-Status"] = "failed"
    return result
