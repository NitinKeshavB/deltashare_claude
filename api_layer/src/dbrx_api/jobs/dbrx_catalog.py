"""Module for managing Databricks Unity Catalogs."""

import re
from datetime import datetime
from datetime import timezone

try:
    from databricks.sdk import WorkspaceClient

    DATABRICKS_SDK_AVAILABLE = True
except ImportError:
    DATABRICKS_SDK_AVAILABLE = False

from dbrx_api.dbrx_auth.token_gen import get_auth_token
from dbrx_api.monitoring.logger import logger


def create_catalog(
    workspace_url: str,
    catalog_name: str,
    comment: str = "Catalog created via Delta Share API",
    external_location: str = None,
) -> dict:
    """
    Create a Unity Catalog with optional external location.

    Args:
        workspace_url: Databricks workspace URL
        catalog_name: Name of the catalog to create
        comment: Optional comment for the catalog
        external_location: Optional external location name (must exist in Unity Catalog)

    Returns:
        dict with 'success' (bool), 'message' (str), 'created' (bool)

    Example:
        >>> result = create_catalog(
        ...     workspace_url="https://adb-123.azuredatabricks.net",
        ...     catalog_name="my_catalog",
        ...     comment="My catalog",
        ...     external_location="my_external_location"
        ... )
        >>> print(result)
        {'success': True, 'message': 'Catalog created...', 'created': True}
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return {
            "success": False,
            "message": "Databricks SDK is not available",
            "created": False,
        }

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)

        # Check if catalog already exists
        try:
            catalog = w_client.catalogs.get(name=catalog_name)
            logger.info(
                "Catalog already exists",
                catalog=catalog_name,
                owner=catalog.owner if catalog else None,
            )
            return {
                "success": False,
                "message": f"Catalog '{catalog_name}' already exists",
                "created": False,
            }
        except Exception as e:
            error_msg = str(e).lower()
            if (
                "does not exist" not in error_msg
                and "not found" not in error_msg
                and "catalog_not_found" not in error_msg
            ):
                # Different error (permissions, etc.)
                logger.error(
                    "Error checking catalog",
                    catalog=catalog_name,
                    error=str(e),
                )
                return {
                    "success": False,
                    "message": f"Error accessing catalog '{catalog_name}': {str(e)}",
                    "created": False,
                }

        # Catalog doesn't exist, create it
        logger.info("Catalog does not exist, creating it", catalog=catalog_name)

        # Prepare storage_root parameter
        storage_root = None
        if external_location:
            # Look up the external location to get its storage path
            try:
                ext_loc = w_client.external_locations.get(name=external_location)
                storage_root = ext_loc.url
                logger.info(
                    "Retrieved external location details",
                    external_location=external_location,
                    storage_url=storage_root,
                )
            except Exception as ext_loc_error:
                error_msg = str(ext_loc_error).lower()
                if "does not exist" in error_msg or "not found" in error_msg:
                    logger.error(
                        "External location not found",
                        external_location=external_location,
                    )
                    return {
                        "success": False,
                        "message": (
                            f"External location '{external_location}' does not exist. "
                            f"Please create the external location first or use a different one."
                        ),
                        "created": False,
                    }
                else:
                    logger.error(
                        "Failed to retrieve external location",
                        external_location=external_location,
                        error=str(ext_loc_error),
                    )
                    return {
                        "success": False,
                        "message": f"Failed to access external location '{external_location}': {str(ext_loc_error)}",
                        "created": False,
                    }

        # Create catalog using Databricks SDK
        try:
            logger.info(
                "Creating catalog via SDK",
                catalog=catalog_name,
                storage_root=storage_root,
                comment=comment,
            )

            w_client.catalogs.create(
                name=catalog_name,
                comment=comment,
                storage_root=storage_root,
            )

            logger.info(
                "Catalog created successfully via SDK",
                catalog=catalog_name,
            )

            # Verify catalog was created
            try:
                catalog = w_client.catalogs.get(name=catalog_name)
                logger.info(
                    "Catalog creation verified",
                    catalog=catalog_name,
                    owner=catalog.owner if catalog else None,
                )
            except Exception as verify_error:
                logger.warning(
                    "Catalog verification check failed but catalog may exist",
                    catalog=catalog_name,
                    error=str(verify_error),
                )

        except Exception as create_error:
            error_msg = str(create_error)
            error_lower = error_msg.lower()

            logger.error(
                "Failed to create catalog via SDK",
                catalog=catalog_name,
                error=error_msg,
            )

            # Provide specific error messages
            if "permission" in error_lower or "forbidden" in error_lower or "unauthorized" in error_lower:
                return {
                    "success": False,
                    "message": (
                        f"Permission denied: Service principal does not have permission to create catalog "
                        f"'{catalog_name}'. Please ensure the service principal has 'CREATE CATALOG' privilege."
                    ),
                    "created": False,
                }
            elif "storage" in error_lower or "location" in error_lower:
                return {
                    "success": False,
                    "message": (
                        f"Storage configuration error while creating catalog '{catalog_name}': {error_msg}. "
                        f"Please check the Unity Catalog metastore configuration and external location."
                    ),
                    "created": False,
                }
            elif "already exists" in error_lower:
                return {
                    "success": False,
                    "message": f"Catalog '{catalog_name}' already exists",
                    "created": False,
                }
            else:
                return {
                    "success": False,
                    "message": f"Failed to create catalog '{catalog_name}': {error_msg}",
                    "created": False,
                }

        # Catalog created successfully
        # When created by service principal, it becomes the owner with full privileges
        try:
            from dbrx_api.settings import Settings

            _settings = Settings()
            _client_id = _settings.client_id
        except Exception:
            _client_id = "(unknown)"
        logger.info(
            "Catalog created successfully, service principal is owner",
            catalog=catalog_name,
            service_principal=_client_id,
        )

        return {
            "success": True,
            "message": f"Catalog '{catalog_name}' created and ready",
            "created": True,
        }

    except Exception as e:
        logger.error(
            "Unexpected error in create_catalog",
            catalog=catalog_name,
            error=str(e),
        )
        return {
            "success": False,
            "message": f"Unexpected error creating catalog: {str(e)}",
            "created": False,
        }


def get_catalog(workspace_url: str, catalog_name: str) -> dict:
    """
    Get catalog information.

    Args:
        workspace_url: Databricks workspace URL
        catalog_name: Name of the catalog

    Returns:
        dict with 'exists' (bool), 'owner' (str), 'message' (str)
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return {"exists": False, "message": "Databricks SDK is not available"}

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)

        try:
            catalog = w_client.catalogs.get(name=catalog_name)
            logger.info(
                "Catalog found",
                catalog=catalog_name,
                owner=catalog.owner if catalog else None,
            )
            return {
                "exists": True,
                "owner": catalog.owner if catalog else None,
                "message": f"Catalog '{catalog_name}' exists",
            }
        except Exception as e:
            error_msg = str(e).lower()
            if "does not exist" in error_msg or "not found" in error_msg or "catalog_not_found" in error_msg:
                logger.info("Catalog not found", catalog=catalog_name)
                return {
                    "exists": False,
                    "message": f"Catalog '{catalog_name}' does not exist",
                }
            else:
                logger.error("Error checking catalog", catalog=catalog_name, error=str(e))
                return {
                    "exists": False,
                    "message": f"Error checking catalog '{catalog_name}': {str(e)}",
                }

    except Exception as e:
        logger.error(
            "Unexpected error in get_catalog",
            catalog=catalog_name,
            error=str(e),
        )
        return {
            "exists": False,
            "message": f"Unexpected error checking catalog: {str(e)}",
        }


def list_catalogs(workspace_url: str) -> list:
    """
    List all catalogs in the workspace.

    Args:
        workspace_url: Databricks workspace URL

    Returns:
        List of catalog dictionaries with 'name' and 'owner'
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return []

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)

        catalogs = []
        for catalog in w_client.catalogs.list():
            catalogs.append(
                {
                    "name": catalog.name,
                    "owner": catalog.owner if catalog.owner else None,
                }
            )

        logger.info("Listed catalogs", count=len(catalogs))
        return catalogs

    except Exception as e:
        logger.error("Error listing catalogs", error=str(e))
        return []


def delete_catalog(workspace_url: str, catalog_name: str) -> str | None:
    """
    Delete a Unity Catalog.

    Args:
        workspace_url: Databricks workspace URL
        catalog_name: Name of the catalog to delete

    Returns:
        None on success, error message string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return "Databricks SDK is not available"

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)

        # Check if catalog exists first
        try:
            w_client.catalogs.get(name=catalog_name)
        except Exception as e:
            error_msg = str(e).lower()
            if "does not exist" in error_msg or "not found" in error_msg or "catalog_not_found" in error_msg:
                return f"Catalog '{catalog_name}' not found"
            else:
                return f"Error accessing catalog '{catalog_name}': {str(e)}"

        # Delete the catalog
        try:
            w_client.catalogs.delete(name=catalog_name, force=True)
            logger.info("Catalog deleted successfully", catalog=catalog_name)
            return None
        except Exception as delete_error:
            error_msg = str(delete_error).lower()
            if "permission" in error_msg or "forbidden" in error_msg:
                return f"Permission denied to delete catalog '{catalog_name}'"
            else:
                return f"Failed to delete catalog '{catalog_name}': {str(delete_error)}"

    except Exception as e:
        logger.error(
            "Unexpected error in delete_catalog",
            catalog=catalog_name,
            error=str(e),
        )
        return f"Unexpected error deleting catalog: {str(e)}"


def check_catalog_binding(
    workspace_url: str,
    catalog_name: str,
    schema_name: str | None = None,
) -> dict:
    """
    Check whether a catalog (and optionally a schema) is accessible from this workspace.

    Performs a series of checks to diagnose binding/access issues:
    1. Attempts to access the catalog via ``w_client.catalogs.get``
    2. If ``schema_name`` is provided, attempts ``w_client.schemas.get``
    3. Lists all catalogs visible from this workspace for diagnostic context

    Error parsing distinguishes between:
    - Not-found / not-bound (catalog does not exist or is not bound to workspace)
    - Permission denied (catalog may exist but SP lacks access)
    - Other errors (returned raw for debugging)

    Args:
        workspace_url: Databricks workspace URL
        catalog_name: Name of the catalog to check
        schema_name: Optional schema name to check within the catalog

    Returns:
        dict with keys: bound, catalog_exists, schema_accessible,
        accessible_catalogs, message, diagnosis
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return {
            "bound": False,
            "catalog_exists": False,
            "schema_accessible": None,
            "accessible_catalogs": [],
            "message": "Databricks SDK is not available",
            "diagnosis": "Databricks SDK is not installed",
        }

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)

        accessible_catalogs: list[str] = []
        try:
            accessible_catalogs = [c.name for c in w_client.catalogs.list() if c.name]
        except Exception as list_err:
            logger.warning("Could not list catalogs for diagnosis", error=str(list_err))

        catalog_exists = False
        bound = False
        schema_accessible: bool | None = None
        diagnosis = ""

        try:
            catalog = w_client.catalogs.get(name=catalog_name)
            catalog_exists = True
            bound = True
            owner = catalog.owner if catalog else None
            logger.info("Catalog is accessible (bound)", catalog=catalog_name, owner=owner)
            diagnosis = f"Catalog '{catalog_name}' is accessible from this workspace."
        except Exception as cat_err:
            error_msg = str(cat_err).lower()
            if "does not exist" in error_msg or "not found" in error_msg or "catalog_not_found" in error_msg:
                catalog_exists = False
                bound = False
                if catalog_name.lower() in [c.lower() for c in accessible_catalogs]:
                    diagnosis = (
                        f"Catalog '{catalog_name}' appears in the catalog list but could not be accessed. "
                        f"This may indicate a partial binding or permission issue."
                    )
                else:
                    diagnosis = (
                        f"Catalog '{catalog_name}' was not found. It either does not exist or is not "
                        f"bound to this workspace. Catalogs accessible from this workspace: "
                        f"{', '.join(accessible_catalogs) if accessible_catalogs else '(none)'}."
                    )
            elif "permission" in error_msg or "forbidden" in error_msg or "unauthorized" in error_msg:
                catalog_exists = True
                bound = False
                diagnosis = (
                    f"Catalog '{catalog_name}' exists but the service principal does not have "
                    f"permission to access it. This is likely a workspace-catalog binding issue. "
                    f"Verify that the catalog is bound to this workspace and that the service "
                    f"principal has USE CATALOG privilege."
                )
            else:
                diagnosis = f"Unexpected error accessing catalog '{catalog_name}': {str(cat_err)}"
            logger.warning(
                "Catalog binding check failed",
                catalog=catalog_name,
                error=str(cat_err),
                diagnosis=diagnosis,
            )

        if bound and schema_name:
            full_schema = f"{catalog_name}.{schema_name}"
            try:
                w_client.schemas.get(full_name=full_schema)
                schema_accessible = True
                diagnosis += f" Schema '{full_schema}' is accessible."
                logger.info("Schema is accessible", schema=full_schema)
            except Exception as sch_err:
                schema_accessible = False
                sch_error_msg = str(sch_err).lower()
                if "does not exist" in sch_error_msg or "not found" in sch_error_msg:
                    diagnosis += f" Schema '{full_schema}' does not exist in the catalog."
                elif "permission" in sch_error_msg or "forbidden" in sch_error_msg:
                    diagnosis += (
                        f" Schema '{full_schema}' exists but the service principal "
                        f"does not have permission to access it."
                    )
                else:
                    diagnosis += f" Error accessing schema '{full_schema}': {str(sch_err)}"
                logger.warning("Schema check failed", schema=full_schema, error=str(sch_err))

        message = "Catalog is bound and accessible" if bound else "Catalog is not accessible from this workspace"

        return {
            "bound": bound,
            "catalog_exists": catalog_exists,
            "schema_accessible": schema_accessible,
            "accessible_catalogs": accessible_catalogs,
            "message": message,
            "diagnosis": diagnosis,
        }

    except Exception as e:
        logger.error(
            "Unexpected error in check_catalog_binding",
            catalog=catalog_name,
            error=str(e),
        )
        return {
            "bound": False,
            "catalog_exists": False,
            "schema_accessible": None,
            "accessible_catalogs": [],
            "message": f"Unexpected error: {str(e)}",
            "diagnosis": f"Unexpected error checking catalog binding: {str(e)}",
        }


def _resolve_workspace_id(target_workspace: str) -> int | None:
    """Extract a numeric workspace ID from a workspace URL or numeric string.

    Supports:
    - Numeric ID: ``"123456789"``
    - Azure URL: ``"https://adb-123456789.19.azuredatabricks.net"``

    Returns:
        Workspace ID as int, or None if parsing fails.
    """
    target_workspace = target_workspace.strip()

    if target_workspace.isdigit():
        return int(target_workspace)

    match = re.search(r"adb-(\d+)", target_workspace)
    if match:
        return int(match.group(1))

    return None


def is_catalog_bound_to_workspace(
    workspace_url: str,
    catalog_name: str,
    target_workspace: str,
) -> dict:
    """Check whether a catalog is bound to a specific workspace.

    Resolves the *target_workspace* to a numeric workspace ID (accepts a URL
    like ``https://adb-123.azuredatabricks.net`` or a plain numeric ID), then:

    1. Fetches the catalog to read its ``isolation_mode``.
    2. If **OPEN** the catalog is accessible from every workspace — returns
       ``bound=True`` with ``binding_type="READ_WRITE"``.
    3. If **ISOLATED** calls ``w.workspace_bindings.get_bindings`` and checks
       whether the target workspace appears in the bindings list.

    Args:
        workspace_url: Databricks workspace URL used for authentication.
        catalog_name: Name of the catalog to check.
        target_workspace: Workspace URL or numeric workspace ID to check
            binding against.

    Returns:
        dict with keys: bound, binding_type, isolation_mode, catalog_name,
        workspace_id, message, error (optional).
    """
    if not DATABRICKS_SDK_AVAILABLE:
        return {
            "bound": False,
            "binding_type": None,
            "isolation_mode": None,
            "catalog_name": catalog_name,
            "workspace_id": None,
            "message": "Databricks SDK is not available",
            "error": "sdk_unavailable",
        }

    workspace_id = _resolve_workspace_id(target_workspace)
    if workspace_id is None:
        return {
            "bound": False,
            "binding_type": None,
            "isolation_mode": None,
            "catalog_name": catalog_name,
            "workspace_id": None,
            "message": (
                f"Cannot resolve workspace ID from '{target_workspace}'. "
                f"Provide a numeric workspace ID or Azure URL (https://adb-<id>.azuredatabricks.net)."
            ),
            "error": "invalid_workspace",
        }

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)

        # 1. Get catalog details including isolation_mode
        try:
            catalog = w_client.catalogs.get(name=catalog_name)
        except Exception as cat_err:
            error_msg = str(cat_err).lower()
            if "does not exist" in error_msg or "not found" in error_msg or "catalog_not_found" in error_msg:
                return {
                    "bound": False,
                    "binding_type": None,
                    "isolation_mode": None,
                    "catalog_name": catalog_name,
                    "workspace_id": workspace_id,
                    "message": f"Catalog '{catalog_name}' does not exist",
                    "error": "catalog_not_found",
                }
            if "permission" in error_msg or "forbidden" in error_msg or "unauthorized" in error_msg:
                return {
                    "bound": False,
                    "binding_type": None,
                    "isolation_mode": None,
                    "catalog_name": catalog_name,
                    "workspace_id": workspace_id,
                    "message": (
                        f"Permission denied accessing catalog '{catalog_name}'. "
                        f"Service principal needs USE CATALOG privilege."
                    ),
                    "error": "permission_denied",
                }
            raise

        isolation_mode = str(catalog.isolation_mode) if catalog.isolation_mode else "OPEN"
        # Normalise enum repr (e.g. "CatalogIsolationMode.OPEN" -> "OPEN")
        if "." in isolation_mode:
            isolation_mode = isolation_mode.rsplit(".", 1)[-1]

        logger.info(
            "Catalog isolation mode",
            catalog=catalog_name,
            isolation_mode=isolation_mode,
        )

        # 2. OPEN catalogs are accessible from all workspaces
        if isolation_mode == "OPEN":
            return {
                "bound": True,
                "binding_type": "READ_WRITE",
                "isolation_mode": "OPEN",
                "catalog_name": catalog_name,
                "workspace_id": workspace_id,
                "message": (
                    f"Catalog '{catalog_name}' is OPEN — accessible from all "
                    f"workspaces including workspace {workspace_id}"
                ),
            }

        # 3. ISOLATED — look up workspace bindings
        try:
            bindings = list(
                w_client.workspace_bindings.get_bindings(
                    securable_type="catalog",
                    securable_name=catalog_name,
                    max_results=0,
                )
            )
        except Exception as bind_err:
            error_msg = str(bind_err).lower()
            if "permission" in error_msg or "forbidden" in error_msg or "unauthorized" in error_msg:
                return {
                    "bound": False,
                    "binding_type": None,
                    "isolation_mode": isolation_mode,
                    "catalog_name": catalog_name,
                    "workspace_id": workspace_id,
                    "message": (
                        f"Cannot read workspace bindings for catalog '{catalog_name}'. "
                        f"The caller must be a metastore admin or catalog owner."
                    ),
                    "error": "bindings_permission_denied",
                }
            raise

        for binding in bindings:
            if binding.workspace_id == workspace_id:
                binding_type = str(binding.binding_type) if binding.binding_type else "READ_WRITE"
                if "." in binding_type:
                    binding_type = binding_type.rsplit(".", 1)[-1]
                logger.info(
                    "Catalog is bound to workspace",
                    catalog=catalog_name,
                    workspace_id=workspace_id,
                    binding_type=binding_type,
                )
                return {
                    "bound": True,
                    "binding_type": binding_type,
                    "isolation_mode": isolation_mode,
                    "catalog_name": catalog_name,
                    "workspace_id": workspace_id,
                    "message": (
                        f"Catalog '{catalog_name}' is ISOLATED and workspace "
                        f"{workspace_id} has {binding_type} access"
                    ),
                }

        logger.info(
            "Catalog is not bound to workspace",
            catalog=catalog_name,
            workspace_id=workspace_id,
        )
        return {
            "bound": False,
            "binding_type": None,
            "isolation_mode": isolation_mode,
            "catalog_name": catalog_name,
            "workspace_id": workspace_id,
            "message": (
                f"Catalog '{catalog_name}' is ISOLATED and workspace " f"{workspace_id} is not in the bindings list"
            ),
        }

    except Exception as e:
        logger.error(
            "Unexpected error in is_catalog_bound_to_workspace",
            catalog=catalog_name,
            target_workspace=target_workspace,
            error=str(e),
        )
        return {
            "bound": False,
            "binding_type": None,
            "isolation_mode": None,
            "catalog_name": catalog_name,
            "workspace_id": workspace_id,
            "message": f"Unexpected error: {str(e)}",
            "error": "unexpected_error",
        }
