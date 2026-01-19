"""Module for managing Databricks DLT pipelines for Delta Sharing."""

from datetime import (
    datetime,
    timezone,
)
from typing import (
    List,
    Optional,
)
import time

try:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.pipelines import (
        FileLibrary,
        GetPipelineResponse,
        NotebookLibrary,
        Notifications,
        PipelineCluster,
        PipelineLibrary,
        PipelineStateInfo,
        UpdateInfo,
        PipelineState
    )

    DATABRICKS_SDK_AVAILABLE = True
except ImportError:
    DATABRICKS_SDK_AVAILABLE = False
    GetPipelineResponse = None  # type: ignore[misc, assignment]
    UpdateInfo = None  # type: ignore[misc, assignment]
    PipelineStateInfo = None  # type: ignore[misc, assignment]

from dbrx_api.dbrx_auth.token_gen import get_auth_token


def list_pipelines(
    dltshr_workspace_url: str,
    max_results: Optional[int] = None,
    filter_expr: Optional[str] = None,
) -> List[GetPipelineResponse]:
    """
    List Databricks DLT pipelines with optional filtering.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        max_results: Maximum number of pipelines to return (None = all)
        filter_expr: Optional SQL-like filter (e.g., "name LIKE '%pattern%'")

    Returns:
        List of GetPipelineResponse objects

    Raises:
        Exception: If authentication or API call fails

    Example:
        >>> pipelines = list_pipelines(
        ...     "https://adb-123.azuredatabricks.net/",
        ...     filter_expr="name LIKE '%dlt-pattern%'"
        ... )
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    session_token = get_auth_token(datetime.now(timezone.utc))[0]
    w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

    all_pipelines = []

    # Use SDK's list_pipelines with automatic pagination
    for pipeline in w_client.pipelines.list_pipelines(filter=filter_expr, max_results=max_results):
        all_pipelines.append(pipeline)

    return all_pipelines


def get_pipeline_by_name(
    dltshr_workspace_url: str,
    pipeline_name: str,
) -> GetPipelineResponse | None:
    """
    Get details of a specific DLT pipeline by name.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        pipeline_name: Exact pipeline name (case-sensitive)

    Returns:
        GetPipelineResponse object or None if not found

    Raises:
        Exception: If authentication fails or API error occurs
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)

        # Filter by exact name match
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        # Return first match or None
        for pipeline in pipelines:
            return pipeline

        return None

    except Exception as e:
        error_msg = str(e).lower()
        if "does not exist" in error_msg or "not found" in error_msg:
            return None

def create_pipeline(
    dltshr_workspace_url: str,
    pipeline_name: str,
    target_catalog_name: str,
    target_schema_name: str,
    target_table_name: str,
    configuration: dict,
    notifications_list: list,
    tags: dict,
    serverless: bool = False,
) -> GetPipelineResponse | str:
    """
    Create a DLT pipeline.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")
        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id
        

        if pipeline_id:
            return f"Pipeline already exists: {pipeline_name}"
        else:
            return w_client.pipelines.create(
                    name=pipeline_name,
                    catalog=target_catalog_name,
                    target=target_schema_name,
                    configuration=configuration,
                    root_path="/Workspace/Shared/.bundle/dab_project/prod/files/citibike_etl/dlt/pattern",
                    continuous=False,
                    serverless=serverless,
                    libraries=[
                        PipelineLibrary(
                            file=FileLibrary(
                                path="/Workspace/Shared/.bundle/dab_project/prod/files/citibike_etl/dlt/pattern/pattern-load.py"
                            )
                        )
                    ],
                    notifications=[
                        Notifications(
                            email_recipients=notifications_list,
                            alerts=[
                                "on-update-failure",
                                "on-update-fatal-failure",
                                "on-update-success",
                                "on-flow-failure",
                            ],
                        )
                    ],
                    tags=tags,
                    )


    except Exception as e:
        return _handle_pipeline_error(e, "create", pipeline_name)

        
def delete_pipeline(
    dltshr_workspace_url: str,
    pipeline_name: str,
) -> None | str:
    """
    Delete a DLT pipeline.

    Args:
        dltshr_workspace_url: Databricks workspace URL
        pipeline_id: Pipeline ID to delete

    Returns:
        None on success, error message string on failure
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")

    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id

        if pipeline_id:
            w_client.pipelines.delete(pipeline_id=pipeline_id)
            return None
        else:
            return f"Pipeline not found: {pipeline_name}"

    except Exception as e:
        return _handle_pipeline_error(e, "delete", pipeline_name)


def  update_pipeline_target_configuration(
    dltshr_workspace_url: str,
    pipeline_name: str,
    configuration: list
) -> None | str:
    """
    Update the target and configuration of a DLT pipeline.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")
    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        # Return first match or None
        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id
        
        if pipeline_id:
            return w_client.pipelines.update(pipeline_id=pipeline_id, 
            configuration=configuration)
        else:
            return f"Pipeline not found: {pipeline_name}"

    except Exception as e:
        return _handle_pipeline_error(e, "update_settings", pipeline_name)


def  update_pipeline_notifications_add(
    dltshr_workspace_url: str,
    pipeline_name: str,
    notifications_list: list
) -> None | str:
    """
    Add notifications to a DLT pipeline.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")
    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        # Return first match or None
        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id
        
        #can you add logic to get existing notifications list and add new notifications to it?


        if pipeline_id:
            existing_notifications = w_client.pipelines.get(pipeline_id=pipeline_id).notifications
            if existing_notifications:
                existing_notifications.extend(notifications_list)
            else:
                existing_notifications = notifications_list

            return w_client.pipelines.update(pipeline_id=pipeline_id, 
                        notifications=[
                            Notifications(
                                email_recipients=existing_notifications,
                                alerts=existing_notifications[0].alerts,
                            )
                        ])
        else:
            return f"Pipeline not found: {pipeline_name}"

    except Exception as e:
        return _handle_pipeline_error(e, "update_settings", pipeline_name)

def  update_pipeline_notifications_remove(
    dltshr_workspace_url: str,
    pipeline_name: str,
    notifications_to_remove: list
) -> None | str:
    """
    Add notifications to a DLT pipeline.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")
    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        # Return first match or None
        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id
        
        #can you add logic to get existing notifications list and add new notifications to it?


        if pipeline_id:
            existing_notifications = w_client.pipelines.get(pipeline_id=pipeline_id).notifications
            if existing_notifications:
                for notification in notifications_to_remove:
                    if notification in existing_notifications:
                        existing_notifications.remove(notification)
                return w_client.pipelines.update(pipeline_id=pipeline_id, 
                                notifications=[
                                    Notifications(
                                        email_recipients=existing_notifications,
                                        alerts=existing_notifications[0].alerts,
                                    )
                                ])
            else:
                return f"Notifications not found: {notifications_to_remove}"
        else:
            return f"Pipeline not found: {pipeline_name}"

    except Exception as e:
        return _handle_pipeline_error(e, "update_settings", pipeline_name)

def update_pipeline_name(
    dltshr_workspace_url: str,
    pipeline_name: str,
    new_pipeline_name: str
) -> None | str:
    """
    Update the name of a DLT pipeline.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")
    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        # Return first match or None
        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id
        
        if pipeline_id:
            return w_client.pipelines.update(pipeline_id=pipeline_id, 
                name=new_pipeline_name)
        else:
            return f"Pipeline not found: {pipeline_name}"

    except Exception as e:
        return _handle_pipeline_error(e, "update_name", pipeline_name)

def update_pipeline_continuous(
    dltshr_workspace_url: str,
    pipeline_name: str,
    continuous: bool
) -> None | str:
    """
    Update the continuous mode of a DLT pipeline.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")
    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        # Return first match or None
        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id
        
        if pipeline_id:
            return w_client.pipelines.update(pipeline_id=pipeline_id, 
                continuous=continuous)
        else:
            return f"Pipeline not found: {pipeline_name}"

    except Exception as e:
        return _handle_pipeline_error(e, "update_continuous", pipeline_name)

def pipeline_full_refresh(
    dltshr_workspace_url: str,
    pipeline_name: str,
) -> None | str:
    """
    Full refresh a pipeline.
    If pipeline is running, stops it and waits for it to stop before starting a full refresh.
    If pipeline is not running, starts a full refresh.
    """
    if not DATABRICKS_SDK_AVAILABLE:
        raise ImportError("Databricks SDK is not available")
    try:
        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
        pipelines = w_client.pipelines.list_pipelines(filter=f"name like '{pipeline_name}'")

        # Return first match or None
        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id
        
        if pipeline_id:
            pipeline_state = w_client.pipelines.get(pipeline_id=pipeline_id).state
            if pipeline_state in [PipelineState.RUNNING, PipelineState.STARTING, PipelineState.STOPPING]:
                w_client.pipelines.stop(pipeline_id=pipeline_id)
                time.sleep(300)
                pipeline_state = w_client.pipelines.get(pipeline_id=pipeline_id).state
                if pipeline_state in [PipelineState.IDLE, PipelineState.FAILED, PipelineState.STOPPED]:
                    return w_client.pipelines.start_update(pipeline_id=pipeline_id, 
                        full_refresh=True)
                else:
                    #retry for another 300 seconds
                    time.sleep(300)
                    pipeline_state = w_client.pipelines.get(pipeline_id=pipeline_id).state
                    if pipeline_state in [PipelineState.IDLE, PipelineState.FAILED, PipelineState.STOPPED]:
                        return w_client.pipelines.start_update(pipeline_id=pipeline_id, 
                            full_refresh=True)
                    else:
                        return f"Pipeline did not stop within 600 seconds"  

    except Exception as e:
        return _handle_pipeline_error(e, "pipeline_full_refresh", pipeline_name)


def _handle_pipeline_error(error: Exception, operation: str, pipeline_name: str) -> str:
    """
    Handle Databricks SDK errors and return user-friendly messages.

    Args:
        error: The caught exception
        operation: Operation being performed
        pipeline_id: Pipeline ID involved

    Returns:
        User-friendly error message
    """
    error_msg = str(error)
    error_lower = error_msg.lower()

    # Permission denied
    if "PERMISSION_DENIED" in error_msg or "permission denied" in error_lower or "not an owner" in error_lower:
        return f"Permission denied for {operation} on pipeline: {pipeline_name}"

    # Resource not found
    if "RESOURCE_DOES_NOT_EXIST" in error_msg or "does not exist" in error_lower or "not found" in error_lower:
        return f"Pipeline not found: {pipeline_name}"

    # Invalid state
    if "INVALID_STATE" in error_msg or "invalid state" in error_lower:
        return f"Pipeline {pipeline_name} is in an invalid state for {operation}"

    # Already running
    if "already running" in error_lower or "concurrent" in error_lower:
        return f"Pipeline {pipeline_name} already has an active update running"

    # Unexpected error - log and return generic message
    print(f"✗ Unexpected error during {operation} on pipeline '{pipeline_name}': {error}")
    return f"Failed to {operation} pipeline: {error_msg}"


# if __name__ == "__main__":
#     all_pipelines = get_pipeline_by_name(dltshr_workspace_url="https://adb-3328600036097005.5.azuredatabricks.net/",
#     pipeline_name="")
#     print(all_pipelines)