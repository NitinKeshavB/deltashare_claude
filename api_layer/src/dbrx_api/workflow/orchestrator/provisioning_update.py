"""
Share Pack Provisioning - UPDATE Strategy.

Implements selective update functionality:
- Update only what's specified in YAML
- Leave other resources untouched
- Idempotent and safe
- Tracks all resources in database
- Rolls back on failure
"""

from typing import Any
from typing import Dict
from typing import List
from uuid import UUID
from uuid import uuid4

from dbrx_api.dltshr.recipient import add_recipient_ip
from dbrx_api.dltshr.recipient import get_recipients
from dbrx_api.dltshr.recipient import revoke_recipient_ip
from dbrx_api.dltshr.recipient import update_recipient_description
from dbrx_api.dltshr.share import add_data_object_to_share
from dbrx_api.dltshr.share import add_recipients_to_share
from dbrx_api.dltshr.share import get_shares
from dbrx_api.jobs.dbrx_pipelines import create_pipeline
from dbrx_api.jobs.dbrx_pipelines import list_pipelines_with_search_criteria
from dbrx_api.jobs.dbrx_pipelines import update_pipeline_target_configuration
from dbrx_api.jobs.dbrx_schedule import create_schedule_for_pipeline
from dbrx_api.jobs.dbrx_schedule import list_schedules
from dbrx_api.jobs.dbrx_schedule import update_schedule_for_pipeline
from dbrx_api.jobs.dbrx_schedule import update_timezone_for_schedule
from dbrx_api.workflow.db.repository_pipeline import PipelineRepository
from dbrx_api.workflow.db.repository_recipient import RecipientRepository
from dbrx_api.workflow.db.repository_share import ShareRepository
from dbrx_api.workflow.orchestrator.provisioning import validate_metadata
from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config
from dbrx_api.workflow.orchestrator.status_tracker import StatusTracker
from loguru import logger


async def provision_sharepack_update(pool, share_pack: Dict[str, Any]):
    """
    Provision a share pack using UPDATE strategy (selective updates).

    Only updates resources that are present in the YAML config.
    Sections not present in YAML are left unchanged.

    Supports updating:
    - Recipients (IP lists, descriptions)
    - Shares (data objects, recipient permissions)
    - Pipelines (configuration, tags)
    - Schedules (cron expression, timezone)

    Args:
        pool: asyncpg connection pool
        share_pack: Share pack dict from database (includes config as JSONB)

    Raises:
        Exception: If update fails
    """
    share_pack_id = share_pack["share_pack_id"]
    tracker = StatusTracker(pool, share_pack_id)

    # Initialize repositories
    recipient_repo = RecipientRepository(pool)
    share_repo = ShareRepository(pool)
    pipeline_repo = PipelineRepository(pool)

    # Track updated resources
    updated_resources = {
        "recipients": [],
        "shares": [],
        "data_objects": [],
        "permissions": [],
        "pipelines": [],
        "schedules": [],
    }

    # Track database IDs for rollback
    created_db_records = {
        "recipients": [],  # List of (recipient_id, databricks_recipient_id)
        "shares": [],  # List of (share_id, databricks_share_id)
        "pipelines": [],  # List of (pipeline_id, databricks_pipeline_id)
    }
    current_step = ""

    try:
        import json

        # Parse config if it's a JSON string
        config = share_pack["config"]
        if isinstance(config, str):
            config = json.loads(config)

        workspace_url = config["metadata"]["workspace_url"]

        logger.info(f"Starting UPDATE strategy provisioning for {share_pack_id}")
        logger.info(f"Target workspace: {workspace_url}")

        # Validate metadata before proceeding
        current_step = "Step 0/7: Validating metadata and configuration"
        await tracker.update(current_step)
        validate_metadata(config["metadata"])
        validate_sharepack_config(config)

        # Detect which sections are present
        has_recipients = "recipient" in config and config["recipient"]
        has_shares = "share" in config and config["share"]

        logger.info(f"Update scope: recipients={has_recipients}, shares={has_shares}")

        # Step 1: Initialize
        current_step = "Step 1/7: Initializing update"
        await tracker.update(current_step)

        # Step 2: Update Recipients (if present)
        if has_recipients:
            current_step = "Step 2/7: Updating recipients"
            await tracker.update(current_step)
            await _update_recipients(
                workspace_url,
                config["recipient"],
                updated_resources,
                recipient_repo,
                share_pack_id,
                created_db_records,
                configurator=config["metadata"]["configurator"],
            )
        else:
            logger.info("No recipients section - skipping recipient updates")
            await tracker.update("Step 2/7: Skipping recipients (not in config)")

        # Step 3: Update Shares (if present)
        if has_shares:
            current_step = "Step 3/7: Updating shares"
            await tracker.update(current_step)
            await _update_shares(
                workspace_url,
                config["share"],
                updated_resources,
                share_repo,
                share_pack_id,
                created_db_records,
            )
        else:
            logger.info("No shares section - skipping share updates")
            await tracker.update("Step 3/7: Skipping shares (not in config)")

        # Step 4: Update Share Data Objects (if shares present)
        if has_shares:
            current_step = "Step 4/7: Updating share data objects"
            await tracker.update(current_step)
            await _update_share_data_objects(workspace_url, config["share"], updated_resources)
        else:
            await tracker.update("Step 4/7: Skipping data objects (not in config)")

        # Step 5: Update Share Permissions (if shares present)
        if has_shares:
            current_step = "Step 5/7: Updating share permissions"
            await tracker.update(current_step)
            await _update_share_permissions(workspace_url, config["share"], updated_resources)
        else:
            await tracker.update("Step 5/7: Skipping permissions (not in config)")

        # Step 6: Update Pipelines (if shares present)
        if has_shares:
            current_step = "Step 6/7: Updating pipelines"
            await tracker.update(current_step)
            await _update_pipelines_and_schedules(
                workspace_url,
                config["share"],
                updated_resources,
                pipeline_repo,
                share_repo,
                share_pack_id,
                created_db_records,
            )

            # Step 7: Report schedule updates
            await tracker.update("Step 7/7: Pipeline schedules updated")
            logger.info(f"Schedule updates: {len(updated_resources.get('schedules', []))} schedules created/updated")
        else:
            await tracker.update("Step 6/7: Skipping pipelines (not in config)")
            await tracker.update("Step 7/7: Skipping schedules (no pipelines)")

        # Mark as completed
        await tracker.complete()

        logger.success(f"Share pack {share_pack_id} updated successfully")
        logger.info(
            f"Updated: {len(updated_resources['recipients'])} recipients, "
            f"{len(updated_resources['shares'])} shares, "
            f"{len(updated_resources['pipelines'])} pipelines, "
            f"{len(updated_resources['schedules'])} schedules"
        )

    except Exception as e:
        await tracker.fail(str(e), current_step or "Provisioning failed")
        logger.error(f"Update failed for {share_pack_id}: {e}", exc_info=True)
        logger.warning(f"Resources updated before failure: {updated_resources}")

        # Rollback: Mark created database records as deleted (reverse order of creation)
        logger.info("Starting rollback of database records (pipelines → shares → recipients)")
        try:
            # Rollback pipelines first (created last)
            for pipeline_id in created_db_records["pipelines"]:
                try:
                    await pipeline_repo.soft_delete(
                        pipeline_id,
                        deleted_by="orchestrator",
                        deletion_reason=f"Rollback due to provisioning failure: {str(e)[:200]}",
                    )
                    logger.info(f"Rolled back pipeline {pipeline_id}")
                except Exception as rb_error:
                    logger.error(f"Failed to rollback pipeline {pipeline_id}: {rb_error}")

            # Rollback shares
            for share_id in created_db_records["shares"]:
                try:
                    await share_repo.soft_delete(
                        share_id,
                        deleted_by="orchestrator",
                        deletion_reason=f"Rollback due to provisioning failure: {str(e)[:200]}",
                    )
                    logger.info(f"Rolled back share {share_id}")
                except Exception as rb_error:
                    logger.error(f"Failed to rollback share {share_id}: {rb_error}")

            # Rollback recipients (created first)
            for recipient_id in created_db_records["recipients"]:
                try:
                    await recipient_repo.soft_delete(
                        recipient_id,
                        deleted_by="orchestrator",
                        deletion_reason=f"Rollback due to provisioning failure: {str(e)[:200]}",
                    )
                    logger.info(f"Rolled back recipient {recipient_id}")
                except Exception as rb_error:
                    logger.error(f"Failed to rollback recipient {recipient_id}: {rb_error}")

            logger.success("Database rollback completed")
        except Exception as rollback_error:
            logger.error(f"Rollback failed: {rollback_error}", exc_info=True)

        raise


async def _update_recipients(
    workspace_url: str,
    recipients: List[Dict],
    updated_resources: Dict,
    recipient_repo: RecipientRepository,
    share_pack_id: UUID,
    created_db_records: Dict,
    configurator: str,
):
    """Update recipient configurations and track in database.

    Args:
        configurator: Point of contact from metadata.configurator
    """
    for recip_config in recipients:
        recipient_name = recip_config["name"]
        recipient_type = recip_config["type"]

        logger.info(f"Checking recipient: {recipient_name}")

        try:
            # Get existing recipient
            existing = get_recipients(recipient_name, workspace_url)

            if not existing:
                # UPDATE strategy should only update existing resources, not create new ones
                error_msg = (
                    f"Recipient '{recipient_name}' does not exist in Databricks. "
                    f"UPDATE strategy can only modify existing recipients. "
                    f"Use NEW strategy to create recipients, or remove this recipient from the YAML."
                )
                logger.error(error_msg)
                raise ValueError(error_msg)

            # Recipient exists, proceed with updates
            logger.info(f"Found existing recipient: {recipient_name}")

            # Update description if changed
            new_description = recip_config.get("description", "")
            if new_description and new_description != existing.comment:
                result = update_recipient_description(recipient_name, new_description, workspace_url)
                if not isinstance(result, str) or "success" in result.lower():
                    logger.success(f"Updated description for recipient: {recipient_name}")
                    updated_resources["recipients"].append(f"{recipient_name} (description)")

            # Update token expiry/rotation for D2O recipients (UPDATE strategy)
            if recipient_type == "D2O" and ("token_expiry" in recip_config or "token_rotation" in recip_config):
                token_expiry_days = recip_config.get("token_expiry", 0)
                token_rotation = recip_config.get("token_rotation", False)

                # Case 4: token_expiry = 0 AND token_rotation = true
                # Expire immediately using rotate_recipient_token(expire_in_seconds=0)
                if token_expiry_days == 0 and token_rotation:
                    logger.info(f"Rotating token for {recipient_name} - old token expires immediately")
                    from dbrx_api.dltshr.recipient import rotate_recipient_token

                    result = rotate_recipient_token(
                        recipient_name=recipient_name,
                        dltshr_workspace_url=workspace_url,
                        expire_in_seconds=0,  # Old token expires immediately
                    )

                    if isinstance(result, str):
                        logger.warning(f"Failed to rotate token for {recipient_name}: {result}")
                    else:
                        logger.success(f"Rotated token for {recipient_name} - old token expired immediately")
                        updated_resources["recipients"].append(f"{recipient_name} (token_rotated)")

                # Case 5: token_expiry > 0 AND token_rotation = true
                # Convert days to seconds, rotate with grace period
                elif token_expiry_days > 0 and token_rotation:
                    logger.info(f"Rotating token for {recipient_name} - old token expires in {token_expiry_days} days")
                    from dbrx_api.dltshr.recipient import rotate_recipient_token

                    expire_in_seconds = token_expiry_days * 24 * 60 * 60  # Convert days to seconds
                    result = rotate_recipient_token(
                        recipient_name=recipient_name,
                        dltshr_workspace_url=workspace_url,
                        expire_in_seconds=expire_in_seconds,
                    )

                    if isinstance(result, str):
                        logger.warning(f"Failed to rotate token for {recipient_name}: {result}")
                    else:
                        logger.success(
                            f"Rotated token for {recipient_name} - old token expires in {token_expiry_days} days"
                        )
                        updated_resources["recipients"].append(f"{recipient_name} (token_rotated)")

                # Case 7: token_expiry > 0 AND token_rotation = false
                # Update recipient expiration time
                elif token_expiry_days > 0 and not token_rotation:
                    logger.info(f"Updating token expiration for {recipient_name} to {token_expiry_days} days")
                    from dbrx_api.dltshr.recipient import update_recipient_expiration_time

                    result = update_recipient_expiration_time(
                        recipient_name=recipient_name,
                        expiration_time=token_expiry_days,
                        dltshr_workspace_url=workspace_url,
                    )

                    if isinstance(result, str) and "error" in result.lower():
                        logger.warning(f"Failed to update token expiry for {recipient_name}: {result}")
                    else:
                        logger.success(f"Updated token expiry to {token_expiry_days} days for {recipient_name}")
                        updated_resources["recipients"].append(f"{recipient_name} (token_expiry)")

                # Case 6: token_expiry optional AND token_rotation optional
                # Don't update anything
                else:
                    logger.debug(f"No token updates requested for {recipient_name}")

            # Update IP access list for D2O recipients
            # Supports TWO approaches:
            # 1. Declarative: recipient_ips (complete list of desired IPs)
            # 2. Explicit: recipient_ips_to_add + recipient_ips_to_remove (incremental changes)
            if recipient_type == "D2O":
                has_declarative = "recipient_ips" in recip_config and recip_config.get("recipient_ips")
                has_explicit_add = "recipient_ips_to_add" in recip_config and recip_config.get("recipient_ips_to_add")
                has_explicit_remove = "recipient_ips_to_remove" in recip_config and recip_config.get(
                    "recipient_ips_to_remove"
                )

                if has_declarative or has_explicit_add or has_explicit_remove:
                    # Get current IPs from Databricks
                    current_ips_in_databricks = (
                        set(existing.ip_access_list.allowed_ip_addresses)
                        if existing.ip_access_list and existing.ip_access_list.allowed_ip_addresses
                        else set()
                    )
                    logger.debug(f"Current IPs in Databricks for {recipient_name}: {current_ips_in_databricks}")

                    ips_to_add = []
                    ips_to_remove = []

                    if has_declarative:
                        # APPROACH 1: Declarative - specify complete desired state
                        logger.info(f"Using DECLARATIVE approach for {recipient_name} IP management")
                        desired_ips_from_yaml = set(recip_config["recipient_ips"])
                        logger.debug(f"Desired IPs from YAML: {desired_ips_from_yaml}")

                        # Calculate differences
                        for ip in desired_ips_from_yaml:
                            if ip not in current_ips_in_databricks:
                                ips_to_add.append(ip)

                        for ip in current_ips_in_databricks:
                            if ip not in desired_ips_from_yaml:
                                ips_to_remove.append(ip)

                    else:
                        # APPROACH 2: Explicit - specify only changes
                        logger.info(f"Using EXPLICIT approach for {recipient_name} IP management")

                        if has_explicit_add:
                            explicit_add_list = recip_config.get("recipient_ips_to_add", [])
                            logger.debug(f"Explicit IPs to add: {explicit_add_list}")
                            # Only add IPs that don't already exist (idempotent)
                            for ip in explicit_add_list:
                                if ip not in current_ips_in_databricks:
                                    ips_to_add.append(ip)
                                else:
                                    logger.debug(f"IP {ip} already exists, skipping add")

                        if has_explicit_remove:
                            explicit_remove_list = recip_config.get("recipient_ips_to_remove", [])
                            logger.debug(f"Explicit IPs to remove: {explicit_remove_list}")
                            # Only remove IPs that actually exist (idempotent)
                            for ip in explicit_remove_list:
                                if ip in current_ips_in_databricks:
                                    ips_to_remove.append(ip)
                                else:
                                    logger.debug(f"IP {ip} doesn't exist, skipping remove")

                    # Execute IP additions
                    if ips_to_add:
                        logger.info(f"Adding {len(ips_to_add)} IP(s) to {recipient_name}: {ips_to_add}")
                        result = add_recipient_ip(recipient_name, ips_to_add, workspace_url)
                        if not isinstance(result, str) or "success" in result.lower():
                            logger.success(f"Successfully added {len(ips_to_add)} IP(s) to {recipient_name}")
                            updated_resources["recipients"].append(f"{recipient_name} (added IPs)")
                        else:
                            logger.error(f"Failed to add IPs to {recipient_name}: {result}")

                    # Execute IP removals
                    if ips_to_remove:
                        logger.info(f"Removing {len(ips_to_remove)} IP(s) from {recipient_name}: {ips_to_remove}")
                        result = revoke_recipient_ip(recipient_name, ips_to_remove, workspace_url)
                        if not isinstance(result, str) or "success" in result.lower():
                            logger.success(f"Successfully removed {len(ips_to_remove)} IP(s) from {recipient_name}")
                            updated_resources["recipients"].append(f"{recipient_name} (removed IPs)")
                        else:
                            logger.error(f"Failed to remove IPs from {recipient_name}: {result}")

                    # Log if no changes needed
                    if not ips_to_add and not ips_to_remove:
                        logger.debug(f"IP addresses for {recipient_name} are already up to date - no changes needed")

        except Exception as e:
            logger.error(f"Failed to update recipient {recipient_name}: {e}")
            raise  # Re-raise exception to fail the entire provisioning process


async def _update_shares(
    workspace_url: str,
    shares: List[Dict],
    updated_resources: Dict,
    share_repo: ShareRepository,
    share_pack_id: UUID,
    created_db_records: Dict,
):
    """Update share configurations and track in database."""
    for share_config in shares:
        share_name = share_config["name"]

        logger.info(f"Checking share: {share_name}")

        try:
            # Get existing share
            existing = get_shares(share_name, workspace_url)

            if not existing:
                # UPDATE strategy should only update existing resources, not create new ones
                error_msg = (
                    f"Share '{share_name}' does not exist in Databricks. "
                    f"UPDATE strategy can only modify existing shares. "
                    f"Use NEW strategy to create shares, or remove this share from the YAML."
                )
                logger.error(error_msg)
                raise ValueError(error_msg)

            # Share exists, proceed with updates
            # Main updates are data objects and permissions (handled separately)
            logger.info(f"Found existing share: {share_name}")

        except Exception as e:
            logger.error(f"Failed to check share {share_name}: {e}")
            raise  # Re-raise exception to fail the entire provisioning process


async def _update_share_data_objects(workspace_url: str, shares: List[Dict], updated_resources: Dict):
    """Update data objects in shares."""
    for share_config in shares:
        share_name = share_config["name"]

        if "share_assets" not in share_config:
            logger.debug(f"No share_assets specified for {share_name}, skipping")
            continue

        assets = share_config["share_assets"]
        logger.info(f"Updating {len(assets)} assets for share {share_name}")

        # Categorize assets by type
        tables_to_add = []
        schemas_to_add = []

        for asset in assets:
            parts = asset.split(".")
            if len(parts) == 1 or len(parts) == 2:
                schemas_to_add.append(asset)
            else:
                tables_to_add.append(asset)

        objects_to_add = {
            "tables": tables_to_add,
            "views": [],
            "schemas": schemas_to_add,
        }

        try:
            # Add data objects (API is idempotent - won't fail if already present)
            result = add_data_object_to_share(
                dltshr_workspace_url=workspace_url,
                share_name=share_name,
                objects_to_add=objects_to_add,
            )

            if isinstance(result, str):
                if "already" in result.lower() or "duplicate" in result.lower():
                    logger.info(f"Assets already present in share {share_name}")
                else:
                    logger.error(f"Failed to add assets to {share_name}: {result}")
            else:
                logger.success(f"Updated data objects for share: {share_name}")
                updated_resources["data_objects"].append(share_name)

        except Exception as e:
            logger.error(f"Failed to update data objects for {share_name}: {e}")
            raise  # Re-raise exception to fail the entire provisioning process


async def _update_share_permissions(workspace_url: str, shares: List[Dict], updated_resources: Dict):
    """Update recipient permissions on shares."""
    for share_config in shares:
        share_name = share_config["name"]

        if "recipients" not in share_config:
            logger.debug(f"No recipients specified for {share_name}, skipping")
            continue

        recipients = share_config["recipients"]
        logger.info(f"Updating {len(recipients)} recipient permissions for {share_name}")

        for recipient_name in recipients:
            try:
                # Add recipient to share (API is idempotent)
                result = add_recipients_to_share(
                    dltshr_workspace_url=workspace_url,
                    share_name=share_name,
                    recipient_name=recipient_name,
                )

                if isinstance(result, str):
                    if "already" in result.lower() or "duplicate" in result.lower():
                        logger.debug(f"Recipient {recipient_name} already has access to {share_name}")
                    else:
                        error_msg = f"Failed to attach recipient '{recipient_name}' to share '{share_name}': {result}"
                        logger.error(error_msg)
                        raise RuntimeError(error_msg)
                else:
                    logger.success(f"Updated permission: {recipient_name} → {share_name}")
                    updated_resources["permissions"].append(f"{recipient_name} → {share_name}")

            except Exception as e:
                logger.error(f"Failed to update permission {recipient_name} → {share_name}: {e}")
                raise  # Re-raise exception to fail the entire provisioning process


async def _update_pipelines_and_schedules(
    workspace_url: str,
    shares: List[Dict],
    updated_resources: Dict,
    pipeline_repo: PipelineRepository,
    share_repo: ShareRepository,
    share_pack_id: UUID,
    created_db_records: Dict,
):
    """Update pipeline configurations and schedules with database tracking."""
    for share_config in shares:
        share_name = share_config["name"]

        if "pipelines" not in share_config:
            logger.debug(f"No pipelines specified for {share_name}, skipping")
            continue

        pipelines = share_config.get("pipelines", [])
        logger.info(f"Checking {len(pipelines)} pipelines for share {share_name}")

        for pipeline_config in pipelines:
            pipeline_name = pipeline_config["name_prefix"]

            try:
                # Check if pipeline exists
                pipelines_list = list_pipelines_with_search_criteria(
                    dltshr_workspace_url=workspace_url,
                    filter_expr=pipeline_name,
                )

                pipeline_id = None
                for pipeline in pipelines_list:
                    if pipeline.name == pipeline_name:
                        pipeline_id = pipeline.pipeline_id
                        break

                if not pipeline_id:
                    # UPDATE strategy should NOT create new pipelines - only update existing ones
                    error_msg = (
                        f"Pipeline '{pipeline_name}' does not exist in Databricks. "
                        f"UPDATE strategy can only modify existing pipelines. "
                        f"Use NEW strategy to create pipelines, or remove this pipeline from the YAML."
                    )
                    logger.error(error_msg)
                    raise ValueError(error_msg)

                logger.info(f"Found existing pipeline: {pipeline_name} (id: {pipeline_id})")

                # Update pipeline configuration if needed
                await _update_pipeline_configuration(
                    workspace_url,
                    pipeline_name,
                    pipeline_id,
                    pipeline_config,
                    share_config,  # Pass the entire share config for delta_share access
                    updated_resources,
                )

                # Update schedule if present
                if "schedule" in pipeline_config:
                    logger.info(f"Processing schedule for pipeline {pipeline_name}")
                    await _update_pipeline_schedule(
                        workspace_url,
                        pipeline_name,
                        pipeline_id,
                        pipeline_config,
                        updated_resources,
                    )
                else:
                    logger.warning(f"No schedule found in config for pipeline {pipeline_name}")

            except Exception as e:
                logger.error(f"Failed to update pipeline {pipeline_name}: {e}")
                raise  # Re-raise exception to fail the entire provisioning process


async def _create_pipeline(
    workspace_url: str,
    pipeline_name: str,
    pipeline_config: Dict,
    share_config: Dict,
    updated_resources: Dict,
    pipeline_repo: PipelineRepository,
    share_repo: ShareRepository,
    share_pack_id: UUID,
    created_db_records: Dict,
) -> str | None:
    """Create a new pipeline and track in database."""
    try:
        # Extract source and target assets
        source_asset = pipeline_config.get("source_asset")
        target_asset = pipeline_config.get("target_asset")

        if not source_asset:
            error_msg = f"Missing source_asset for pipeline {pipeline_name}"
            logger.error(error_msg)
            raise ValueError(error_msg)

        # Default target_asset to source table name if not specified
        if not target_asset:
            target_asset = source_asset.split(".")[-1]

        # Get catalog and schema (pipeline-level overrides or share-level defaults)
        delta_share = share_config.get("delta_share", {})
        ext_catalog = pipeline_config.get("ext_catalog_name") or delta_share.get("ext_catalog_name")
        ext_schema = pipeline_config.get("ext_schema_name") or delta_share.get("ext_schema_name")

        if not ext_catalog or not ext_schema:
            error_msg = f"Missing ext_catalog_name or ext_schema_name for pipeline {pipeline_name}. Provide in pipeline config or share delta_share section."
            logger.error(error_msg)
            raise ValueError(error_msg)

        # Build configuration
        configuration = {
            "pipelines.source_table": source_asset,
            "pipelines.target_table": target_asset,
            "pipelines.keys": pipeline_config.get("key_columns", ""),
            "pipelines.scd_type": pipeline_config.get("scd_type", "2"),
        }

        if "apply_changes" in pipeline_config:
            configuration["pipelines.apply_changes"] = str(pipeline_config["apply_changes"]).lower()

        logger.info(f"Creating pipeline: {pipeline_name} (source: {source_asset}, target: {target_asset})")

        # Create pipeline
        result = create_pipeline(
            dltshr_workspace_url=workspace_url,
            pipeline_name=pipeline_name,
            target_catalog_name=ext_catalog,
            target_schema_name=ext_schema,
            configuration=configuration,
            notifications_list=pipeline_config.get("notification", []),
            tags=pipeline_config.get("tags", {}),
            serverless=pipeline_config.get("serverless", False),
        )

        if isinstance(result, str):
            error_msg = f"Failed to create pipeline {pipeline_name}: {result}"
            logger.error(error_msg)
            raise RuntimeError(error_msg)

        logger.success(f"Created pipeline: {pipeline_name}")
        updated_resources["pipelines"].append(f"{pipeline_name} (created)")

        # Track in database
        try:
            # Get share_id from database using share_name
            share_name = share_config["name"]
            share_records = await share_repo.list_by_share_pack(share_pack_id)
            share_id = None
            for share_record in share_records:
                if share_record["share_name"] == share_name:
                    share_id = share_record["share_id"]
                    break

            if not share_id:
                logger.warning(f"Could not find share_id for {share_name}, skipping pipeline database tracking")
            else:
                pipeline_id_db = uuid4()

                # Extract schedule info
                schedule = pipeline_config.get("schedule", {})
                cron_expr = ""
                timezone = "UTC"
                schedule_type = "CRON"

                if isinstance(schedule, dict):
                    cron_expr = schedule.get("cron", "")
                    timezone = schedule.get("timezone", "UTC")
                elif isinstance(schedule, str):
                    schedule_type = schedule.upper()

                try:
                    await pipeline_repo.create_from_config(
                        pipeline_id=pipeline_id_db,
                        share_id=share_id,
                        share_pack_id=share_pack_id,
                        pipeline_name=pipeline_name,
                        databricks_pipeline_id=result.pipeline_id,
                        asset_name=target_asset,
                        source_table=source_asset,
                        target_table=target_asset,
                        scd_type=pipeline_config.get("scd_type", "2"),
                        key_columns=pipeline_config.get("key_columns", ""),
                        schedule_type=schedule_type,
                        cron_expression=cron_expr,
                        timezone=timezone,
                        serverless=pipeline_config.get("serverless", False),
                        tags=pipeline_config.get("tags", {}),
                        notification_emails=pipeline_config.get("notification", []),
                        created_by="orchestrator",
                    )
                    logger.debug(f"Tracked pipeline {pipeline_name} in database (id: {pipeline_id_db})")
                except Exception as db_error:
                    logger.warning(
                        f"Failed to track pipeline {pipeline_name} in database (UPDATE strategy - object should exist): {db_error}"
                    )
                created_db_records["pipelines"].append(pipeline_id_db)
        except Exception as db_error:
            logger.warning(
                f"Failed to track pipeline {pipeline_name} in database (UPDATE strategy - object should exist): {db_error}"
            )

        # Return Databricks pipeline_id
        return result.pipeline_id

    except Exception as e:
        logger.error(f"Failed to create pipeline {pipeline_name}: {e}")
        raise  # Re-raise exception to fail the entire provisioning process


async def _update_pipeline_configuration(
    workspace_url: str,
    pipeline_name: str,
    pipeline_id: str,
    pipeline_config: Dict,
    share_config: Dict,
    updated_resources: Dict,
):
    """
    Update pipeline configuration - ONLY mutable fields.

    Immutable fields (will raise error if changed):
    - source_asset (source table)
    - scd_type

    Mutable fields (can be updated):
    - target_asset (target table name)
    - key_columns (validated against source table schema)
    - notifications
    - serverless
    - tags
    """
    try:
        # Get existing pipeline details
        from dbrx_api.jobs.dbrx_pipelines import get_pipeline_by_name
        from dbrx_api.jobs.dbrx_pipelines import validate_pipeline_keys

        existing_pipeline = get_pipeline_by_name(workspace_url, pipeline_name)

        if isinstance(existing_pipeline, str):
            error_msg = f"Failed to get existing pipeline {pipeline_name}: {existing_pipeline}"
            logger.error(error_msg)
            raise RuntimeError(error_msg)

        if not existing_pipeline or not existing_pipeline.spec:
            error_msg = f"Pipeline {pipeline_name} exists but has no spec"
            logger.error(error_msg)
            raise RuntimeError(error_msg)

        # Extract existing configuration
        existing_config = dict(existing_pipeline.spec.configuration) if existing_pipeline.spec.configuration else {}
        existing_source = existing_config.get("pipelines.source_table")
        existing_scd_type = existing_config.get("pipelines.scd_type")
        existing_keys = existing_config.get("pipelines.keys")

        logger.info(
            f"Existing pipeline config: source={existing_source}, scd_type={existing_scd_type}, keys={existing_keys}"
        )

        # Extract new configuration values
        new_source = pipeline_config.get("source_asset")
        new_target = pipeline_config.get("target_asset")
        new_scd_type = pipeline_config.get("scd_type")
        new_keys = pipeline_config.get("key_columns")

        # VALIDATION 1: Prevent source_asset changes (immutable)
        if new_source and existing_source and new_source != existing_source:
            error_msg = (
                f"Cannot change source_asset for existing pipeline '{pipeline_name}'. "
                f"Existing: '{existing_source}', Requested: '{new_source}'. "
                f"Source asset is immutable - delete and recreate the pipeline if you need to change it."
            )
            logger.error(error_msg)
            raise ValueError(error_msg)

        # VALIDATION 2: Prevent scd_type changes (immutable)
        if new_scd_type and existing_scd_type and new_scd_type != existing_scd_type:
            error_msg = (
                f"Cannot change scd_type for existing pipeline '{pipeline_name}'. "
                f"Existing: '{existing_scd_type}', Requested: '{new_scd_type}'. "
                f"SCD type is immutable - delete and recreate the pipeline if you need to change it."
            )
            logger.error(error_msg)
            raise ValueError(error_msg)

        # VALIDATION 3: Validate key_columns if changed
        if new_keys and existing_keys and new_keys != existing_keys:
            logger.info(
                f"Key columns changed for {pipeline_name}: '{existing_keys}' → '{new_keys}', validating against source table"
            )

            # Use existing source (since we can't change it)
            source_table = existing_source or new_source

            if not source_table:
                error_msg = f"Cannot validate key_columns for {pipeline_name} - no source_asset found"
                logger.error(error_msg)
                raise ValueError(error_msg)

            # Get workspace client for validation
            from datetime import datetime
            from datetime import timezone

            from databricks.sdk import WorkspaceClient
            from dbrx_api.dbrx_auth.token_gen import get_auth_token

            session_token = get_auth_token(datetime.now(timezone.utc))[0]
            w_client = WorkspaceClient(host=workspace_url, token=session_token)

            # Validate keys against source table schema
            keys_validation = validate_pipeline_keys(
                w_client=w_client,
                source_table=source_table,
                keys=new_keys,
            )

            if not keys_validation["success"]:
                error_msg = (
                    f"Invalid key_columns for pipeline '{pipeline_name}': {keys_validation['message']}. "
                    f"Invalid keys: {keys_validation['invalid_keys']}"
                )
                logger.error(error_msg)
                raise ValueError(error_msg)

            logger.info(f"Key columns validation passed for {pipeline_name}: {keys_validation['valid_keys']}")

        # Build updated configuration (only mutable fields)
        configuration = existing_config.copy()  # Start with existing config

        # Update target_table if provided
        if new_target:
            configuration["pipelines.target_table"] = new_target
            logger.info(f"Updating target_table: {new_target}")

        # Update key_columns if provided and validated
        if new_keys:
            configuration["pipelines.keys"] = new_keys
            logger.info(f"Updating key_columns: {new_keys}")

        # Get catalog and schema (pipeline-level overrides or share-level defaults)
        delta_share = share_config.get("delta_share", {})
        ext_catalog = (
            pipeline_config.get("ext_catalog_name")
            or delta_share.get("ext_catalog_name")
            or existing_pipeline.spec.catalog
        )
        ext_schema = (
            pipeline_config.get("ext_schema_name")
            or delta_share.get("ext_schema_name")
            or existing_pipeline.spec.target
        )

        logger.info(f"Updating pipeline configuration for {pipeline_name}")
        logger.debug(f"Updated configuration: {configuration}")

        # Extract libraries from existing pipeline (required by Databricks)
        libraries = existing_pipeline.spec.libraries if existing_pipeline.spec else None
        if not libraries:
            logger.warning(f"No libraries found in existing pipeline {pipeline_name}")

        # Build notifications list
        notifications_list = pipeline_config.get("notification", [])
        notifications = None
        if notifications_list:
            from databricks.sdk.service.pipelines import Notifications

            notifications = [
                Notifications(
                    email_recipients=notifications_list,
                    alerts=[
                        "on-update-failure",
                        "on-update-fatal-failure",
                        "on-update-success",
                        "on-flow-failure",
                    ],
                )
            ]

        # Update pipeline configuration
        result = update_pipeline_target_configuration(
            dltshr_workspace_url=workspace_url,
            pipeline_id=pipeline_id,
            pipeline_name=pipeline_name,
            configuration=configuration,
            catalog=ext_catalog,
            target=ext_schema,
            libraries=libraries,
            notifications=notifications,
            tags=pipeline_config.get("tags"),
            serverless=pipeline_config.get("serverless"),
        )

        if isinstance(result, str):
            error_msg = f"Failed to update pipeline config for {pipeline_name}: {result}"
            logger.error(error_msg)
            raise RuntimeError(error_msg)
        else:
            logger.success(f"Updated configuration for pipeline: {pipeline_name}")
            updated_resources["pipelines"].append(f"{pipeline_name} (config)")

    except Exception as e:
        logger.error(f"Failed to update pipeline configuration for {pipeline_name}: {e}")
        raise  # Re-raise exception to fail the entire provisioning process


async def _update_pipeline_schedule(
    workspace_url: str,
    pipeline_name: str,
    pipeline_id: str,
    pipeline_config: Dict,
    updated_resources: Dict,
):
    """
    Update, add, or remove schedule for a pipeline.

    Supports three operations:
    1. **Remove**: schedule = {"action": "remove"} - Deletes all schedules for the pipeline
    2. **Add**: schedule = {"cron": "...", "timezone": "..."} - Creates new schedule (if none exists)
    3. **Update**: schedule = {"cron": "...", "timezone": "..."} - Updates existing schedule (if exists)

    Examples:
        # Remove schedule
        schedule:
          action: "remove"

        # Add or update schedule
        schedule:
          cron: "0 0 0 * * ?"
          timezone: "UTC"
    """
    schedule = pipeline_config.get("schedule")

    if not schedule:
        logger.debug(f"No schedule config for {pipeline_name}, skipping schedule management")
        return

    try:
        # Get existing schedules for this pipeline
        schedules, _ = list_schedules(
            dltshr_workspace_url=workspace_url,
            pipeline_id=pipeline_id,
        )

        # Check if action is "remove"
        if isinstance(schedule, dict) and schedule.get("action") == "remove":
            if not schedules:
                logger.info(f"No schedules to remove for {pipeline_name}")
                return

            # Remove all schedules for this pipeline
            logger.info(f"Removing all schedules for {pipeline_name} ({len(schedules)} schedule(s))")
            from dbrx_api.jobs.dbrx_schedule import delete_schedule_for_pipeline

            result = delete_schedule_for_pipeline(
                dltshr_workspace_url=workspace_url,
                pipeline_id=pipeline_id,
            )

            # Check for success messages (deleted, successfully) or "no schedules found" (benign)
            if (
                "deleted" in result.lower()
                or "successfully" in result.lower()
                or "no schedules found" in result.lower()
            ):
                logger.success(f"Removed schedules for {pipeline_name}: {result}")
                updated_resources["schedules"].append(f"{pipeline_name} (removed)")
            elif "error" in result.lower():
                # Only raise if it's an actual error, not "no schedules found"
                error_msg = f"Failed to remove schedules for {pipeline_name}: {result}"
                logger.error(error_msg)
                raise RuntimeError(error_msg)
            else:
                # Unknown result - log and continue (don't fail)
                logger.warning(f"Schedule removal result for {pipeline_name}: {result}")
                updated_resources["schedules"].append(f"{pipeline_name} (removal attempted)")
            return

        # Extract cron and timezone from schedule config
        if isinstance(schedule, dict):
            # Handle both v1.0 and v2.0 schedule formats
            new_cron = schedule.get("cron")
            new_timezone = schedule.get("timezone", "UTC")

            # v1.0 format: schedule has source_asset as key with nested cron/timezone
            if not new_cron:
                schedule_keys = [k for k in schedule.keys() if k not in ["cron", "timezone", "action"]]
                if len(schedule_keys) == 1:
                    source_asset_key = schedule_keys[0]
                    nested_schedule = schedule[source_asset_key]
                    if isinstance(nested_schedule, dict):
                        new_cron = nested_schedule.get("cron")
                        new_timezone = nested_schedule.get("timezone", "UTC")
                        logger.info(f"[v1.0 FORMAT] Extracted cron from nested schedule for {pipeline_name}")
                    elif isinstance(nested_schedule, str) and nested_schedule.lower() == "continuous":
                        logger.warning(f"[v1.0 FORMAT] Continuous schedule not yet supported for {pipeline_name}")
                        return

            if not new_cron:
                logger.warning(f"No cron expression found in schedule config for {pipeline_name}, skipping")
                return

            # Case 1: No existing schedules - CREATE new schedule
            if not schedules:
                logger.info(f"No schedule found for {pipeline_name}, creating new one")
                await _create_schedule(workspace_url, pipeline_name, pipeline_id, schedule, pipeline_config)
                updated_resources["schedules"].append(f"{pipeline_name} (created)")
                return

            # Case 2: Existing schedule(s) - UPDATE existing schedule
            job_id = schedules[0]["job_id"]
            job_name = schedules[0]["job_name"]
            existing_cron = schedules[0].get("cron_schedule", {})

            logger.info(f"Found existing schedule for {pipeline_name} (job: {job_name}), checking for updates")

            # Check if cron expression changed
            cron_changed = existing_cron.get("cron_expression") != new_cron
            timezone_changed = existing_cron.get("timezone") != new_timezone

            if cron_changed:
                logger.info(
                    f"Updating cron for {pipeline_name}: '{existing_cron.get('cron_expression')}' → '{new_cron}'"
                )
                result = update_schedule_for_pipeline(
                    dltshr_workspace_url=workspace_url,
                    job_id=job_id,
                    cron_expression=new_cron,
                )
                if isinstance(result, str) and "success" in result.lower():
                    logger.success(f"Updated cron for {pipeline_name}: {new_cron}")
                    updated_resources["schedules"].append(f"{pipeline_name} (cron updated)")
                elif isinstance(result, str):
                    error_msg = f"Failed to update cron for {pipeline_name}: {result}"
                    logger.error(error_msg)
                    raise RuntimeError(error_msg)
                else:
                    logger.success(f"Updated cron for {pipeline_name}: {new_cron}")
                    updated_resources["schedules"].append(f"{pipeline_name} (cron updated)")

            if timezone_changed:
                logger.info(
                    f"Updating timezone for {pipeline_name}: '{existing_cron.get('timezone')}' → '{new_timezone}'"
                )
                result = update_timezone_for_schedule(
                    dltshr_workspace_url=workspace_url,
                    job_id=job_id,
                    time_zone=new_timezone,
                )
                if isinstance(result, str) and "success" in result.lower():
                    logger.success(f"Updated timezone for {pipeline_name}: {new_timezone}")
                    updated_resources["schedules"].append(f"{pipeline_name} (timezone updated)")
                elif isinstance(result, str):
                    error_msg = f"Failed to update timezone for {pipeline_name}: {result}"
                    logger.error(error_msg)
                    raise RuntimeError(error_msg)
                else:
                    logger.success(f"Updated timezone for {pipeline_name}: {new_timezone}")
                    updated_resources["schedules"].append(f"{pipeline_name} (timezone updated)")

            if not cron_changed and not timezone_changed:
                logger.info(f"Schedule for {pipeline_name} unchanged (cron: {new_cron}, timezone: {new_timezone})")

        elif isinstance(schedule, str) and schedule.lower() == "continuous":
            logger.warning(f"Continuous schedules not yet supported for {pipeline_name}")

    except Exception as e:
        logger.error(f"Failed to update schedule for {pipeline_name}: {e}")
        raise  # Re-raise exception to fail the entire provisioning process


async def _create_schedule(
    workspace_url: str,
    pipeline_name: str,
    pipeline_id: str,
    schedule: Any,
    pipeline_config: Dict,
):
    """Create a new schedule for a pipeline."""
    logger.info(
        f"Attempting to create schedule for {pipeline_name}, schedule type: {type(schedule)}, value: {schedule}"
    )

    if isinstance(schedule, str) and schedule.lower() == "continuous":
        logger.warning(f"Continuous schedules not yet supported for {pipeline_name}")
        return

    if isinstance(schedule, dict):
        # Handle both v1.0 and v2.0 schedule formats
        cron_expression = schedule.get("cron")
        timezone = schedule.get("timezone", "UTC")

        # v1.0 format: schedule has source_asset as key with nested cron/timezone
        if not cron_expression:
            # Check if this is v1.0 format with source_asset as key
            schedule_keys = [k for k in schedule.keys() if k not in ["cron", "timezone"]]
            if len(schedule_keys) == 1:
                source_asset_key = schedule_keys[0]
                nested_schedule = schedule[source_asset_key]
                if isinstance(nested_schedule, dict):
                    cron_expression = nested_schedule.get("cron")
                    timezone = nested_schedule.get("timezone", "UTC")
                    logger.info(f"[v1.0 FORMAT] Extracted cron from nested schedule for {pipeline_name}")
                elif isinstance(nested_schedule, str):
                    # v1.0 continuous format
                    if nested_schedule.lower() == "continuous":
                        logger.warning(f"[v1.0 FORMAT] Continuous schedule not yet supported for {pipeline_name}")
                        cron_expression = None

        logger.debug(f"Extracted schedule for {pipeline_name} - cron: {cron_expression}, timezone: {timezone}")

        if cron_expression:
            job_name = f"{pipeline_name}_schedule"
            result = create_schedule_for_pipeline(
                dltshr_workspace_url=workspace_url,
                job_name=job_name,
                pipeline_id=pipeline_id,
                cron_expression=cron_expression,
                time_zone=timezone,
                paused=False,
                email_notifications=pipeline_config.get("notification", []),
                tags=pipeline_config.get("tags", {}),
                description=pipeline_config.get("description"),
            )

            if isinstance(result, str):
                if "already exists" in result.lower():
                    logger.info(f"Job {job_name} already exists - verifying schedule is active")
                    # Verify the existing schedule
                    try:
                        schedules_verify, _ = list_schedules(workspace_url, pipeline_id)
                        if schedules_verify:
                            logger.success(f"Schedule for {pipeline_name} exists and is active (job: {job_name})")
                        else:
                            logger.warning(
                                f"Job {job_name} exists but no active schedule found for pipeline - may need manual cleanup in Databricks Workflows"
                            )
                    except Exception as verify_error:
                        logger.warning(f"Could not verify schedule for {pipeline_name}: {verify_error}")
                elif "success" in result.lower() or "created" in result.lower():
                    logger.success(f"Created schedule for {pipeline_name} (job: {job_name}, cron: {cron_expression})")
                else:
                    error_msg = f"Failed to create schedule for {pipeline_name}: {result}"
                    logger.error(error_msg)
                    raise RuntimeError(error_msg)
            else:
                # Dict response - success
                logger.success(f"Created schedule for {pipeline_name} (job: {job_name})")
