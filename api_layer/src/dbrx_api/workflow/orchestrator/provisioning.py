"""
Share Pack Provisioning - FULL Implementation

Implements complete provisioning with actual Databricks API calls.
Tracks all resources in database with rollback support.
"""

from typing import Any
from typing import Dict
from urllib.parse import urlparse

import requests
from dbrx_api.workflow.db.repository_pipeline import PipelineRepository
from dbrx_api.workflow.db.repository_recipient import RecipientRepository
from dbrx_api.workflow.db.repository_share import ShareRepository
from dbrx_api.workflow.orchestrator.pipeline_flow import _rollback_pipelines
from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines
from dbrx_api.workflow.orchestrator.recipient_flow import ensure_recipients
from dbrx_api.workflow.orchestrator.share_flow import _rollback_shares
from dbrx_api.workflow.orchestrator.share_flow import ensure_shares
from dbrx_api.workflow.orchestrator.status_tracker import StatusTracker
from loguru import logger


def validate_sharepack_config(config: Dict[str, Any]) -> None:
    """
    Validate sharepack configuration consistency for NEW/UPDATE strategies.

    You can pass recipients alone, shares alone, or schedules alone (shares with pipelines).
    At least one of recipient or share must be non-empty.

    Ensures:
    1. Required: metadata; recipient and share are lists; at least one of them non-empty
    2. Recipients: each has non-empty name; type D2D or D2O; D2D has recipient_databricks_org (no recipient_ips); D2O no recipient_databricks_org; contact email valid if set; token_expiry >= 0; no duplicate names
    3. Shares: each has non-empty name; if pipelines present, delta_share with ext_catalog_name and ext_schema_name; recipients a list
    4. When share_assets are specified: every asset must have a pipeline with that source_asset (fail with request for pipeline details if missing)
    5. Every non-continuous pipeline must have schedule info (cron/timezone or continuous)
    6. Share asset strings are non-empty qualified names (no empty segments)

    Args:
        config: Full sharepack configuration dictionary

    Raises:
        ValueError: If validation fails
    """
    logger.info("=" * 80)
    logger.info("SHAREPACK CONFIGURATION VALIDATION")
    logger.info("=" * 80)

    if not isinstance(config.get("metadata"), dict):
        raise ValueError("Share pack config must contain 'metadata' section")

    recipients = config.get("recipient")
    if not isinstance(recipients, list):
        raise ValueError("Share pack config must contain 'recipient' section (list)")

    shares = config.get("share")
    if not isinstance(shares, list):
        raise ValueError("Share pack config must contain 'share' section (list)")

    if not recipients and not shares:
        raise ValueError(
            "Share pack must contain at least one of: 'recipient' or 'share'. "
            "You can pass recipients alone, shares alone, or schedules alone (shares with pipelines)."
        )

    seen_recipient_names = set()
    for idx, recip in enumerate(recipients):
        if not isinstance(recip, dict):
            raise ValueError(f"Recipient at index {idx} must be a dictionary")
        name = recip.get("name")
        if not name or not str(name).strip():
            raise ValueError(f"Recipient at index {idx} must have a non-empty 'name' field")
        name = str(name).strip()
        if name in seen_recipient_names:
            raise ValueError(f"Duplicate recipient name: '{name}'")
        seen_recipient_names.add(name)

        recip_type = recip.get("type")
        if not recip_type or str(recip_type).strip().upper() not in ("D2D", "D2O"):
            raise ValueError(f"Recipient '{name}': 'type' must be D2D or D2O (got: {recip_type!r})")
        recip_type = str(recip_type).strip().upper()

        if recip_type == "D2D":
            org = recip.get("recipient_databricks_org")
            if not org or not str(org).strip():
                raise ValueError(f"Recipient '{name}' (D2D): 'recipient_databricks_org' is required")
            if recip.get("recipient_ips"):
                raise ValueError(f"Recipient '{name}' (D2D): cannot have 'recipient_ips' (D2O only)")
        else:
            if recip.get("recipient_databricks_org"):
                raise ValueError(f"Recipient '{name}' (D2O): must not set 'recipient_databricks_org' (D2D only)")

        contact = recip.get("recipient")
        if contact is not None and str(contact).strip():
            c = str(contact).strip()
            if "@" not in c or "." not in c.split("@")[-1]:
                raise ValueError(f"Recipient '{name}': invalid contact email in 'recipient': {contact!r}")

        token_expiry = recip.get("token_expiry")
        if token_expiry is not None:
            try:
                te = int(token_expiry)
                if te < 0:
                    raise ValueError(f"Recipient '{name}': token_expiry must be non-negative (got: {te})")
            except TypeError:
                raise ValueError(f"Recipient '{name}': token_expiry must be a number (got: {token_expiry!r})")

        for list_field in ("recipient_ips", "recipient_ips_to_add", "recipient_ips_to_remove"):
            val = recip.get(list_field)
            if val is not None and not isinstance(val, list):
                raise ValueError(f"Recipient '{name}': '{list_field}' must be a list (got: {type(val).__name__})")

    for idx, share_config in enumerate(shares):
        if not isinstance(share_config, dict):
            raise ValueError(f"Share at index {idx} must be a dictionary")

        share_name = share_config.get("name")
        if not share_name or not str(share_name).strip():
            raise ValueError(f"Share at index {idx} must have a non-empty 'name' field")
        share_name = str(share_name).strip()

        share_assets = share_config.get("share_assets", [])
        if not isinstance(share_assets, list):
            raise ValueError(f"Share '{share_name}': 'share_assets' must be a list")

        for asset in share_assets:
            if not asset or not str(asset).strip():
                raise ValueError(f"Share '{share_name}': share_assets must not contain empty strings")
            parts = str(asset).strip().split(".")
            if not parts or any(not p.strip() for p in parts):
                raise ValueError(
                    f"Share '{share_name}': invalid asset '{asset}' (use qualified names e.g. catalog.schema.table)"
                )

        pipelines = share_config.get("pipelines", [])
        if not isinstance(pipelines, list):
            raise ValueError(f"Share '{share_name}': 'pipelines' must be a list")

        if pipelines:
            delta_share = share_config.get("delta_share")
            if not isinstance(delta_share, dict):
                raise ValueError(
                    f"Share '{share_name}' has pipelines but missing or invalid 'delta_share' section. "
                    "delta_share must contain ext_catalog_name and ext_schema_name."
                )
            ext_catalog = (
                delta_share.get("ext_catalog_name") if isinstance(delta_share.get("ext_catalog_name"), str) else ""
            )
            ext_schema = (
                delta_share.get("ext_schema_name") if isinstance(delta_share.get("ext_schema_name"), str) else ""
            )
            if not ext_catalog or not ext_catalog.strip():
                raise ValueError(
                    f"Share '{share_name}': delta_share.ext_catalog_name is required when pipelines are defined"
                )
            if not ext_schema or not ext_schema.strip():
                raise ValueError(
                    f"Share '{share_name}': delta_share.ext_schema_name is required when pipelines are defined"
                )
            recipients = share_config.get("recipients")
            if not isinstance(recipients, list):
                raise ValueError(f"Share '{share_name}': 'recipients' must be a list (can be empty)")
            for pipe in pipelines:
                if not isinstance(pipe, dict):
                    continue
                pipeline_name = pipe.get("name_prefix", f"<index {pipelines.index(pipe)}>")
                schedule = pipe.get("schedule")
                is_continuous = False
                has_cron = False
                if isinstance(schedule, str) and str(schedule).strip().lower() == "continuous":
                    is_continuous = True
                elif isinstance(schedule, dict):
                    if schedule.get("cron") and str(schedule.get("cron", "")).strip():
                        has_cron = True
                    else:
                        schedule_keys = [k for k in schedule.keys() if k not in ("cron", "timezone")]
                        if len(schedule_keys) == 1:
                            nested = schedule.get(schedule_keys[0])
                            if isinstance(nested, str) and str(nested).strip().lower() == "continuous":
                                is_continuous = True
                            elif isinstance(nested, dict) and nested.get("cron"):
                                has_cron = True
                if not is_continuous and not has_cron:
                    raise ValueError(
                        f"Pipeline '{pipeline_name}' in share '{share_name}' is not continuous but has no schedule info. "
                        "Please provide schedule details: either schedule.cron and schedule.timezone (v2.0), "
                        "or schedule.<source_asset>.cron and timezone (v1.0), or set schedule to 'continuous'."
                    )

        if not share_assets:
            logger.debug(f"Share '{share_name}' has no share_assets, skipping pipeline validation")
            continue

        pipeline_source_assets = set()
        for pipeline in pipelines:
            if isinstance(pipeline, dict):
                source_asset = pipeline.get("source_asset")
                if source_asset and str(source_asset).strip():
                    pipeline_source_assets.add(str(source_asset).strip())

        missing_pipelines = []
        for asset in share_assets:
            a = str(asset).strip()
            if a not in pipeline_source_assets:
                missing_pipelines.append(a)
                logger.error(f"✗ Share asset '{a}' in share '{share_name}' has no corresponding pipeline")
            else:
                logger.info(f"✓ Share asset '{a}' has pipeline")

        if missing_pipelines:
            error_msg = (
                f"Validation failed for share '{share_name}': "
                f"{len(missing_pipelines)} share asset(s) do not have corresponding pipelines.\n"
                f"Missing pipelines for: {', '.join(missing_pipelines)}\n\n"
                f"REQUIREMENT: When share_assets are specified, every asset must have a pipeline "
                f"with that asset as 'source_asset'.\n\n"
                f"Please provide pipeline details for the missing asset(s): add a 'pipelines' entry "
                f"with name_prefix, source_asset (matching the asset), schedule (cron or continuous), "
                f"and other pipeline config; or remove the asset(s) from share_assets."
            )
            raise ValueError(error_msg)

    logger.info("=" * 80)
    logger.info("✓ ALL SHAREPACK VALIDATIONS PASSED")
    logger.info("=" * 80)


def validate_metadata(metadata: Dict[str, Any]) -> None:
    """
    Validate metadata section before provisioning starts.

    Performs comprehensive validation:
    1. Email format validation (all email fields)
    2. Delta share region check (AM or EMEA)
    3. Approver status must be 'approved'
    4. ServiceNow ticket required
    5. Workspace URL reachability check

    Args:
        metadata: Metadata dictionary from share pack config

    Raises:
        ValueError: If any validation fails
    """
    logger.info("=" * 80)
    logger.info("METADATA VALIDATION")
    logger.info("=" * 80)

    # 1. Validate emails (already validated by Pydantic, but double-check for runtime safety)
    email_fields = ["requestor", "contact_email", "configurator", "approver", "executive_team"]
    for field in email_fields:
        if field in metadata:
            value = metadata[field]
            emails = [email.strip() for email in value.split(",")]
            for email in emails:
                if not email:
                    continue
                if "@" not in email or "." not in email.split("@")[-1]:
                    raise ValueError(f"Invalid email in {field}: {email}")
            logger.info(f"✓ {field}: {value}")

    # 2. Validate delta_share_region (AM or EMEA)
    region = metadata.get("delta_share_region", "").upper()
    if region not in ("AM", "EMEA"):
        raise ValueError(f"delta_share_region must be AM or EMEA, got: {region}")
    logger.info(f"✓ delta_share_region: {region}")

    # 3. Validate approver_status is 'approved'
    approver_status = metadata.get("approver_status", "").lower()
    if approver_status != "approved":
        raise ValueError(
            f"Cannot proceed with provisioning: approver_status is '{approver_status}' "
            f"(must be 'approved'). Current status indicates the request has not been approved."
        )
    logger.info(f"✓ approver_status: {approver_status}")

    # 4. Validate ServiceNow ticket is provided
    servicenow_ticket = metadata.get("servicenow_ticket") or metadata.get("servicenow")
    if not servicenow_ticket or not str(servicenow_ticket).strip():
        raise ValueError("ServiceNow ticket number or link is required for provisioning")
    logger.info(f"✓ servicenow_ticket: {servicenow_ticket}")

    # 5. Validate workspace_url is reachable
    workspace_url = metadata.get("workspace_url", "")
    if not workspace_url:
        raise ValueError("workspace_url is required")

    # Check URL format
    if not workspace_url.startswith("https://"):
        raise ValueError(f"workspace_url must be HTTPS: {workspace_url}")

    # Parse URL and validate domain
    try:
        parsed = urlparse(workspace_url)
        hostname = parsed.hostname

        # Check for valid Databricks patterns
        valid_patterns = [
            ".azuredatabricks.net",
            ".cloud.databricks.com",
            ".gcp.databricks.com",
        ]

        if not any(hostname.endswith(pattern) for pattern in valid_patterns):
            raise ValueError(f"workspace_url does not match valid Databricks patterns: {workspace_url}")

        # Check reachability (HEAD request with timeout)
        logger.info(f"Checking workspace URL reachability: {workspace_url}")
        try:
            response = requests.head(workspace_url, timeout=10, allow_redirects=True)
            if response.status_code >= 500:
                raise ValueError(f"Workspace URL returned server error (HTTP {response.status_code}): {workspace_url}")
            logger.info(f"✓ workspace_url is reachable: {workspace_url} (HTTP {response.status_code})")
        except requests.exceptions.Timeout:
            raise ValueError(f"Workspace URL timed out (not reachable): {workspace_url}")
        except requests.exceptions.ConnectionError:
            raise ValueError(f"Workspace URL connection failed (not reachable): {workspace_url}")
        except requests.exceptions.RequestException as e:
            # Allow other HTTP errors (401, 403, etc.) as they indicate the server is reachable
            logger.warning(f"Workspace URL returned HTTP error but is reachable: {e}")
            logger.info(f"✓ workspace_url is reachable (server responded): {workspace_url}")

    except ValueError:
        raise
    except Exception as e:
        raise ValueError(f"Invalid workspace_url: {e}")

    logger.info("=" * 80)
    logger.info("✓ ALL METADATA VALIDATIONS PASSED")
    logger.info("=" * 80)


async def provision_sharepack_new(pool, share_pack: Dict[str, Any]):
    """
    Provision a share pack using NEW strategy (create all entities from scratch).

    This implementation calls actual Databricks APIs.

    Args:
        pool: asyncpg connection pool
        share_pack: Share pack dict from database (includes config as JSONB)

    Raises:
        Exception: If provisioning fails
    """
    share_pack_id = share_pack["share_pack_id"]
    tracker = StatusTracker(pool, share_pack_id)

    # Initialize repositories
    recipient_repo = RecipientRepository(pool)
    share_repo = ShareRepository(pool)
    pipeline_repo = PipelineRepository(pool)

    # Track created resources for rollback
    created_resources = {
        "recipients": [],
        "shares": [],
        "pipelines": [],
    }

    # Track database IDs for rollback (append whenever we create in Databricks so rollback can run)
    created_db_records = {
        "recipients": [],
        "shares": [],
        "pipelines": [],
    }
    current_step = ""
    share_rollback_list = []
    pipeline_rollback_list = []

    try:
        import json

        # Parse config if it's a JSON string
        config = share_pack["config"]
        if isinstance(config, str):
            config = json.loads(config)

        workspace_url = config["metadata"]["workspace_url"]

        logger.info(f"Starting NEW strategy provisioning for {share_pack_id}")
        logger.info(f"Target workspace: {workspace_url}")

        # Validate metadata before proceeding
        current_step = "Step 0/8: Validating metadata and configuration"
        await tracker.update(current_step)
        validate_metadata(config["metadata"])
        validate_sharepack_config(config)

        # Step 1: Skip tenant/project resolution for MVP
        current_step = "Step 1/8: Initializing provisioning"
        await tracker.update(current_step)
        logger.debug("Skipping tenant/project resolution for MVP")

        # Step 2: Ensure recipients (create if missing, update if exists; strategy-agnostic, with rollback)
        current_step = "Step 2/8: Creating/updating recipients"
        await tracker.update(current_step)
        await ensure_recipients(
            workspace_url=workspace_url,
            recipients_config=config["recipient"],
            configurator=config["metadata"]["configurator"],
            share_pack_id=share_pack_id,
            recipient_repo=recipient_repo,
            created_db_records=created_db_records,
            created_resources=created_resources,
        )

        # Step 3: Validate recipient references
        current_step = "Step 3/8: Validating recipient references"
        await tracker.update(current_step)
        logger.info("Validating that all recipients referenced in shares exist...")

        # Get all recipients declared in YAML
        yaml_recipients = {r["name"] for r in config["recipient"]}

        # Get all recipients referenced in shares
        referenced_recipients = set()
        for share_config in config["share"]:
            referenced_recipients.update(share_config.get("recipients", []))

        # Find recipients not in YAML
        unknown_recipients = referenced_recipients - yaml_recipients

        if unknown_recipients:
            logger.info(f"Found {len(unknown_recipients)} recipient(s) not in YAML, checking Databricks...")
            from dbrx_api.dltshr.recipient import get_recipients

            # Check if each unknown recipient exists in Databricks
            missing_recipients = []
            for recipient_name in unknown_recipients:
                try:
                    logger.debug(f"Checking if recipient '{recipient_name}' exists in Databricks...")
                    existing = get_recipients(recipient_name, workspace_url)
                    if existing:
                        logger.info(f"✓ Recipient '{recipient_name}' found in Databricks (not in YAML)")
                    else:
                        logger.error(f"✗ Recipient '{recipient_name}' not found in YAML or Databricks")
                        missing_recipients.append(recipient_name)
                except Exception as check_error:
                    logger.warning(f"Could not verify recipient '{recipient_name}' in Databricks: {check_error}")
                    logger.warning(f"Assuming recipient '{recipient_name}' exists (verification failed)")
                    # Don't add to missing_recipients - assume it exists if verification fails

            if missing_recipients:
                error_msg = (
                    f"The following recipients are referenced in shares but do not exist:\n"
                    f"  Missing recipients: {', '.join(missing_recipients)}\n\n"
                    f"These recipients are:\n"
                    f"  - NOT declared in your YAML recipient section\n"
                    f"  - NOT found in Databricks workspace\n\n"
                    f"Please either:\n"
                    f"  1. Add them to the 'recipient' section in your YAML, OR\n"
                    f"  2. Create them in Databricks first, OR\n"
                    f"  3. Remove the references from your shares"
                )
                raise ValueError(error_msg)

        logger.success("All recipient references validated successfully")

        # Step 4: Create/update shares (strategy-agnostic: create if missing, update if exists; rollback on failure)
        current_step = "Step 4/8: Creating/updating shares"
        await tracker.update(current_step)
        share_rollback_list = await ensure_shares(
            workspace_url=workspace_url,
            shares_config=config["share"],
            share_pack_id=share_pack_id,
            share_repo=share_repo,
            created_db_records=created_db_records,
            created_resources=created_resources,
        )

        # Step 5/6: Ensure pipelines and schedules (create if missing, update if exists; rollback on failure)
        current_step = "Step 5/8: Creating/updating DLT pipelines and schedules"
        await tracker.update(current_step)
        pipeline_rollback_list = await ensure_pipelines(
            workspace_url=workspace_url,
            shares_config=config["share"],
            share_pack_id=share_pack_id,
            share_repo=share_repo,
            pipeline_repo=pipeline_repo,
            created_db_records=created_db_records,
            created_resources=created_resources,
        )

        # Step 7: Mark as completed
        current_step = "Step 6/8: Pipelines and schedules complete"
        await tracker.update(current_step)
        await tracker.complete()

        logger.success(f"Share pack {share_pack_id} provisioned successfully")
        logger.info(
            f"Created {len(created_resources['recipients'])} recipients, "
            f"{len(created_resources['shares'])} shares, "
            f"{len(created_resources['pipelines'])} pipelines"
        )

    except Exception as e:
        await tracker.fail(str(e), current_step or "Provisioning failed")
        logger.error(f"Provisioning failed for {share_pack_id}: {e}", exc_info=True)
        logger.warning(f"Resources created before failure: {created_resources}")

        # Rollback: Undo pipeline changes first, then share changes, then DB records
        if pipeline_rollback_list:
            logger.info("Rolling back pipeline changes in Databricks")
            try:
                _rollback_pipelines(pipeline_rollback_list, workspace_url)
            except Exception as rb_err:
                logger.error(f"Pipeline rollback failed: {rb_err}", exc_info=True)

        if share_rollback_list:
            logger.info("Rolling back share changes in Databricks")
            try:
                _rollback_shares(share_rollback_list, workspace_url)
            except Exception as rb_err:
                logger.error(f"Share rollback failed: {rb_err}", exc_info=True)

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
                        request_source="share_pack",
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
                        request_source="share_pack",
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
                        request_source="share_pack",
                    )
                    logger.info(f"Rolled back recipient {recipient_id}")
                except Exception as rb_error:
                    logger.error(f"Failed to rollback recipient {recipient_id}: {rb_error}")

            logger.success("Database rollback completed")
        except Exception as rollback_error:
            logger.error(f"Rollback failed: {rollback_error}", exc_info=True)

        raise
