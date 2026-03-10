"""
Share Pack Provisioning - FULL Implementation

Implements complete provisioning with actual Databricks API calls.
Tracks all resources in database with rollback support.
"""

import asyncio
import copy
from typing import Any
from typing import Dict
from typing import List
from urllib.parse import urlparse

import requests
from dbrx_api.workflow.db.repository_activation_token import RecipientActivationTokenRepository
from dbrx_api.workflow.db.repository_pipeline import PipelineRepository
from dbrx_api.workflow.db.repository_recipient import RecipientRepository
from dbrx_api.workflow.db.repository_share import ShareRepository
from dbrx_api.workflow.orchestrator.db_persist import persist_activation_tokens_to_db
from dbrx_api.workflow.orchestrator.db_persist import persist_pipelines_to_db
from dbrx_api.workflow.orchestrator.db_persist import persist_recipients_to_db
from dbrx_api.workflow.orchestrator.db_persist import persist_shares_to_db
from dbrx_api.workflow.orchestrator.db_persist import propagate_share_ids_to_pipelines
from dbrx_api.workflow.orchestrator.pipeline_flow import _rollback_pipelines
from dbrx_api.workflow.orchestrator.pipeline_flow import delete_pipelines_for_removed_assets
from dbrx_api.workflow.orchestrator.pipeline_flow import ensure_pipelines
from dbrx_api.workflow.orchestrator.pipeline_flow import refresh_and_attach_pipeline_targets
from dbrx_api.workflow.orchestrator.recipient_flow import _rollback_recipients
from dbrx_api.workflow.orchestrator.recipient_flow import apply_deferred_token_operations
from dbrx_api.workflow.orchestrator.recipient_flow import ensure_recipients
from dbrx_api.workflow.orchestrator.share_flow import _rollback_shares
from dbrx_api.workflow.orchestrator.share_flow import ensure_shares
from dbrx_api.workflow.orchestrator.status_tracker import StatusTracker
from loguru import logger


def propagate_shared_pipeline_configs(config: Dict[str, Any]) -> None:
    """Pre-process share pack config: copy pipeline details across shares.

    When the same pipeline_name appears in multiple shares, the first share
    that defines the full config (source_asset, schedule, etc.) is the
    authoritative source.  Subsequent shares that reference the same
    pipeline_name but omit details get them copied from the first occurrence.

    This allows users to define a pipeline once and simply reference it by
    name in other shares within the same share pack.

    Mutates config in-place.
    """
    shares: List[Dict[str, Any]] = config.get("share") or []
    if not shares:
        return

    # Build a registry of fully-defined pipeline configs keyed by pipeline_name
    pipeline_registry: Dict[str, Dict[str, Any]] = {}

    # First pass: collect fully-defined pipeline configs
    for share_config in shares:
        for pipe in share_config.get("pipelines") or []:
            if not isinstance(pipe, dict):
                continue
            name = str(pipe.get("name_prefix") or pipe.get("name") or "").strip()
            if not name:
                continue
            # A pipeline is "fully defined" if it has source_asset and schedule
            has_source = bool(pipe.get("source_asset") and str(pipe["source_asset"]).strip())
            has_schedule = bool(pipe.get("schedule"))
            if has_source and has_schedule and name not in pipeline_registry:
                pipeline_registry[name] = copy.deepcopy(pipe)

    if not pipeline_registry:
        return

    # Second pass: fill in missing details from the registry
    for share_config in shares:
        pipelines = share_config.get("pipelines") or []
        for i, pipe in enumerate(pipelines):
            if not isinstance(pipe, dict):
                continue
            name = str(pipe.get("name_prefix") or pipe.get("name") or "").strip()
            if not name or name not in pipeline_registry:
                continue

            template = pipeline_registry[name]
            # Copy missing fields from the template (first fully-defined occurrence)
            for key, value in template.items():
                if key in ("name_prefix", "name"):
                    continue  # don't overwrite the name field
                if key not in pipe or pipe[key] is None or (isinstance(pipe[key], str) and not pipe[key].strip()):
                    pipe[key] = copy.deepcopy(value)

    count = len(pipeline_registry)
    if count:
        logger.info(
            "Pipeline config propagation: {} pipeline(s) available for cross-share reuse",
            count,
        )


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
            # Validate recipients (support both declarative and explicit approaches)
            recipients = share_config.get("recipients")
            recipients_to_add = share_config.get("recipients_to_add")
            recipients_to_remove = share_config.get("recipients_to_remove")

            # Check that at least one recipient field is valid
            if recipients is not None and not isinstance(recipients, list):
                raise ValueError(f"Share '{share_name}': 'recipients' must be a list (can be empty)")
            if recipients_to_add is not None and not isinstance(recipients_to_add, list):
                raise ValueError(f"Share '{share_name}': 'recipients_to_add' must be a list")
            if recipients_to_remove is not None and not isinstance(recipients_to_remove, list):
                raise ValueError(f"Share '{share_name}': 'recipients_to_remove' must be a list")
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

        # NOTE: share_asset-to-pipeline matching is now done in
        # validate_pipeline_source_uniqueness() which has DB access for
        # helpful error messages (e.g. suggesting existing pipeline names).
        if share_assets:
            pipeline_source_assets = set()
            for pipeline in pipelines:
                if isinstance(pipeline, dict):
                    source_asset = pipeline.get("source_asset")
                    if source_asset and str(source_asset).strip():
                        pipeline_source_assets.add(str(source_asset).strip())
            for asset in share_assets:
                a = str(asset).strip()
                if a in pipeline_source_assets:
                    logger.info(f"Share asset '{a}' has pipeline in YAML")

    logger.info("=" * 80)
    logger.info("✓ ALL SHAREPACK VALIDATIONS PASSED")
    logger.info("=" * 80)


async def validate_pipeline_source_uniqueness(
    config: Dict[str, Any],
    pipeline_repo: PipelineRepository,
) -> None:
    """Pre-flight check: reject pipelines with duplicate names or conflicting target assets.

    Rules:
    1. Multiple pipelines with the same source_asset are ALLOWED if they have
       different target_asset names and unique pipeline_names.
    2. pipeline_name must be unique — reject if an active pipeline with the same
       name already exists in the DB (gives a clear error before Databricks rejects it).
    3. target_table must be unique — reject if an active pipeline already writes to
       the same target_table under a different pipeline_name.

    This runs BEFORE any Databricks operations so there is nothing to roll back.

    Raises:
        ValueError: listing every conflict found (not fail-on-first).
    """
    shares: list[Dict[str, Any]] = config.get("share") or []
    if not shares:
        return

    violations: list[str] = []
    # Track pipeline names seen in THIS config to detect intra-config duplicates
    config_pipeline_names: Dict[str, str] = {}  # pipeline_name -> share_name
    # Track target_tables seen in THIS config to detect intra-config target conflicts
    # Maps target_table -> (pipeline_name, share_name)
    config_target_tables: Dict[str, tuple] = {}

    for share_config in shares:
        share_name = str(share_config.get("name", "")).strip()
        pipelines = share_config.get("pipelines") or []

        for pipe in pipelines:
            if not isinstance(pipe, dict):
                continue
            pipeline_name = str(pipe.get("name_prefix") or pipe.get("name") or "").strip()
            if not pipeline_name:
                continue

            # ── Check 1: pipeline_name tracking ────────────────────────────────
            # Same pipeline_name in multiple shares is ALLOWED — this is how you
            # share a pipeline across shares.  Just track it for reference.
            config_pipeline_names[pipeline_name] = share_name

            # Resolve source_asset (v2.0: explicit field; v1.0: schedule key)
            source_asset = pipe.get("source_asset")
            if not source_asset or not str(source_asset).strip():
                schedule = pipe.get("schedule", {})
                if isinstance(schedule, dict):
                    keys = [k for k in schedule.keys() if k not in ("cron", "timezone", "action")]
                    if len(keys) == 1:
                        source_asset = keys[0]
            if not source_asset or not str(source_asset).strip():
                continue
            source_asset = str(source_asset).strip()

            # Resolve target_table (same logic as _create_pipeline_and_schedule)
            target_table = str(pipe.get("target_asset") or source_asset.split(".")[-1]).strip()
            if not target_table:
                continue

            # ── Check 2: target_table uniqueness (intra-config) ───────────────
            # Same pipeline_name + same target_table across shares = ALLOWED
            # (it's the same pipeline shared across shares).
            # Different pipeline_name + same target_table = CONFLICT.
            if target_table in config_target_tables:
                other_name, other_share = config_target_tables[target_table]
                if other_name != pipeline_name:
                    violations.append(
                        f"  - Share '{share_name}', pipeline '{pipeline_name}': "
                        f"target_asset '{target_table}' is already used by pipeline "
                        f"'{other_name}' in share '{other_share}' within this share pack. "
                        f"A pipeline already exists for this target asset — do not create "
                        f"a new pipeline. Either use the same pipeline config ('{other_name}') "
                        f"for both shares, or reupload with a different target_asset name."
                    )
            config_target_tables[target_table] = (pipeline_name, share_name)

            # ── Check 3: target_table uniqueness (against DB) ─────────────────
            # Reject if an existing active pipeline in DB already writes to this
            # target_table under a different pipeline name.
            try:
                existing_by_target = await pipeline_repo.list_by_target_table(target_table, include_deleted=False)
            except Exception as db_err:
                logger.warning(
                    "DB lookup for target_table '{}' failed during pre-flight check: {}",
                    target_table,
                    db_err,
                )
                continue

            for rec in existing_by_target:
                existing_name = str(rec.get("pipeline_name") or "").strip()
                if existing_name and existing_name != pipeline_name:
                    violations.append(
                        f"  - Share '{share_name}', pipeline '{pipeline_name}': "
                        f"target_asset '{target_table}' already has an active pipeline "
                        f"named '{existing_name}' in the database. Do not create a new "
                        f"pipeline — a pipeline already exists for this target asset. "
                        f"Either use the existing pipeline name ('{existing_name}') with "
                        f"the same config for both shares, or reupload with a different "
                        f"target_asset name."
                    )
                    break  # one conflict per pipeline is enough

    # ── Check 4: every share_asset must have a corresponding pipeline ──────
    # If a share_asset has no pipeline in the YAML, look up the DB for an
    # existing pipeline whose source_table matches the asset and provide a
    # helpful error message.
    for share_config in shares:
        share_name = str(share_config.get("name", "")).strip()
        share_assets_raw = share_config.get("share_assets") or share_config.get("share_assets_to_add") or []
        if not share_assets_raw:
            continue

        # Build set of source_assets from YAML pipelines for this share
        yaml_source_assets: set = set()
        for pipe in share_config.get("pipelines") or []:
            if not isinstance(pipe, dict):
                continue
            sa = pipe.get("source_asset")
            if sa and str(sa).strip():
                yaml_source_assets.add(str(sa).strip())

        for asset in share_assets_raw:
            a = str(asset).strip()
            if not a or a in yaml_source_assets:
                continue
            # Asset has no pipeline in YAML — look in DB
            try:
                db_pipelines = await pipeline_repo.list_by_source_table(a, include_deleted=False)
            except Exception as db_err:
                logger.warning(f"DB lookup for source_table '{a}' failed: {db_err}")
                db_pipelines = []

            if db_pipelines:
                existing_name = db_pipelines[0].get("pipeline_name", "<unknown>")
                violations.append(
                    f"  - Share '{share_name}': asset '{a}' has no pipeline in YAML, "
                    f"but pipeline '{existing_name}' already exists in the database for "
                    f"this source asset. Add to your YAML pipelines section:\n"
                    f"      - name_prefix: {existing_name}\n"
                    f"        source_asset: {a}"
                )
            else:
                violations.append(
                    f"  - Share '{share_name}': asset '{a}' has no pipeline defined. "
                    f"No existing pipeline found in database or Databricks for this "
                    f"source asset. Please add full pipeline configuration to your YAML "
                    f"and resubmit:\n"
                    f"      - name_prefix: <pipeline_name>\n"
                    f"        source_asset: {a}\n"
                    f"        target_asset: <target_name>\n"
                    f"        schedule:\n"
                    f'          cron: "<cron_expression>"\n'
                    f'          timezone: "<timezone>"'
                )

    if violations:
        raise ValueError(
            "Pipeline validation failed:\n\n"
            + "\n".join(violations)
            + "\n\nPlease fix the conflicts in your YAML and resubmit."
        )

    logger.info("Pipeline name, target uniqueness, and source-asset coverage check passed")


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

    # 6. Validate authentication token works for this workspace
    logger.info("Validating authentication token for workspace...")
    try:
        from datetime import datetime
        from datetime import timezone

        from databricks.sdk import WorkspaceClient
        from dbrx_api.dbrx_auth.token_gen import get_auth_token

        # Generate token
        session_token = get_auth_token(datetime.now(timezone.utc))[0]

        # Create client and test with a lightweight API call
        w_client = WorkspaceClient(host=workspace_url, token=session_token)

        # Test authentication by listing recipients (limit 1 for speed)
        # This verifies: token is valid, workspace recognizes token, service principal has permissions
        try:
            list(w_client.recipients.list(max_results=1))
            logger.info(f"✓ Authentication token verified for workspace: {workspace_url}")
        except Exception as auth_error:
            auth_msg = str(auth_error)
            if "Invalid Token" in auth_msg or "400" in auth_msg:
                raise ValueError(
                    f"Authentication token does not work for workspace {workspace_url}.\n"
                    f"  Common causes:\n"
                    f"  1. Token generated for different account (check client_id/account_id in .env)\n"
                    f"  2. Service principal not added to this workspace\n"
                    f"  3. Wrong workspace URL in YAML metadata\n"
                    f"  Original error: {auth_msg}"
                )
            elif "403" in auth_msg or "PermissionDenied" in auth_msg:
                raise ValueError(
                    f"Service principal lacks permissions in workspace {workspace_url}.\n"
                    f"  Required: 'Metastore Admin' or 'Account Admin' role\n"
                    f"  Original error: {auth_msg}"
                )
            else:
                # Re-raise other errors
                raise ValueError(f"Authentication test failed for {workspace_url}: {auth_msg}")

    except ValueError:
        raise
    except Exception as test_error:
        logger.warning(f"Could not test authentication (proceeding anyway): {test_error}")
        # Don't fail on import errors or other unexpected issues - just warn

    logger.info("=" * 80)
    logger.info("✓ ALL METADATA VALIDATIONS PASSED")
    logger.info("=" * 80)


def _build_retry_yaml_message(
    failed_refreshes: List[Dict[str, Any]],
    config: Dict[str, Any],
) -> str:
    """Build a detailed error message with YAML retry instructions for failed pipeline refreshes.

    Groups failed pipelines by share name and reconstructs the minimal YAML needed
    to retry via an UPDATE upload.
    """
    metadata = config.get("metadata", {})
    workspace_url = metadata.get("workspace_url", "<workspace_url>")
    configurator = metadata.get("configurator", "<configurator>")
    shares_config = config.get("share") or []

    # Build lookup: share_name → share config (for delta_share fields)
    share_lookup: Dict[str, Dict[str, Any]] = {}
    for sc in shares_config:
        share_lookup[sc["name"]] = sc

    # Build lookup: (share_name, pipeline_name) → pipeline config (for schedule/scd fields)
    pipeline_lookup: Dict[str, Dict[str, Any]] = {}
    for sc in shares_config:
        for pipe in sc.get("pipelines") or []:
            if not isinstance(pipe, dict):
                continue
            p_name = str(pipe.get("name_prefix") or pipe.get("name") or "").strip()
            if p_name:
                pipeline_lookup[f"{sc['name']}|{p_name}"] = pipe

    # Group failures by share_name
    failures_by_share: Dict[str, List[Dict[str, Any]]] = {}
    for f in failed_refreshes:
        sn = f.get("share_name", "unknown")
        failures_by_share.setdefault(sn, []).append(f)

    # Build error detail section
    lines = [
        "Pipeline refresh/attachment failures detected.",
        "Resources (shares, recipients, pipelines) were created successfully in Databricks",
        "and persisted to the database. NO rollback was performed.",
        "",
        "Failed pipelines:",
    ]
    for i, f in enumerate(failed_refreshes, 1):
        lines.append(f"  {i}. Pipeline '{f['pipeline_name']}' (share: '{f.get('share_name', '?')}')")
        lines.append(f"     Error: {f.get('message', 'unknown')}")

    # Build retry YAML
    lines.append("")
    lines.append("To retry the failed pipelines, upload a new share pack YAML with strategy: UPDATE")
    lines.append("containing only the failed pipelines. This will re-trigger the pipeline refresh")
    lines.append("and attach the target assets to the respective shares.")
    lines.append("")
    lines.append("Example YAML to retry:")
    lines.append("")
    lines.append("---")
    lines.append("metadata:")
    lines.append(f"  strategy: UPDATE")
    lines.append(f"  workspace_url: {workspace_url}")
    lines.append(f"  configurator: {configurator}")
    lines.append("")
    lines.append("share:")

    for share_name, failures in failures_by_share.items():
        sc = share_lookup.get(share_name, {})
        delta_share = sc.get("delta_share") or {}
        ext_cat = delta_share.get("ext_catalog_name", "<ext_catalog_name>")
        ext_sch = delta_share.get("ext_schema_name", "<ext_schema_name>")

        lines.append(f"  - name: {share_name}")
        lines.append(f"    delta_share:")
        lines.append(f"      ext_catalog_name: {ext_cat}")
        lines.append(f"      ext_schema_name: {ext_sch}")

        # Collect share_assets (source tables) for failed pipelines
        share_assets = []
        for f in failures:
            src = f.get("source_table", "")
            if src and src not in share_assets:
                share_assets.append(src)
        if share_assets:
            lines.append(f"    share_assets:")
            for sa in share_assets:
                lines.append(f"      - {sa}")

        lines.append(f"    pipeline:")
        for f in failures:
            p_name = f["pipeline_name"]
            src = f.get("source_table", "<source_asset>")
            tgt = f.get("target_table", "<target_asset>")

            # Look up original schedule from config
            pipe_cfg = pipeline_lookup.get(f"{share_name}|{p_name}", {})
            schedule = pipe_cfg.get("schedule") or {}
            cron = schedule.get("cron", "<cron_expression>")
            tz = schedule.get("timezone", "UTC")

            lines.append(f"      - name_prefix: {p_name}")
            lines.append(f"        source_asset: {src}")
            lines.append(f"        target_asset: {tgt}")
            lines.append(f"        schedule:")
            lines.append(f'          cron: "{cron}"')
            lines.append(f'          timezone: "{tz}"')

    return "\n".join(lines)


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
    activation_token_repo = RecipientActivationTokenRepository(pool)
    share_repo = ShareRepository(pool)
    pipeline_repo = PipelineRepository(pool)

    # Track created resources for rollback
    created_resources = {
        "recipients": [],
        "shares": [],
        "pipelines": [],
    }

    current_step = ""
    recipient_rollback_list = []
    recipient_db_entries = []
    activation_token_entries: List[Dict[str, Any]] = []
    share_rollback_list = []
    share_db_entries = []
    pipeline_rollback_list = []
    pipeline_db_entries = []
    removed_assets_per_share: list = []
    added_assets_per_share: list = []
    pending_asset_additions: list = []
    failed_refreshes: list = []
    past_refresh_point = False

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
        current_step = "Step 0/10: Validating metadata and configuration"
        await tracker.update(current_step)
        validate_metadata(config["metadata"])
        propagate_shared_pipeline_configs(config)
        validate_sharepack_config(config)
        await validate_pipeline_source_uniqueness(config, pipeline_repo)

        # Step 1: Initialize and detect scope
        current_step = "Step 1/10: Initializing provisioning"
        await tracker.update(current_step)

        has_recipients = bool(config.get("recipient"))
        has_shares = bool(config.get("share"))
        logger.info(f"Provisioning scope: recipients={has_recipients}, shares={has_shares}")

        # Step 2: Ensure recipients (Databricks only — no DB writes)
        # Token operations (rotation, expiry) are deferred to after pipelines.
        recipient_warnings: list[str] = []
        deferred_token_ops: list = []
        if has_recipients:
            current_step = "Step 2/10: Creating/updating recipients (non-token ops)"
            await tracker.update(current_step)
            recipient_warnings, deferred_token_ops = await ensure_recipients(
                workspace_url=workspace_url,
                recipients_config=config["recipient"],
                rollback_list=recipient_rollback_list,
                db_entries=recipient_db_entries,
                created_resources=created_resources,
                activation_token_entries=activation_token_entries,
            )
        else:
            logger.info("No recipients in config - skipping recipient provisioning")
            await tracker.update("Step 2/10: Skipping recipients (not in config)")

        # Step 3: Validate recipient references in shares
        if has_shares:
            current_step = "Step 3/10: Validating recipient references"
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
        else:
            await tracker.update("Step 3/10: Skipping recipient validation (no shares)")

        # Step 4: Create/update shares WITHOUT assets (Databricks only — no DB writes)
        # Assets are NOT attached here.  Shares are created with recipients only.
        # Target assets will be attached after pipeline refresh (Step 6).
        if has_shares:
            current_step = "Step 4/10: Creating/updating shares (without assets — pipeline-first)"
            await tracker.update(current_step)
            await ensure_shares(
                workspace_url=workspace_url,
                shares_config=config["share"],
                rollback_list=share_rollback_list,
                db_entries=share_db_entries,
                created_resources=created_resources,
                removed_assets_per_share=removed_assets_per_share,
                added_assets_per_share=added_assets_per_share,
                defer_asset_additions=True,
                pending_asset_additions=pending_asset_additions,
            )

            # Step 4.5: Delete pipelines for removed assets (DB-first, Databricks fallback)
            for item in removed_assets_per_share:
                deleted_pipelines = await delete_pipelines_for_removed_assets(
                    workspace_url=workspace_url,
                    share_name=item["share_name"],
                    removed_assets=item["removed_assets"],
                    pipeline_repo=pipeline_repo,
                    ext_catalog_name=item.get("ext_catalog_name"),
                    ext_schema_name=item.get("ext_schema_name"),
                )
                if deleted_pipelines:
                    created_resources.setdefault("deleted_pipelines", []).extend(deleted_pipelines)
                    logger.info(
                        f"Deleted {len(deleted_pipelines)} pipeline(s) for removed assets "
                        f"from share '{item['share_name']}': {deleted_pipelines}"
                    )
        else:
            logger.info("No shares in config - skipping share provisioning")
            await tracker.update("Step 4/10: Skipping shares (not in config)")

        # Step 5: Create/update pipelines and schedules (Databricks only — no DB writes)
        if has_shares:
            current_step = "Step 5/10: Creating/updating DLT pipelines and schedules"
            await tracker.update(current_step)
            await ensure_pipelines(
                workspace_url=workspace_url,
                shares_config=config["share"],
                rollback_list=pipeline_rollback_list,
                db_entries=pipeline_db_entries,
                created_resources=created_resources,
            )

            # Step 6: Refresh newly created pipelines and attach TARGET assets to shares.
            # - Newly created pipelines (action="created") are refreshed (full_refresh)
            #   so that the target table is materialised in Databricks.
            # - Already-existing pipelines skip refresh (target already exists).
            # - After refresh, the fully-qualified target table
            #   ({ext_catalog}.{ext_schema}.{target_asset}) is attached to the share.
            # - Failed refreshes are skipped (partial success); their targets are NOT attached.
            # NOTE: From this point onward, failures must NOT trigger rollback.
            past_refresh_point = True
            if pipeline_db_entries:
                current_step = "Step 6/10: Refreshing pipelines and attaching target assets to shares"
                await tracker.update(current_step)
                failed_refreshes = await refresh_and_attach_pipeline_targets(
                    workspace_url=workspace_url,
                    pipeline_db_entries=pipeline_db_entries,
                    shares_config=config["share"],
                    share_db_entries=share_db_entries,
                    share_rollback_list=share_rollback_list,
                )
                if failed_refreshes:
                    failed_names = [f["pipeline_name"] for f in failed_refreshes]
                    logger.warning(f"Pipeline refresh failures (targets not attached): {failed_names}")
        else:
            await tracker.update("Step 5/10: Skipping pipelines (no shares in config)")

        # Step 7: Apply deferred D2O token operations (rotation, expiry).
        # These run AFTER all other Databricks ops so that rollback of
        # recipients/shares/pipelines stays clean if those fail first.
        token_warnings: list[str] = []
        if deferred_token_ops:
            current_step = "Step 7/10: Applying D2O token operations (rotation/expiry)"
            await tracker.update(current_step)
            token_warnings = apply_deferred_token_operations(
                deferred_token_ops, workspace_url, activation_token_entries, recipient_db_entries
            )

        # Step 8: ALL Databricks ops succeeded → persist to DB
        current_step = "Step 8/10: Persisting to database"
        await tracker.update(current_step)

        configurator = config["metadata"]["configurator"]
        if recipient_db_entries:
            await persist_recipients_to_db(recipient_db_entries, share_pack_id, configurator, recipient_repo)
        if activation_token_entries:
            await persist_activation_tokens_to_db(
                activation_token_entries, recipient_db_entries, activation_token_repo, configurator
            )
        share_name_to_id = {}
        if share_db_entries:
            share_name_to_id = await persist_shares_to_db(share_db_entries, share_pack_id, share_repo, configurator)
        if pipeline_db_entries:
            await persist_pipelines_to_db(
                pipeline_db_entries, share_pack_id, share_name_to_id, share_repo, pipeline_repo, configurator
            )
        # Propagate current share_ids to any pipeline records that pre-date this
        # provisioning run and still reference a stale (old) share_id.
        if share_name_to_id:
            await propagate_share_ids_to_pipelines(share_name_to_id, pipeline_repo)

        # Step 9: Clean up orphaned pipelines (whose assets were removed from shares)
        # NOTE: Cleanup only makes sense for UPDATE strategy where assets might be removed.
        # For NEW strategy, everything is brand new - there can't be orphaned pipelines.
        logger.info("Skipping pipeline cleanup for NEW strategy (no assets removed)")
        await tracker.update("Step 9/10: Skipping pipeline cleanup (NEW strategy - not applicable)")

        # Step 10: Determine if any changes were made
        # Check if all db_entries have action='unchanged' (no changes)
        all_unchanged = True
        total_created = 0
        total_updated = 0

        for entry in recipient_db_entries:
            action = entry.get("action", "")
            if action == "created":
                total_created += 1
                all_unchanged = False
            elif action == "updated":
                total_updated += 1
                all_unchanged = False

        for entry in share_db_entries:
            action = entry.get("action", "")
            if action == "created":
                total_created += 1
                all_unchanged = False
            elif action == "updated":
                total_updated += 1
                all_unchanged = False

        for entry in pipeline_db_entries:
            action = entry.get("action", "")
            if action == "created":
                total_created += 1
                all_unchanged = False
            elif action == "updated":
                total_updated += 1
                all_unchanged = False

        # Collect all warnings from provisioning steps
        all_warnings = list(recipient_warnings) + token_warnings

        # Mark as completed or failed with appropriate message
        num_refresh_failures = len(failed_refreshes)
        if all_unchanged:
            completion_message = "Already up to date with share pack data"
            logger.info(f"Share pack {share_pack_id} is already up to date - no changes needed")
            if all_warnings:
                await tracker.complete_with_warnings(completion_message, all_warnings)
            else:
                await tracker.complete(completion_message)
        elif num_refresh_failures:
            # Partial success: resources created but some pipelines failed refresh/attachment.
            # Mark as FAILED with detailed retry YAML so the user knows how to fix it.
            retry_msg = _build_retry_yaml_message(failed_refreshes, config)
            error_detail = (
                f"Provisioning partially completed for {share_pack_id}.\n"
                f"{num_refresh_failures} pipeline(s) failed refresh/attachment.\n"
                f"{total_created} created, {total_updated} updated.\n\n"
                f"{retry_msg}"
            )
            logger.warning(f"Share pack {share_pack_id} partially completed with {num_refresh_failures} failure(s)")
            logger.info(
                f"Created {len(created_resources['recipients'])} recipients, "
                f"{len(created_resources['shares'])} shares, "
                f"{len(created_resources['pipelines'])} pipelines"
            )
            await tracker.fail(
                error_detail,
                f"Partial: {total_created} created, {total_updated} updated, "
                f"{num_refresh_failures} pipeline refresh(es) failed",
            )
        else:
            completion_message = f"Completed ({total_created} created, {total_updated} updated)"
            logger.success(f"Share pack {share_pack_id} provisioned successfully")
            logger.info(
                f"Created {len(created_resources['recipients'])} recipients, "
                f"{len(created_resources['shares'])} shares, "
                f"{len(created_resources['pipelines'])} pipelines"
            )
            if all_warnings:
                await tracker.complete_with_warnings(completion_message, all_warnings)
            else:
                await tracker.complete(completion_message)

    except Exception as e:
        if past_refresh_point:
            # ── POST-REFRESH FAILURE: Do NOT rollback ──────────────────────────
            # Shares, recipients, and pipelines are valid Databricks resources.
            # Persist what we have to the database, then mark as FAILED with
            # detailed retry instructions.
            logger.warning(
                f"Failure after pipeline refresh step for {share_pack_id}: {e}. "
                "Skipping rollback — persisting created resources to database."
            )
            logger.error(f"Post-refresh failure detail: {e}", exc_info=True)
            logger.warning(f"Resources created before failure: {created_resources}")

            try:
                # Best-effort: apply deferred token ops if not yet done
                if deferred_token_ops:
                    try:
                        apply_deferred_token_operations(
                            deferred_token_ops, workspace_url, activation_token_entries, recipient_db_entries
                        )
                    except Exception as tok_err:
                        logger.warning(f"Deferred token ops failed during post-refresh recovery: {tok_err}")

                configurator = config["metadata"]["configurator"]
                if recipient_db_entries:
                    await persist_recipients_to_db(recipient_db_entries, share_pack_id, configurator, recipient_repo)
                if activation_token_entries:
                    await persist_activation_tokens_to_db(
                        activation_token_entries, recipient_db_entries, activation_token_repo, configurator
                    )
                share_name_to_id: Dict[str, Any] = {}
                if share_db_entries:
                    share_name_to_id = await persist_shares_to_db(
                        share_db_entries, share_pack_id, share_repo, configurator
                    )
                if pipeline_db_entries:
                    await persist_pipelines_to_db(
                        pipeline_db_entries, share_pack_id, share_name_to_id, share_repo, pipeline_repo, configurator
                    )
                if share_name_to_id:
                    await propagate_share_ids_to_pipelines(share_name_to_id, pipeline_repo)
                logger.info("DB persistence after post-refresh failure completed successfully.")
            except Exception as db_err:
                logger.error(f"DB persistence after post-refresh failure also failed: {db_err}", exc_info=True)

            retry_msg = _build_retry_yaml_message(failed_refreshes, config)
            error_detail = (
                f"Provisioning partially completed for {share_pack_id}.\n"
                f"Failure at: {current_step}\n"
                f"Error: {e}\n\n"
                f"{retry_msg}"
            )
            await tracker.fail(error_detail, current_step or "Post-refresh failure")
            raise

        # ── PRE-REFRESH FAILURE: Full rollback (existing behavior) ─────────
        await tracker.fail(str(e), current_step or "Provisioning failed")
        logger.error(f"Provisioning failed for {share_pack_id}: {e}", exc_info=True)
        logger.warning(f"Resources created before failure: {created_resources}")

        # Rollback Databricks only — no DB cleanup needed (DB was never written).
        # NOTE: Rollback involves synchronous Databricks API calls (pipeline/share/recipient
        # operations). Each call may take several seconds. With many resources, rollback
        # can take a minute or more — this is normal. Watch logs for rollback progress.
        has_rollback = bool(pipeline_rollback_list or share_rollback_list or recipient_rollback_list)
        if has_rollback:
            logger.info(
                f"Starting rollback: {len(pipeline_rollback_list)} pipeline(s), "
                f"{len(share_rollback_list)} share(s), "
                f"{len(recipient_rollback_list)} recipient(s). "
                "This may take a minute — Databricks API calls are in progress..."
            )

        if pipeline_rollback_list:
            logger.info("Rolling back pipeline changes in Databricks...")
            try:
                await asyncio.wait_for(
                    asyncio.to_thread(_rollback_pipelines, pipeline_rollback_list, workspace_url),
                    timeout=120,
                )
                logger.info("Pipeline rollback complete.")
            except asyncio.TimeoutError:
                logger.error(
                    "Pipeline rollback timed out after 120s — some pipeline changes may not have been reverted."
                )
            except Exception as rb_err:
                logger.error(f"Pipeline rollback failed: {rb_err}", exc_info=True)

        if share_rollback_list:
            logger.info("Rolling back share changes in Databricks...")
            try:
                await asyncio.wait_for(
                    asyncio.to_thread(_rollback_shares, share_rollback_list, workspace_url),
                    timeout=120,
                )
                logger.info("Share rollback complete.")
            except asyncio.TimeoutError:
                logger.error("Share rollback timed out after 120s — some share changes may not have been reverted.")
            except Exception as rb_err:
                logger.error(f"Share rollback failed: {rb_err}", exc_info=True)

        if recipient_rollback_list:
            logger.info("Rolling back recipient changes in Databricks...")
            try:
                await asyncio.wait_for(
                    asyncio.to_thread(_rollback_recipients, recipient_rollback_list, workspace_url),
                    timeout=120,
                )
                logger.info("Recipient rollback complete.")
            except asyncio.TimeoutError:
                logger.error(
                    "Recipient rollback timed out after 120s — some recipient changes may not have been reverted."
                )
            except Exception as rb_err:
                logger.error(f"Recipient rollback failed: {rb_err}", exc_info=True)

        if has_rollback:
            logger.info("All rollback operations finished.")

        raise
