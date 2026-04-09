"""
Share Pack Provisioning - FULL Implementation

Implements complete provisioning with actual Databricks API calls.
Tracks all resources in database with rollback support.
"""

import asyncio
import copy
from typing import TYPE_CHECKING
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from urllib.parse import urlparse

if TYPE_CHECKING:
    from dbrx_api.settings import Settings

import requests
from dbrx_api.dltshr.share import all_share_asset_fqns
from dbrx_api.dltshr.share import get_share_objects
from dbrx_api.jobs.email_notification_types import ALLOWED_ALIASES_DOC
from dbrx_api.jobs.email_notification_types import normalize_email_notification_types
from dbrx_api.monitoring.structured_log import get_module_logger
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
from dbrx_api.workflow.orchestrator.share_flow import apply_share_tags
from dbrx_api.workflow.orchestrator.share_flow import ensure_shares
from dbrx_api.workflow.orchestrator.status_tracker import StatusTracker
from dbrx_api.workflow.pipeline_continuous import pipeline_effective_continuous

logger = get_module_logger(__name__)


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
            # reuse: true pipelines auto-populate from DB/Databricks at runtime;
            # never copy fields from other shares into them.
            if pipe.get("reuse", False):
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

    You can pass recipients alone, shares alone, or schedules alone (shares with pipelines/jobs).
    At least one of recipient or share must be non-empty.

    Ensures:
    1. Required: metadata; recipient and share are lists; at least one of them non-empty
    2. Recipients: each has non-empty name; type D2D or D2O; D2D has recipient_databricks_org (no recipient_ips); D2O no recipient_databricks_org; contact email valid if set; token_expiry >= 0; no duplicate names
    3. Shares: each has non-empty name; if pipelines or jobs present, delta_share with ext_catalog_name and ext_schema_name; recipients a list
    4. When share_assets are specified: every asset must have a pipeline OR job covering it (exact 3-tier, 2-tier schema prefix, or object_overrides)
    5. Every non-continuous pipeline must have schedule info (cron/timezone or continuous), except
       ``schedule.action: remove`` (any strategy) or ``schedule.action: pause`` (UPDATE only — NEW
       must provision cron first, then pause via UPDATE)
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

        # Validate all share-asset lists (declarative + explicit)
        for field_name in (
            "share_assets",
            "share_assets_to_add",
            "share_assets_to_remove",
            "target_assets_to_remove",
        ):
            asset_list = share_config.get(field_name, [])
            if asset_list is not None and not isinstance(asset_list, list):
                raise ValueError(f"Share '{share_name}': '{field_name}' must be a list")
            for asset in asset_list or []:
                if not asset or not str(asset).strip():
                    raise ValueError(f"Share '{share_name}': {field_name} must not contain empty strings")
                parts = str(asset).strip().split(".")
                if field_name == "target_assets_to_remove":
                    if len(parts) != 3:
                        raise ValueError(
                            f"Share '{share_name}': invalid asset '{asset}' in {field_name}. "
                            f"target_assets_to_remove requires 3-tier names "
                            f"(ext_catalog.ext_schema.target_table)."
                        )
                elif len(parts) < 2 or len(parts) > 3:
                    raise ValueError(
                        f"Share '{share_name}': invalid asset '{asset}' in {field_name}. "
                        f"Use 2-tier (catalog.schema) for schemas or 3-tier "
                        f"(catalog.schema.table) for tables/views."
                    )
                if any(not p.strip() for p in parts):
                    raise ValueError(
                        f"Share '{share_name}': invalid asset '{asset}' in {field_name} " f"(contains empty segment)"
                    )

        pipelines = share_config.get("pipelines", [])
        if not isinstance(pipelines, list):
            raise ValueError(f"Share '{share_name}': 'pipelines' must be a list")

        _strategy = (config.get("metadata") or {}).get("strategy", "").upper()

        if pipelines:
            delta_share = share_config.get("delta_share")
            ext_catalog = ""
            ext_schema = ""
            if isinstance(delta_share, dict):
                ext_catalog = str(delta_share.get("ext_catalog_name") or "").strip()
                ext_schema = str(delta_share.get("ext_schema_name") or "").strip()

            # delta_share.ext_catalog/ext_schema is only mandatory when at
            # least one non-reuse pipeline exists that doesn't already carry
            # its own ext_catalog_name/ext_schema_name.
            _needs_global_ext = any(
                isinstance(p, dict)
                and not p.get("reuse", False)
                and (
                    not str(p.get("ext_catalog_name") or "").strip() or not str(p.get("ext_schema_name") or "").strip()
                )
                for p in pipelines
            )
            if _needs_global_ext:
                if not ext_catalog:
                    raise ValueError(
                        f"Share '{share_name}': delta_share.ext_catalog_name is required "
                        "when non-reuse pipelines are defined without their own ext_catalog_name"
                    )
                if not ext_schema:
                    raise ValueError(
                        f"Share '{share_name}': delta_share.ext_schema_name is required "
                        "when non-reuse pipelines are defined without their own ext_schema_name"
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

                if pipe.get("reuse", False):
                    logger.info(
                        f"Pipeline '{pipeline_name}' in share '{share_name}': "
                        "reuse=True — skipping schedule/notification validation"
                    )
                    continue

                if pipe.get("continuous", False):
                    continue

                schedule = pipe.get("schedule")

                if isinstance(schedule, dict):
                    _sched_action = str(schedule.get("action") or "").strip().lower()
                    if _sched_action == "remove":
                        continue
                    if _sched_action == "pause":
                        if _strategy == "UPDATE":
                            continue
                        if _strategy == "NEW":
                            raise ValueError(
                                f"Pipeline '{pipeline_name}' in share '{share_name}': NEW strategy cannot use "
                                "schedule with only action: pause without cron/timezone. "
                                "Create the pipeline with schedule.cron and schedule.timezone first, "
                                "then use an UPDATE share pack with schedule.action: pause to pause the schedule."
                            )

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

                if _strategy == "UPDATE" and schedule is None:
                    continue

                if not is_continuous and not has_cron:
                    raise ValueError(
                        f"Pipeline '{pipeline_name}' in share '{share_name}' is not continuous but has no schedule info. "
                        "Please provide schedule details: either schedule.cron and schedule.timezone (v2.0), "
                        "or schedule.<source_asset>.cron and timezone (v1.0), or set schedule to 'continuous'."
                    )

        # share_assets / share_assets_to_add require at least one pipeline or job entry
        _has_share_assets = bool(share_config.get("share_assets") or share_config.get("share_assets_to_add"))
        _has_jobs = bool(share_config.get("jobs"))
        if _has_share_assets and not pipelines and not _has_jobs:
            raise ValueError(
                f"Share '{share_name}': share_assets or share_assets_to_add specified "
                f"but no pipeline or job configuration found. Each share asset requires a "
                f"corresponding pipeline or job entry.\n\n"
                f"Add a 'pipelines:' section (DLT, requires CDF) or a 'jobs:' section "
                f"(merge incremental/full refresh, no CDF required)."
            )

        declared_share_assets = share_config.get("share_assets", []) or []
        if declared_share_assets:
            pipeline_source_assets = set()
            for pipeline in pipelines:
                if isinstance(pipeline, dict):
                    source_asset = pipeline.get("source_asset")
                    if source_asset and str(source_asset).strip():
                        pipeline_source_assets.add(str(source_asset).strip())
            for asset in declared_share_assets:
                a = str(asset).strip()
                if a in pipeline_source_assets:
                    logger.info(f"Share asset '{a}' has pipeline in YAML")

        # full_refresh is only meaningful for UPDATE strategy; warn if used with NEW
        if _strategy == "NEW":
            for pipeline in pipelines:
                if isinstance(pipeline, dict) and pipeline.get("full_refresh"):
                    _pname = pipeline.get("name_prefix") or pipeline.get("name") or "unknown"
                    logger.warning(
                        f"Pipeline '{_pname}' in share '{share_name}': full_refresh=true is "
                        "ignored for NEW strategy — new pipelines are always fully refreshed "
                        "upon creation."
                    )

        # Warn when multiple pipelines share the same source_asset within
        # one share.  This is allowed (e.g. SCD1 + SCD2 from the same
        # source) but users should use share_assets_to_remove with *target*
        # names to avoid ambiguity during asset removal.
        _src_counts: dict[str, list[str]] = {}
        for pipeline in pipelines:
            if not isinstance(pipeline, dict):
                continue
            _sa = (pipeline.get("source_asset") or "").strip()
            _ta = (pipeline.get("target_asset") or "").strip()
            _pn = pipeline.get("name_prefix") or pipeline.get("name") or "unknown"
            if _sa:
                _src_counts.setdefault(_sa, []).append(f"{_pn} -> {_ta}" if _ta else str(_pn))
        for _sa, _entries in _src_counts.items():
            if len(_entries) > 1:
                logger.warning(
                    f"Share '{share_name}': source_asset '{_sa}' is used by {len(_entries)} "
                    f"pipelines: [{', '.join(_entries)}]. When removing assets, use the "
                    f"3-tier TARGET name (ext_catalog.ext_schema.target_asset) in "
                    f"'share_assets_to_remove' to delete a specific pipeline without "
                    f"affecting others."
                )

    logger.info("=" * 80)
    logger.info("✓ ALL SHAREPACK VALIDATIONS PASSED")
    logger.info("=" * 80)


def validate_field_values(config: Dict[str, Any]) -> None:
    """Preflight validation of field *values* against known standards.

    Runs BEFORE any Databricks API calls so failures are caught immediately
    with zero rollback cost.  Collects ALL errors before raising so the user
    can fix everything in a single iteration.

    Checks
    ------
    Recipient checks:
      - Name: no spaces, dots, slashes, or control characters
      - Databricks org ID: ``cloud:region:uuid`` format (D2D)
      - IP / CIDR: valid IPv4/IPv6 addresses or CIDR blocks (D2O)
      - token_expiry_unit: must be seconds/minutes/hours/days
      - token_expiry: reasonable upper bound (max 365 days equivalent)
      - description: max 4096 characters

    Share checks:
      - Name: no spaces, dots, slashes, or control characters
      - ext_catalog_name / ext_schema_name: valid identifiers
      - description: max 4096 characters
      - Tag keys: alphanumeric, underscores, dots, hyphens; max 255 chars
      - Tag values: max 1000 chars
      - schedule.action: must be "remove" or "pause" when present (other values rejected in preflight)

    Pipeline checks:
      - name_prefix: no spaces, dots, slashes, or control characters
      - target_asset: single identifier (no dots)
      - scd_type: must be "1", "2", or "full_refresh"
      - key_columns: required when scd_type="2"
      - notification_type: event types (short: start/failure/success or on_start/on_failure/on_success)
      - continuous + serverless: continuous requires serverless
      - Timezone: valid IANA timezone ID
      - Cron: Quartz-compatible (6 fields, DOM/DOW constraint)
      - Notification emails: valid email format
      - ext_catalog_name / ext_schema_name: valid identifiers
      - cluster_config: node_type_id present when serverless=False,
        autoscale mode/worker bounds

    Raises:
        ValueError: With a consolidated list of every invalid field value.
    """
    import ipaddress
    import re
    from zoneinfo import available_timezones

    errors: list[str] = []
    valid_tzs = available_timezones()
    _tz_lower_map: dict[str, str] = {tz.lower(): tz for tz in valid_tzs}

    recipients: list[Dict[str, Any]] = config.get("recipient") or []
    shares: list[Dict[str, Any]] = config.get("share") or []

    _name_re = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]*$")
    _ident_re = re.compile(r"^[a-zA-Z0-9_][a-zA-Z0-9_-]*$")
    _email_re = re.compile(r"^[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}$")
    _tag_key_re = re.compile(r"^[a-zA-Z0-9_.@\-]+$")
    _VALID_SCD_TYPES = {"1", "2", "full_refresh"}
    _VALID_TOKEN_UNITS = {"seconds", "minutes", "hours", "days"}
    _UNIT_TO_SECONDS = {"seconds": 1, "minutes": 60, "hours": 3600, "days": 86400}
    _MAX_EXPIRY_SECONDS = 365 * 86400
    _MAX_DESCRIPTION_LEN = 4096
    _MAX_TAG_KEY_LEN = 255
    _MAX_TAG_VALUE_LEN = 1000
    (config.get("metadata") or {}).get("strategy", "").upper()

    # ---- Recipients --------------------------------------------------
    for recip in recipients:
        name = (recip.get("name") or "").strip()
        recip_type = (str(recip.get("type") or "")).strip().upper()

        # Name format
        if name and not _name_re.match(name):
            errors.append(
                f"Recipient '{name}': invalid name. Must start with a letter or digit "
                "and contain only letters, digits, underscores, hyphens (no spaces, dots, or slashes)."
            )

        # D2D: Databricks org ID format
        if recip_type == "D2D":
            org = (recip.get("recipient_databricks_org") or "").strip()
            if org:
                _org_re = re.compile(
                    r"^(aws|azure|gcp):[a-z0-9-]+:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
                    re.IGNORECASE,
                )
                if not _org_re.match(org):
                    errors.append(
                        f"Recipient '{name}': invalid recipient_databricks_org '{org}'. "
                        "Expected format: <cloud>:<region>:<uuid> "
                        "(e.g. aws:us-east-2:10aad612-926d-4187-99b0-581b269e3f70)"
                    )

        # D2O: IP address / CIDR validation
        for ip_field in ("recipient_ips", "recipient_ips_to_add", "recipient_ips_to_remove"):
            ip_list = recip.get(ip_field) or []
            for ip_val in ip_list:
                ip_str = str(ip_val).strip()
                if not ip_str:
                    continue
                try:
                    if "/" in ip_str:
                        ipaddress.ip_network(ip_str, strict=False)
                    else:
                        ipaddress.ip_address(ip_str)
                except ValueError:
                    errors.append(
                        f"Recipient '{name}': invalid IP address '{ip_str}' "
                        f"in {ip_field}. Must be a valid IPv4/IPv6 address or CIDR block."
                    )

        # token_expiry_unit
        unit = recip.get("token_expiry_unit")
        if unit is not None:
            unit_str = str(unit).strip().lower()
            if unit_str and unit_str not in _VALID_TOKEN_UNITS:
                errors.append(
                    f"Recipient '{name}': invalid token_expiry_unit '{unit}'. "
                    f"Must be one of: {', '.join(sorted(_VALID_TOKEN_UNITS))}."
                )

        # token_expiry upper bound
        expiry_val = recip.get("token_expiry")
        if expiry_val is not None:
            try:
                exp_int = int(expiry_val)
                exp_unit = str(recip.get("token_expiry_unit") or "days").strip().lower()
                multiplier = _UNIT_TO_SECONDS.get(exp_unit, 86400)
                if exp_int > 0 and (exp_int * multiplier) > _MAX_EXPIRY_SECONDS:
                    errors.append(
                        f"Recipient '{name}': token_expiry {exp_int} {exp_unit} " f"exceeds maximum of 365 days."
                    )
            except (TypeError, ValueError):
                pass  # Already caught by validate_sharepack_config

        # Description length
        desc = recip.get("description") or ""
        if len(str(desc)) > _MAX_DESCRIPTION_LEN:
            errors.append(
                f"Recipient '{name}': description exceeds {_MAX_DESCRIPTION_LEN} characters "
                f"({len(str(desc))} chars)."
            )

    # ---- Shares & Pipelines ------------------------------------------
    for share_config in shares:
        share_name = (share_config.get("name") or "").strip()
        delta_share = share_config.get("delta_share") or {}
        _ext_cat_global = (delta_share.get("ext_catalog_name") or "").strip()
        _ext_sch_global = (delta_share.get("ext_schema_name") or "").strip()

        # Share name format
        if share_name and not _name_re.match(share_name):
            errors.append(
                f"Share '{share_name}': invalid name. Must start with a letter or digit "
                "and contain only letters, digits, underscores, hyphens."
            )

        # Share description length
        share_desc = share_config.get("description") or share_config.get("comment") or ""
        if len(str(share_desc)) > _MAX_DESCRIPTION_LEN:
            errors.append(f"Share '{share_name}': description exceeds {_MAX_DESCRIPTION_LEN} characters.")

        # ext_catalog_name / ext_schema_name identifiers
        for _id_name, _id_val in [
            ("ext_catalog_name", _ext_cat_global),
            ("ext_schema_name", _ext_sch_global),
        ]:
            if _id_val and not _ident_re.match(_id_val):
                errors.append(
                    f"Share '{share_name}': delta_share.{_id_name} '{_id_val}' is not a valid "
                    "Databricks identifier (allowed: letters, digits, underscores, hyphens; "
                    "no spaces, dots, or slashes)."
                )

        # Share/delta_share tags
        share_tags = delta_share.get("tags") or share_config.get("tags") or []
        if isinstance(share_tags, list):
            for tag in share_tags:
                tag_str = str(tag).strip()
                if len(tag_str) > _MAX_TAG_KEY_LEN:
                    errors.append(
                        f"Share '{share_name}': tag '{tag_str[:50]}...' exceeds " f"{_MAX_TAG_KEY_LEN} characters."
                    )

        for pipe in share_config.get("pipelines") or []:
            if not isinstance(pipe, dict):
                continue
            pipe_name = pipe.get("name_prefix") or pipe.get("name") or "<unknown>"

            if pipe.get("reuse", False):
                continue

            # Pipeline name_prefix format
            if pipe_name and pipe_name != "<unknown>" and not _name_re.match(str(pipe_name)):
                errors.append(
                    f"Pipeline '{pipe_name}' in share '{share_name}': invalid name_prefix. "
                    "Must start with a letter or digit and contain only letters, digits, "
                    "underscores, hyphens (no spaces, dots, or slashes)."
                )

            # target_asset: single identifier, no dots (it becomes the table name)
            target_asset = (pipe.get("target_asset") or "").strip()
            if target_asset and "." in target_asset:
                errors.append(
                    f"Pipeline '{pipe_name}' in share '{share_name}': "
                    f"target_asset '{target_asset}' must be a single table name "
                    "(no dots). The catalog and schema are derived from "
                    "ext_catalog_name and ext_schema_name."
                )
            if target_asset and not _ident_re.match(target_asset):
                errors.append(
                    f"Pipeline '{pipe_name}' in share '{share_name}': "
                    f"target_asset '{target_asset}' is not a valid table identifier "
                    "(allowed: letters, digits, underscores, hyphens)."
                )

            # scd_type
            scd_type = str(pipe.get("scd_type") or "2").strip()
            if scd_type not in _VALID_SCD_TYPES:
                errors.append(
                    f"Pipeline '{pipe_name}' in share '{share_name}': "
                    f"invalid scd_type '{scd_type}'. Must be one of: "
                    f"{', '.join(sorted(_VALID_SCD_TYPES))}."
                )

            # key_columns required for SCD2
            if scd_type == "2":
                key_cols = (pipe.get("key_columns") or "").strip()
                if not key_cols:
                    errors.append(
                        f"Pipeline '{pipe_name}' in share '{share_name}': "
                        "key_columns is required when scd_type='2'. "
                        "Provide comma-separated primary key column names."
                    )

            # notification_type (short or on_* aliases; normalized in models/SDK layer)
            notif_types = pipe.get("notification_type")
            if notif_types is not None and isinstance(notif_types, list):
                try:
                    normalize_email_notification_types(notif_types)
                except ValueError as exc:
                    errors.append(
                        f"Pipeline '{pipe_name}' in share '{share_name}': "
                        f"invalid notification_type: {exc}. "
                        f"Allowed aliases: {', '.join(ALLOWED_ALIASES_DOC)}."
                    )

            # effective continuous (flag or schedule); share-pack normalizes to serverless=true beforehand
            is_effective_continuous = pipeline_effective_continuous(pipe)
            is_serverless = pipe.get("serverless", True)
            if is_effective_continuous and not is_serverless:
                errors.append(
                    f"Pipeline '{pipe_name}' in share '{share_name}': "
                    "continuous mode requires serverless=true (internal: run normalize_sharepack_config_pipelines first)."
                )

            # Pipeline-level ext_catalog/ext_schema
            for _id_name in ("ext_catalog_name", "ext_schema_name"):
                _id_val = (pipe.get(_id_name) or "").strip()
                if _id_val and not _ident_re.match(_id_val):
                    errors.append(
                        f"Pipeline '{pipe_name}' in share '{share_name}': "
                        f"{_id_name} '{_id_val}' is not a valid Databricks identifier "
                        "(allowed: letters, digits, underscores, hyphens)."
                    )

            # Pipeline tags
            pipe_tags = pipe.get("tags") or {}
            if isinstance(pipe_tags, dict):
                for tk, tv in pipe_tags.items():
                    tk_str = str(tk).strip()
                    tv_str = str(tv).strip()
                    if tk_str and not _tag_key_re.match(tk_str):
                        errors.append(
                            f"Pipeline '{pipe_name}' in share '{share_name}': "
                            f"invalid tag key '{tk_str}'. Allowed: letters, digits, "
                            "underscores, dots, @, hyphens."
                        )
                    if len(tk_str) > _MAX_TAG_KEY_LEN:
                        errors.append(
                            f"Pipeline '{pipe_name}' in share '{share_name}': "
                            f"tag key '{tk_str[:50]}...' exceeds {_MAX_TAG_KEY_LEN} chars."
                        )
                    if len(tv_str) > _MAX_TAG_VALUE_LEN:
                        errors.append(
                            f"Pipeline '{pipe_name}' in share '{share_name}': "
                            f"tag value for '{tk_str}' exceeds {_MAX_TAG_VALUE_LEN} chars."
                        )

            # cluster_config validation (when serverless=False)
            cluster_cfg = pipe.get("cluster_config")
            if not is_serverless and cluster_cfg is None and not is_effective_continuous:
                errors.append(
                    f"Pipeline '{pipe_name}' in share '{share_name}': "
                    "cluster_config is required when serverless=false."
                )
            if isinstance(cluster_cfg, dict):
                node_type = (cluster_cfg.get("node_type_id") or "").strip()
                if not node_type:
                    errors.append(
                        f"Pipeline '{pipe_name}' in share '{share_name}': " "cluster_config.node_type_id is required."
                    )
                autoscale = cluster_cfg.get("autoscale") or {}
                if isinstance(autoscale, dict):
                    mode = (autoscale.get("mode") or "").strip().upper()
                    if mode and mode not in ("ENHANCED", "LEGACY"):
                        errors.append(
                            f"Pipeline '{pipe_name}' in share '{share_name}': "
                            f"cluster_config.autoscale.mode '{mode}' invalid. "
                            "Must be ENHANCED or LEGACY."
                        )
                    min_w = autoscale.get("min_workers")
                    max_w = autoscale.get("max_workers")
                    if min_w is not None and max_w is not None:
                        try:
                            if int(min_w) > int(max_w):
                                errors.append(
                                    f"Pipeline '{pipe_name}' in share '{share_name}': "
                                    f"cluster_config.autoscale.min_workers ({min_w}) "
                                    f"cannot exceed max_workers ({max_w})."
                                )
                        except (TypeError, ValueError):
                            errors.append(
                                f"Pipeline '{pipe_name}' in share '{share_name}': "
                                "cluster_config.autoscale min_workers/max_workers must be integers."
                            )

            # Schedule: timezone + cron + action
            schedule = pipe.get("schedule")
            if isinstance(schedule, dict):
                _tz = (schedule.get("timezone") or "").strip()
                _cron = (schedule.get("cron") or "").strip()
                _action = (schedule.get("action") or "").strip().lower()

                # schedule.action validation
                if _action and _action not in ("remove", "pause"):
                    errors.append(
                        f"Pipeline '{pipe_name}' in share '{share_name}': "
                        f"invalid schedule.action '{_action}'. Only 'remove' or 'pause' is supported."
                    )

                # Timezone validation (IANA database) — auto-correct casing
                if _tz and _tz not in valid_tzs:
                    _corrected = _tz_lower_map.get(_tz.lower())
                    if _corrected:
                        schedule["timezone"] = _corrected
                        logger.info(
                            "Pipeline '{}' in share '{}': auto-corrected timezone '{}' → '{}'.",
                            pipe_name,
                            share_name,
                            _tz,
                            _corrected,
                        )
                    else:
                        _suggestions = sorted(t for t in valid_tzs if _tz.split("/")[-1].lower() in t.lower())[:5]
                        hint = f" Did you mean: {', '.join(_suggestions)}?" if _suggestions else ""
                        errors.append(
                            f"Pipeline '{pipe_name}' in share '{share_name}': "
                            f"invalid timezone '{_tz}'. Must be a valid IANA timezone ID "
                            f"(e.g. America/New_York, Australia/Sydney, UTC).{hint}"
                        )

                # Cron: Databricks uses Quartz (6 fields: sec min hour dom month dow)
                if _cron:
                    parts = _cron.split()
                    if len(parts) == 6:
                        _sec, _min, _hr, _dom, _mon, _dow = parts
                        if _dom != "?" and _dow != "?":
                            errors.append(
                                f"Pipeline '{pipe_name}' in share '{share_name}': "
                                f"invalid Quartz cron '{_cron}'. Either day-of-month "
                                "or day-of-week must be '?' (Quartz does not support "
                                "specifying both)."
                            )
                        _allowed_cron_chars = re.compile(r"^[\d*?,/LW#-]+$")
                        for field, label in [
                            (_sec, "seconds"),
                            (_min, "minutes"),
                            (_hr, "hours"),
                            (_dom, "day-of-month"),
                            (_mon, "month"),
                            (_dow, "day-of-week"),
                        ]:
                            if field != "?" and not _allowed_cron_chars.match(field):
                                errors.append(
                                    f"Pipeline '{pipe_name}' in share '{share_name}': "
                                    f"invalid character in cron {label} field '{field}'. "
                                    "Allowed: digits, *, ?, comma, /, -, L, W, #."
                                )
                    elif len(parts) == 5:
                        logger.warning(
                            f"Pipeline '{pipe_name}' in share '{share_name}': "
                            f"5-field cron '{_cron}' detected. Databricks uses 6-field "
                            "Quartz cron (sec min hour dom month dow). A leading '0 ' "
                            "will be prepended for seconds."
                        )

            # Notification emails (notification_to_add/remove can be List or Dict)
            all_notif_emails: list[str] = []
            all_notif_emails.extend(pipe.get("notification") or [])
            _pipe_nta = pipe.get("notification_to_add") or []
            if isinstance(_pipe_nta, dict):
                for _v in _pipe_nta.values():
                    all_notif_emails.extend(_v or [])
            else:
                all_notif_emails.extend(_pipe_nta)
            _pipe_ntr = pipe.get("notification_to_remove") or {}
            if isinstance(_pipe_ntr, dict):
                for _v in _pipe_ntr.values():
                    all_notif_emails.extend(_v or [])
            elif isinstance(_pipe_ntr, list):
                all_notif_emails.extend(_pipe_ntr)

            for email in all_notif_emails:
                e = str(email).strip()
                if not e:
                    continue
                if not _email_re.match(e):
                    errors.append(
                        f"Pipeline '{pipe_name}' in share '{share_name}': "
                        f"invalid notification email '{e}'. Must be a valid email address."
                    )

    # ---- Jobs ────────────────────────────────────────────────────────
    _VALID_SCD_TYPES_JOB = {"1", "2", "full_refresh", "scd1", "scd2"}

    for share_config in shares:
        share_name = (share_config.get("name") or "").strip()

        for job in share_config.get("jobs") or []:
            if not isinstance(job, dict):
                continue
            job_prefix = job.get("job_name_prefix") or "<unknown>"

            if job.get("reuse", False):
                continue

            # Job name_prefix format
            if job_prefix and job_prefix != "<unknown>" and not _name_re.match(str(job_prefix)):
                errors.append(
                    f"Job '{job_prefix}' in share '{share_name}': invalid job_name_prefix. "
                    "Must start with a letter or digit and contain only letters, digits, "
                    "underscores, hyphens (no spaces, dots, or slashes)."
                )

            # source_asset: 2-tier or 3-tier
            source_asset = (job.get("source_asset") or "").strip()
            if source_asset:
                parts = source_asset.split(".")
                if len(parts) < 2 or len(parts) > 3:
                    errors.append(
                        f"Job '{job_prefix}' in share '{share_name}': "
                        f"source_asset '{source_asset}' must be 2-tier (catalog.schema) "
                        f"or 3-tier (catalog.schema.table), got {len(parts)} part(s)."
                    )

            # target_asset: single identifier, no dots
            target_asset = (job.get("target_asset") or "").strip()
            if target_asset and "." in target_asset:
                errors.append(
                    f"Job '{job_prefix}' in share '{share_name}': "
                    f"target_asset '{target_asset}' must be a single table name "
                    "(no dots). The catalog and schema are derived from "
                    "ext_catalog_name and ext_schema_name."
                )
            if target_asset and not _ident_re.match(target_asset):
                errors.append(
                    f"Job '{job_prefix}' in share '{share_name}': "
                    f"target_asset '{target_asset}' is not a valid table identifier."
                )

            # scd_type (accepts load_strategy as alias for backwards compat)
            raw_scd = (job.get("scd_type") or job.get("load_strategy") or "").strip().lower()
            if raw_scd and raw_scd not in _VALID_SCD_TYPES_JOB:
                errors.append(
                    f"Job '{job_prefix}' in share '{share_name}': "
                    f"invalid scd_type '{raw_scd}'. Must be '1', '2', or 'full_refresh' (also accepts 'scd1', 'scd2')."
                )
            # Normalize for subsequent checks
            _norm_scd = {"1": "scd1", "2": "scd2", "scd1": "scd1", "scd2": "scd2"}.get(raw_scd, raw_scd)

            # key_columns + watermark_column required for scd1/scd2
            if _norm_scd in ("scd1", "scd2"):
                if not (job.get("key_columns") or "").strip():
                    errors.append(
                        f"Job '{job_prefix}' in share '{share_name}': "
                        f"key_columns required for scd_type='{raw_scd}'."
                    )
                if not (job.get("watermark_column") or "").strip():
                    errors.append(
                        f"Job '{job_prefix}' in share '{share_name}': "
                        f"watermark_column required for scd_type='{raw_scd}'."
                    )

            # notification_type (short or on_* aliases)
            notif_types = job.get("notification_type")
            if notif_types is not None and isinstance(notif_types, list):
                try:
                    normalize_email_notification_types(notif_types)
                except ValueError as exc:
                    errors.append(
                        f"Job '{job_prefix}' in share '{share_name}': "
                        f"invalid notification_type: {exc}. "
                        f"Allowed aliases: {', '.join(ALLOWED_ALIASES_DOC)}."
                    )

            # Job-level ext_catalog/ext_schema identifiers
            for _id_name in ("ext_catalog_name", "ext_schema_name"):
                _id_val = (job.get(_id_name) or "").strip()
                if _id_val and not _ident_re.match(_id_val):
                    errors.append(
                        f"Job '{job_prefix}' in share '{share_name}': "
                        f"{_id_name} '{_id_val}' is not a valid Databricks identifier."
                    )

            # Job tags
            job_tags = job.get("tags") or {}
            if isinstance(job_tags, dict):
                for tk, tv in job_tags.items():
                    tk_str = str(tk).strip()
                    tv_str = str(tv).strip()
                    if tk_str and not _tag_key_re.match(tk_str):
                        errors.append(f"Job '{job_prefix}' in share '{share_name}': " f"invalid tag key '{tk_str}'.")
                    if len(tk_str) > _MAX_TAG_KEY_LEN:
                        errors.append(
                            f"Job '{job_prefix}' in share '{share_name}': "
                            f"tag key '{tk_str[:50]}...' exceeds {_MAX_TAG_KEY_LEN} chars."
                        )
                    if len(tv_str) > _MAX_TAG_VALUE_LEN:
                        errors.append(
                            f"Job '{job_prefix}' in share '{share_name}': "
                            f"tag value for '{tk_str}' exceeds {_MAX_TAG_VALUE_LEN} chars."
                        )

            # tags_to_remove: list of strings
            tags_to_remove = job.get("tags_to_remove") or []
            for tr in tags_to_remove:
                if not str(tr).strip():
                    errors.append(
                        f"Job '{job_prefix}' in share '{share_name}': " "tags_to_remove contains empty string."
                    )

            # cluster_config validation (when serverless=False)
            is_serverless = job.get("serverless", True)
            cluster_cfg = job.get("cluster_config")
            if isinstance(cluster_cfg, dict):
                node_type = (cluster_cfg.get("node_type_id") or "").strip()
                if not node_type:
                    errors.append(
                        f"Job '{job_prefix}' in share '{share_name}': " "cluster_config.node_type_id is required."
                    )
                autoscale = cluster_cfg.get("autoscale") or {}
                if isinstance(autoscale, dict):
                    mode = (autoscale.get("mode") or "").strip().upper()
                    if mode and mode not in ("ENHANCED", "LEGACY"):
                        errors.append(
                            f"Job '{job_prefix}' in share '{share_name}': "
                            f"cluster_config.autoscale.mode '{mode}' invalid. "
                            "Must be ENHANCED or LEGACY."
                        )
                    min_w = autoscale.get("min_workers")
                    max_w = autoscale.get("max_workers")
                    if min_w is not None and max_w is not None:
                        try:
                            if int(min_w) > int(max_w):
                                errors.append(
                                    f"Job '{job_prefix}' in share '{share_name}': "
                                    f"cluster_config.autoscale.min_workers ({min_w}) "
                                    f"cannot exceed max_workers ({max_w})."
                                )
                        except (TypeError, ValueError):
                            errors.append(
                                f"Job '{job_prefix}' in share '{share_name}': "
                                "cluster_config.autoscale min_workers/max_workers must be integers."
                            )

            # Schedule: timezone + cron + action
            schedule = job.get("schedule")
            if isinstance(schedule, dict):
                _tz = (schedule.get("timezone") or "").strip()
                _cron = (schedule.get("cron") or "").strip()
                _action = (schedule.get("action") or "").strip().lower()

                if _action and _action not in ("remove", "pause"):
                    errors.append(
                        f"Job '{job_prefix}' in share '{share_name}': "
                        f"invalid schedule.action '{_action}'. Only 'remove' or 'pause' is supported."
                    )

                if _tz and _tz not in valid_tzs:
                    _corrected = _tz_lower_map.get(_tz.lower())
                    if _corrected:
                        schedule["timezone"] = _corrected
                    else:
                        _suggestions = sorted(t for t in valid_tzs if _tz.split("/")[-1].lower() in t.lower())[:5]
                        hint = f" Did you mean: {', '.join(_suggestions)}?" if _suggestions else ""
                        errors.append(
                            f"Job '{job_prefix}' in share '{share_name}': " f"invalid timezone '{_tz}'.{hint}"
                        )

                if _cron:
                    parts = _cron.split()
                    if len(parts) == 6:
                        _sec, _min, _hr, _dom, _mon, _dow = parts
                        if _dom != "?" and _dow != "?":
                            errors.append(
                                f"Job '{job_prefix}' in share '{share_name}': "
                                f"invalid Quartz cron '{_cron}'. Either day-of-month "
                                "or day-of-week must be '?'."
                            )
                        _allowed_cron_chars = re.compile(r"^[\d*?,/LW#-]+$")
                        for field, label in [
                            (_sec, "seconds"),
                            (_min, "minutes"),
                            (_hr, "hours"),
                            (_dom, "day-of-month"),
                            (_mon, "month"),
                            (_dow, "day-of-week"),
                        ]:
                            if field != "?" and not _allowed_cron_chars.match(field):
                                errors.append(
                                    f"Job '{job_prefix}' in share '{share_name}': "
                                    f"invalid character in cron {label} field '{field}'."
                                )
                    elif len(parts) == 5:
                        logger.warning(
                            f"Job '{job_prefix}' in share '{share_name}': "
                            f"5-field cron '{_cron}' detected. Databricks uses 6-field "
                            "Quartz cron. A leading '0 ' will be prepended."
                        )

            elif isinstance(schedule, str):
                errors.append(
                    f"Job '{job_prefix}' in share '{share_name}': "
                    f"jobs do not support continuous mode (got schedule='{schedule}'). "
                    "Use a cron schedule dict: {{cron: '...', timezone: '...'}}."
                )

            # Notification emails (notification_to_add/remove can be List or Dict)
            all_notif_emails: list[str] = []
            all_notif_emails.extend(job.get("notification") or [])
            _job_nta = job.get("notification_to_add") or []
            if isinstance(_job_nta, dict):
                for _v in _job_nta.values():
                    all_notif_emails.extend(_v or [])
            else:
                all_notif_emails.extend(_job_nta)
            _job_ntr = job.get("notification_to_remove") or {}
            if isinstance(_job_ntr, dict):
                for _v in _job_ntr.values():
                    all_notif_emails.extend(_v or [])
            elif isinstance(_job_ntr, list):
                all_notif_emails.extend(_job_ntr)

            for email in all_notif_emails:
                e = str(email).strip()
                if not e:
                    continue
                if not _email_re.match(e):
                    errors.append(f"Job '{job_prefix}' in share '{share_name}': " f"invalid notification email '{e}'.")

            # object_overrides validation
            for override in job.get("object_overrides") or []:
                if not isinstance(override, dict):
                    continue
                ov_name = (override.get("name") or "").strip()
                ov_raw_scd = (override.get("scd_type") or override.get("load_strategy") or "").strip().lower()
                if ov_raw_scd and ov_raw_scd not in _VALID_SCD_TYPES_JOB:
                    errors.append(
                        f"Job '{job_prefix}' object_override '{ov_name}' in share '{share_name}': "
                        f"invalid scd_type '{ov_raw_scd}'. Must be '1', '2', or 'full_refresh' (also accepts 'scd1', 'scd2')."
                    )
                _ov_norm = {"1": "scd1", "2": "scd2", "scd1": "scd1", "scd2": "scd2"}.get(ov_raw_scd, ov_raw_scd)
                if _ov_norm in ("scd1", "scd2"):
                    if not (override.get("key_columns") or "").strip():
                        errors.append(
                            f"Job '{job_prefix}' object_override '{ov_name}' in share '{share_name}': "
                            f"key_columns required for scd_type='{ov_raw_scd}'."
                        )
                    if not (override.get("watermark_column") or "").strip():
                        errors.append(
                            f"Job '{job_prefix}' object_override '{ov_name}' in share '{share_name}': "
                            f"watermark_column required for scd_type='{ov_raw_scd}'."
                        )

            # Job description length
            job_desc = job.get("description") or job.get("comment") or ""
            if len(str(job_desc)) > _MAX_DESCRIPTION_LEN:
                errors.append(
                    f"Job '{job_prefix}' in share '{share_name}': "
                    f"description exceeds {_MAX_DESCRIPTION_LEN} characters."
                )

    if errors:
        separator = "\n  • "
        raise ValueError(
            f"Preflight field-value validation failed with {len(errors)} error(s):\n"
            f"  • {separator.join(errors)}\n\n"
            "Fix ALL issues above and re-submit. No Databricks changes were made."
        )

    logger.info("✓ Preflight field-value validation passed")


async def validate_pipeline_source_uniqueness(
    config: Dict[str, Any],
    pipeline_repo: PipelineRepository,
    job_repo=None,
) -> None:
    """Pre-flight check: reject pipelines with duplicate names or conflicting target assets.

    Rules:
    1. Multiple pipelines with the same source_asset are ALLOWED if they have
       different target_asset names and unique pipeline_names.
    2. pipeline_name must be unique — reject if an active pipeline with the same
       name already exists in the DB (gives a clear error before Databricks rejects it).
    3. target_table must be unique — reject if an active pipeline already writes to
       the same target_table under a different pipeline_name.
    4. Every share_asset must be covered by at least one pipeline OR job.
       Job coverage includes: exact 3-tier match, 2-tier schema prefix, object_overrides names.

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

            # Resolve target_table short name and full 3-tier FQN
            target_table = str(pipe.get("target_asset") or source_asset.split(".")[-1]).strip()
            if not target_table:
                continue

            # Build full 3-tier FQN: ext_catalog.ext_schema.target_table
            # Pipeline-level overrides take precedence over share-level delta_share
            _delta_share = share_config.get("delta_share") or {}
            _ext_cat = (pipe.get("ext_catalog_name") or _delta_share.get("ext_catalog_name") or "").strip()
            _ext_sch = (pipe.get("ext_schema_name") or _delta_share.get("ext_schema_name") or "").strip()
            _full_target_fqn = f"{_ext_cat}.{_ext_sch}.{target_table}" if _ext_cat and _ext_sch else target_table

            # ── Check 2: target_table uniqueness (intra-config) ───────────────
            # Same pipeline_name + same target_table across shares = ALLOWED
            # (it's the same pipeline shared across shares).
            # Different pipeline_name + same target_table = CONFLICT.
            _check_key = _full_target_fqn.lower()
            if _check_key in config_target_tables:
                other_name, other_share = config_target_tables[_check_key]
                if other_name != pipeline_name:
                    violations.append(
                        f"  - Share '{share_name}', pipeline '{pipeline_name}': "
                        f"target_asset '{_full_target_fqn}' is already used by pipeline "
                        f"'{other_name}' in share '{other_share}' within this share pack. "
                        f"A pipeline already exists for this target asset — do not create "
                        f"a new pipeline. Either use the same pipeline config ('{other_name}') "
                        f"for both shares, or reupload with a different target_asset name."
                    )
            config_target_tables[_check_key] = (pipeline_name, share_name)

            # ── Check 3: target_table uniqueness (against DB, full FQN) ───────
            # Reject if an existing active pipeline in DB already writes to this
            # target_table under a different pipeline name.
            try:
                existing_by_target = await pipeline_repo.list_by_target_table(_full_target_fqn, include_deleted=False)
            except Exception as db_err:
                logger.warning(
                    "DB lookup for target_table '{}' failed during pre-flight check: {}",
                    _full_target_fqn,
                    db_err,
                )
                continue

            for rec in existing_by_target:
                existing_name = str(rec.get("pipeline_name") or "").strip()
                if existing_name and existing_name != pipeline_name:
                    violations.append(
                        f"  - Share '{share_name}', pipeline '{pipeline_name}': "
                        f"target_asset '{_full_target_fqn}' already has an active pipeline "
                        f"named '{existing_name}' in the database. Do not create a new "
                        f"pipeline — a pipeline already exists for this target asset. "
                        f"Either use the existing pipeline name ('{existing_name}') with "
                        f"the same config for both shares, or reupload with a different "
                        f"target_asset name."
                    )
                    break  # one conflict per pipeline is enough

            # ── Check 3b: cross-type — pipeline target must not match active job target (full FQN) ──
            if job_repo and _full_target_fqn and _ext_cat and _ext_sch:
                try:
                    _job_rows = await job_repo.list_by_target_asset(_full_target_fqn, include_deleted=False)
                    for _jr in _job_rows:
                        _job_name = _jr.get("job_name", "?")
                        violations.append(
                            f"  - Share '{share_name}', pipeline '{pipeline_name}': "
                            f"target '{_full_target_fqn}' is actively managed by job "
                            f"'{_job_name}'. A pipeline and job cannot write to the same "
                            f"target. Use a different 'target_asset' on the pipeline, "
                            f"or reuse the existing job in the 'jobs' section."
                        )
                        break
                except Exception as _jdb_err:
                    logger.debug(f"Cross-type job check for pipeline '{pipeline_name}' failed: {_jdb_err}")

    # ── Check 4: every share_asset must have a corresponding pipeline or job ─
    # Also handles the case where the user supplied a TARGET asset name
    # instead of a source asset (lookup by target_table as fallback).
    # IMPORTANT: check BOTH share_assets AND share_assets_to_add — they are
    # independent lists and both need pipeline/job coverage validation.
    for share_config in shares:
        share_name = str(share_config.get("name", "")).strip()
        share_assets_raw = list(share_config.get("share_assets") or []) + list(
            share_config.get("share_assets_to_add") or []
        )
        if not share_assets_raw:
            continue

        yaml_source_assets: set = set()
        yaml_target_assets: set = set()
        for pipe in share_config.get("pipelines") or []:
            if not isinstance(pipe, dict):
                continue
            sa = pipe.get("source_asset")
            ta = pipe.get("target_asset")
            if sa and str(sa).strip():
                yaml_source_assets.add(str(sa).strip())
            if ta and str(ta).strip():
                yaml_target_assets.add(str(ta).strip())

        # Build job coverage set (same logic as auto_resolve_pipelines_for_assets)
        job_covered_assets: set[str] = set()
        job_schemas: set[str] = set()
        for j in share_config.get("jobs") or []:
            if not isinstance(j, dict):
                continue
            sa = str(j.get("source_asset") or "").strip().lower()
            if sa:
                job_covered_assets.add(sa)
                if len(sa.split(".")) == 2:
                    job_schemas.add(sa)
            # object_overrides names also count as covered
            for ov in j.get("object_overrides") or []:
                if isinstance(ov, dict):
                    ov_name = str(ov.get("name") or "").strip().lower()
                    if ov_name:
                        job_covered_assets.add(ov_name)

        for asset in share_assets_raw:
            a = str(asset).strip()
            if not a or a in yaml_source_assets:
                continue
            # Also covered if already defined as a target in this share's pipelines
            if a in yaml_target_assets:
                continue
            # Covered by a job (exact 3-tier match)
            if a.lower() in job_covered_assets:
                continue
            # Covered by a schema-level job (2-tier prefix match)
            if any(a.lower().startswith(schema + ".") for schema in job_schemas):
                continue

            # Asset has no pipeline in YAML — look in DB by source_table first
            try:
                db_pipelines = await pipeline_repo.list_by_source_table(a, include_deleted=False)
            except Exception as db_err:
                logger.warning(f"DB lookup for source_table '{a}' failed: {db_err}")
                db_pipelines = []

            # Fallback: try looking up by target_table
            db_target_pipelines: list = []
            if not db_pipelines:
                try:
                    db_target_pipelines = await pipeline_repo.list_by_target_table(a, include_deleted=False)
                except Exception:
                    db_target_pipelines = []

            if db_pipelines:
                if len(db_pipelines) > 1:
                    _names = [p.get("pipeline_name", "?") for p in db_pipelines]
                    violations.append(
                        f"  - Share '{share_name}': asset '{a}' matches {len(db_pipelines)} "
                        f"pipelines in the database: {_names}.\n"
                        f"    AMBIGUITY WARNING — to avoid a governance breach, please "
                        f"    disambiguate by specifying 'reuse: true' with 'pipeline_name', "
                        f"    'source_asset', and 'target_asset' in your pipeline config."
                    )
                else:
                    existing_name = db_pipelines[0].get("pipeline_name", "<unknown>")
                    violations.append(
                        f"  - Share '{share_name}': asset '{a}' has no pipeline in YAML, "
                        f"but pipeline '{existing_name}' already exists in the database for "
                        f"this source asset. Add to your YAML pipelines section:\n"
                        f"      - name_prefix: {existing_name}\n"
                        f"        reuse: true\n"
                        f"        source_asset: {a}"
                    )
            elif db_target_pipelines:
                _tp = db_target_pipelines[0]
                _tname = _tp.get("pipeline_name", "<unknown>")
                _tsource = _tp.get("source_table", "")
                logger.warning(
                    f"Share '{share_name}': asset '{a}' appears to be a TARGET name. "
                    f"Matched pipeline '{_tname}' (source={_tsource}). "
                    "Consider using the source asset name in share_assets for clarity."
                )
                if len(db_target_pipelines) > 1:
                    _all_names = [p.get("pipeline_name", "?") for p in db_target_pipelines]
                    violations.append(
                        f"  - Share '{share_name}': asset '{a}' is a target name that matches "
                        f"{len(db_target_pipelines)} pipelines: {_all_names}.\n"
                        f"    AMBIGUITY WARNING — please disambiguate by specifying "
                        f"    'reuse: true' with 'pipeline_name', 'source_asset', and "
                        f"    'target_asset' in your pipeline config."
                    )
                else:
                    violations.append(
                        f"  - Share '{share_name}': asset '{a}' appears to be a TARGET name. "
                        f"Matched pipeline '{_tname}' (source={_tsource}). Add to YAML:\n"
                        f"      - name_prefix: {_tname}\n"
                        f"        reuse: true\n"
                        f"        source_asset: {_tsource}\n"
                        f"        target_asset: {a}"
                    )
            else:
                violations.append(
                    f"  - Share '{share_name}': asset '{a}' has no pipeline or job defined. "
                    f"No existing pipeline found in database for this source or target.\n"
                    f"    Add a pipeline OR job to your YAML:\n\n"
                    f"    Pipeline (DLT, requires CDF):\n"
                    f"      - name_prefix: <pipeline_name>\n"
                    f"        source_asset: {a}\n"
                    f"        target_asset: <target_name>\n"
                    f"        schedule:\n"
                    f'          cron: "<cron_expression>"\n'
                    f'          timezone: "<timezone>"\n\n'
                    f"    Job (merge incremental/full refresh, no CDF required):\n"
                    f"      - job_name_prefix: <job_name>\n"
                    f"        source_asset: {a}\n"
                    f"        scd_type: full_refresh"
                )

    if violations:
        raise ValueError(
            "Pipeline validation failed:\n\n"
            + "\n".join(violations)
            + "\n\nPlease fix the conflicts in your YAML and resubmit."
        )

    logger.info("Pipeline/job name, target uniqueness, and source-asset coverage check passed")


async def auto_resolve_pipelines_for_assets(
    config: Dict[str, Any],
    pipeline_repo: PipelineRepository,
) -> None:
    """Auto-resolve pipelines for share_assets/share_assets_to_add when no pipeline section is defined.

    For each share that has share_assets or share_assets_to_add but NO pipelines section,
    looks up existing pipelines in the database and injects synthetic ``reuse: true`` entries.

    Lookup order per asset:
      1. ``pipeline_repo.list_by_source_table(asset)`` — match by source
      2. ``pipeline_repo.list_by_target_table(asset)`` — match by target (fallback)

    If exactly one pipeline is found, a synthetic entry is injected.
    If multiple are found, an ambiguity error is raised listing all options.
    If none are found, an error is raised asking the user for full pipeline config.

    This function mutates ``config["share"]`` in place, adding ``pipelines`` lists
    where they were absent.

    Must be called BEFORE ``validate_sharepack_config()`` so the synthetic entries
    pass the existing validation gate at line 334.
    """
    shares: list[Dict[str, Any]] = config.get("share") or []
    if not shares:
        return

    for share_config in shares:
        share_name = str(share_config.get("name", "")).strip()
        pipelines = share_config.get("pipelines") or []

        # Only auto-resolve when assets exist but NO pipelines are defined
        if pipelines:
            continue

        share_assets = share_config.get("share_assets") or share_config.get("share_assets_to_add") or []
        if not share_assets:
            continue

        # Build set of assets already covered by jobs (3-tier exact match + 2-tier schema prefix)
        jobs = share_config.get("jobs") or []
        job_covered_assets: set[str] = set()
        job_schemas: set[str] = set()
        for j in jobs:
            if isinstance(j, dict):
                sa = str(j.get("source_asset") or "").strip().lower()
                if sa:
                    job_covered_assets.add(sa)
                    if len(sa.split(".")) == 2:
                        job_schemas.add(sa)

        # If ALL assets are covered by jobs, skip auto-resolve entirely
        uncovered_assets = []
        for asset in share_assets:
            a = str(asset).strip()
            if not a:
                continue
            a_lower = a.lower()
            # Check exact match
            if a_lower in job_covered_assets:
                continue
            # Check schema coverage (2-tier job covering 3-tier asset)
            if any(a_lower.startswith(schema + ".") for schema in job_schemas):
                continue
            uncovered_assets.append(a)

        if not uncovered_assets:
            logger.info(
                f"Share '{share_name}': all {len(share_assets)} asset(s) covered by jobs — "
                "skipping pipeline auto-resolve"
            )
            continue

        logger.info(
            f"Share '{share_name}': {len(uncovered_assets)} asset(s) (of {len(share_assets)}) "
            f"not covered by jobs or pipelines — auto-resolving from database..."
        )

        synthetic_pipelines: list[Dict[str, Any]] = []
        errors: list[str] = []

        for asset in uncovered_assets:
            a = str(asset).strip()
            if not a:
                continue

            # Step 1: lookup by source_table
            try:
                db_by_source = await pipeline_repo.list_by_source_table(a, include_deleted=False)
            except Exception as db_err:
                logger.warning(f"DB lookup for source_table '{a}' failed: {db_err}")
                db_by_source = []

            if len(db_by_source) == 1:
                rec = db_by_source[0]
                target_short = (rec.get("target_table") or "").rsplit(".", 1)[-1]
                synthetic_pipelines.append(
                    {
                        "name_prefix": rec.get("pipeline_name", ""),
                        "source_asset": rec.get("source_table", a),
                        "target_asset": target_short,
                        "reuse": True,
                    }
                )
                logger.info(
                    f"  Auto-resolved asset '{a}' → pipeline '{rec.get('pipeline_name')}' "
                    f"(source match, target='{rec.get('target_table')}')"
                )
                continue

            if len(db_by_source) > 1:
                details = []
                for r in db_by_source:
                    details.append(
                        f"    - pipeline: {r.get('pipeline_name', '?')}, "
                        f"source: {r.get('source_table', '?')}, "
                        f"target: {r.get('target_table', '?')}"
                    )
                errors.append(
                    f"Share '{share_name}': asset '{a}' matches {len(db_by_source)} "
                    f"pipelines in the database:\n" + "\n".join(details) + "\n"
                    "AMBIGUITY — please disambiguate by adding a pipeline entry with "
                    "'reuse: true', specifying 'name_prefix', 'source_asset', and 'target_asset'."
                )
                continue

            # Step 2: lookup by target_table (asset might be a target name)
            try:
                db_by_target = await pipeline_repo.list_by_target_table(a, include_deleted=False)
            except Exception:
                db_by_target = []

            if len(db_by_target) == 1:
                rec = db_by_target[0]
                target_short = a.rsplit(".", 1)[-1]
                synthetic_pipelines.append(
                    {
                        "name_prefix": rec.get("pipeline_name", ""),
                        "source_asset": rec.get("source_table", ""),
                        "target_asset": target_short,
                        "reuse": True,
                    }
                )
                logger.info(
                    f"  Auto-resolved asset '{a}' → pipeline '{rec.get('pipeline_name')}' "
                    f"(target match, source='{rec.get('source_table')}')"
                )
                continue

            if len(db_by_target) > 1:
                details = []
                for r in db_by_target:
                    details.append(
                        f"    - pipeline: {r.get('pipeline_name', '?')}, "
                        f"source: {r.get('source_table', '?')}, "
                        f"target: {r.get('target_table', '?')}"
                    )
                errors.append(
                    f"Share '{share_name}': asset '{a}' (target name) matches "
                    f"{len(db_by_target)} pipelines in the database:\n" + "\n".join(details) + "\n"
                    "AMBIGUITY — please disambiguate by adding a pipeline entry with "
                    "'reuse: true', specifying 'name_prefix', 'source_asset', and 'target_asset'."
                )
                continue

            # Step 3: No pipeline found anywhere
            errors.append(
                f"Share '{share_name}': asset '{a}' has no pipeline or job in YAML and "
                f"no existing pipeline found in the database (searched by source and target).\n"
                f"Please add a pipeline OR job configuration to your YAML:\n\n"
                f"  Option 1 — Pipeline (DLT, requires CDF on source):\n"
                f"    pipelines:\n"
                f"      - name_prefix: <pipeline_name>\n"
                f"        source_asset: {a}\n"
                f"        target_asset: <target_name>\n"
                f"        schedule:\n"
                f'          cron: "<cron_expression>"\n'
                f'          timezone: "<timezone>"\n\n'
                f"  Option 2 — Job (merge incremental/full refresh, no CDF required):\n"
                f"    jobs:\n"
                f"      - job_name_prefix: <job_name>\n"
                f"        source_asset: {a}\n"
                f"        scd_type: full_refresh  # or 1/2 with key_columns + watermark_column\n"
                f"        schedule:\n"
                f'          cron: "<cron_expression>"\n'
                f'          timezone: "<timezone>"'
            )

        if errors:
            raise ValueError(
                "Auto-resolution of pipelines failed:\n\n" + "\n\n".join(errors) + "\n\nPlease fix and resubmit."
            )

        if synthetic_pipelines:
            share_config["pipelines"] = synthetic_pipelines
            logger.info(
                f"Share '{share_name}': injected {len(synthetic_pipelines)} synthetic "
                f"'reuse: true' pipeline(s) from database lookup"
            )


def validate_source_asset_access(
    config: Dict[str, Any],
    workspace_url: str,
) -> None:
    """Pre-flight check: verify every pipeline's and job's source_asset exists in Databricks.

    For each source_asset (3-tier: catalog.schema.table), calls
    ``w_client.tables.get(full_name=...)`` to confirm the table/view is accessible.
    For 2-tier names (catalog.schema), calls ``w_client.schemas.get(full_name=...)``.

    NOTE: Jobs do NOT require CDF (Change Data Feed) on source — unlike pipelines.
    This check only validates existence and accessibility.

    Runs BEFORE any Databricks mutations so there is nothing to roll back.

    Raises:
        ValueError: listing every inaccessible source asset (not fail-on-first).
    """
    from datetime import datetime
    from datetime import timezone

    from databricks.sdk import WorkspaceClient
    from dbrx_api.dbrx_auth.token_gen import get_auth_token

    shares: list[Dict[str, Any]] = config.get("share") or []
    if not shares:
        return

    # Collect unique source assets across all pipelines AND jobs
    source_assets: set[str] = set()
    for share_config in shares:
        for pipe in share_config.get("pipelines") or []:
            if not isinstance(pipe, dict):
                continue
            if pipe.get("reuse", False):
                continue
            sa = (pipe.get("source_asset") or "").strip()
            if sa:
                source_assets.add(sa)

        for job in share_config.get("jobs") or []:
            if not isinstance(job, dict):
                continue
            if job.get("reuse", False):
                continue
            sa = (job.get("source_asset") or "").strip()
            if sa:
                source_assets.add(sa)
            # Also validate object_overrides names (3-tier objects within schema jobs)
            for override in job.get("object_overrides") or []:
                if isinstance(override, dict):
                    ov_name = (override.get("name") or "").strip()
                    if ov_name:
                        source_assets.add(ov_name)

    if not source_assets:
        return

    logger.info(f"Validating access to {len(source_assets)} source asset(s) in workspace...")

    token = get_auth_token(datetime.now(timezone.utc))[0]
    w_client = WorkspaceClient(host=workspace_url, token=token)

    inaccessible: list[str] = []
    for asset in sorted(source_assets):
        parts = asset.split(".")
        try:
            if len(parts) == 3:
                w_client.tables.get(full_name=asset)
                logger.debug(f"  Source asset '{asset}' — accessible")
            elif len(parts) == 2:
                w_client.schemas.get(full_name=asset)
                logger.debug(f"  Source schema '{asset}' — accessible")
            else:
                inaccessible.append(
                    f"  - '{asset}': invalid format (expected 2-tier catalog.schema " "or 3-tier catalog.schema.table)"
                )
        except Exception as e:
            error_msg = str(e).lower()
            if "does not exist" in error_msg or "not found" in error_msg:
                inaccessible.append(f"  - '{asset}': does not exist in workspace")
            elif "permission" in error_msg or "unauthorized" in error_msg or "forbidden" in error_msg:
                inaccessible.append(f"  - '{asset}': insufficient permissions — {e}")
            else:
                inaccessible.append(f"  - '{asset}': not accessible — {e}")

    if inaccessible:
        raise ValueError(
            f"Source asset access validation failed for workspace '{workspace_url}':\n\n"
            + "\n".join(inaccessible)
            + "\n\nPlease check that the source assets exist and that the service principal "
            "has the required permissions. Rolling back — no changes were made."
        )

    logger.info(f"All {len(source_assets)} source asset(s) are accessible")


async def validate_job_target_collisions(
    config: Dict[str, Any],
    workspace_url: str,
    job_repo=None,
    pipeline_repo=None,
) -> None:
    """Pre-flight check: detect target table collisions for jobs.

    Step A: YAML-level — no two jobs in the same pack should resolve to the same target.
    Step B: Databricks API — target table must not already exist as an unmanaged table.
    Tracked targets (in our DB via job_repo or pipeline_repo) are OK (cross-share reuse).
    """
    from dbrx_api.workflow.orchestrator.job_flow import _derive_target_asset

    shares = config.get("share") or []
    errors: List[str] = []
    # Canonical FQN (as derived) for Databricks API; lowercase key for duplicate detection
    targets_by_lower: Dict[str, str] = {}  # lowercase -> job label
    targets_canonical: Dict[str, str] = {}  # lowercase -> canonical FQN

    for share_config in shares:
        share_name = (share_config.get("name") or "").strip()
        delta_share = share_config.get("delta_share") or {}
        ext_catalog = (delta_share.get("ext_catalog_name") or "").strip()
        ext_schema = (delta_share.get("ext_schema_name") or "").strip()
        prefix_assetname = (delta_share.get("prefix_assetname") or "").strip()

        if not ext_catalog or not ext_schema:
            continue

        for job in share_config.get("jobs") or []:
            if not isinstance(job, dict) or job.get("reuse", False):
                continue

            job_prefix = job.get("job_name_prefix", "?")
            source_asset = (job.get("source_asset") or "").strip()
            target_override = (job.get("target_asset") or "").strip() or None

            if not source_asset:
                continue

            is_schema = len(source_asset.split(".")) == 2
            if is_schema:
                continue  # Schema targets derived at provision time after expansion

            # ── Preflight: block upgrade if job is cross-share protected ──
            if job_repo and source_asset:
                _yaml_scd = (job.get("scd_type") or job.get("load_strategy") or "").strip().lower()
                _yaml_scd = {"1": "scd1", "2": "scd2", "scd1": "scd1", "scd2": "scd2"}.get(_yaml_scd, _yaml_scd)
                _yaml_keys = (job.get("key_columns") or "").strip()
                _yaml_wm = (job.get("watermark_column") or "").strip()
                if _yaml_scd:
                    try:
                        _existing_rows = await job_repo.list_by_source_asset(source_asset)
                        if _existing_rows:
                            _existing = _existing_rows[0]
                            _db_scd = (_existing.get("load_strategy") or "").strip().lower()
                            _db_keys = (_existing.get("key_columns") or "").strip()
                            _db_wm = (_existing.get("watermark_column") or "").strip()
                            _would_upgrade = (
                                (_db_scd and _yaml_scd and _yaml_scd != _db_scd)
                                or (_yaml_keys and _db_keys and _yaml_keys != _db_keys)
                                or (_yaml_wm and _db_wm and _yaml_wm != _db_wm)
                            )
                            if _would_upgrade:
                                _dbrx_id = _existing.get("databricks_job_id", "")
                                if _dbrx_id:
                                    _all = await job_repo.list_by_databricks_job_id(_dbrx_id, include_deleted=False)
                                    _others = [r for r in _all if r.get("job_id") != _existing.get("job_id")]
                                    if _others:
                                        _target = _existing.get("target_asset", "?")
                                        _other_ids = [str(r.get("share_id", "?")) for r in _others]
                                        errors.append(
                                            f"Job '{job_prefix}': cannot upgrade "
                                            f"(load strategy {_db_scd} → {_yaml_scd}) — "
                                            f"target '{_target}' is reused by "
                                            f"{len(_others)} other share(s) "
                                            f"(share_ids: {', '.join(_other_ids)}). "
                                            f"Compliance: shared target assets must not be disrupted. "
                                            f"Create a new job with a different target_asset instead."
                                        )
                    except Exception:
                        pass  # DB unavailable — provisioning-time check will catch it

            # Per-job ext_catalog/ext_schema override (falls back to share-level)
            job_ext_catalog = (job.get("ext_catalog_name") or ext_catalog).strip()
            job_ext_schema = (job.get("ext_schema_name") or ext_schema).strip()

            target = _derive_target_asset(
                source_asset,
                job_ext_catalog,
                job_ext_schema,
                prefix_assetname,
                target_override,
                is_schema_expanded=False,
            )

            # Step A: YAML duplicate check (case-insensitive)
            target_lower = target.strip().lower()
            job_label = f"{share_name}/{job_prefix}"
            if target_lower in targets_by_lower:
                other_label = targets_by_lower[target_lower]
                errors.append(
                    f"Target collision: jobs '{other_label}' and '{job_label}' "
                    f"both resolve to target '{target}'. "
                    f"Use 'target_asset' on one of them to specify a different name."
                )
            else:
                targets_by_lower[target_lower] = job_label
                targets_canonical[target_lower] = target  # keep original casing for API

    # Step A2: YAML cross-type check — job target must not match any pipeline target (full FQN only)
    _pipeline_targets_lower: Dict[str, str] = {}  # full FQN lower -> pipeline label
    for share_config in shares:
        _sn = (share_config.get("name") or "").strip()
        _ds = share_config.get("delta_share") or {}
        _p_cat = (_ds.get("ext_catalog_name") or "").strip()
        _p_sch = (_ds.get("ext_schema_name") or "").strip()
        for pipe in share_config.get("pipelines") or []:
            if not isinstance(pipe, dict):
                continue
            _pname = (pipe.get("name_prefix") or pipe.get("name") or "").strip()
            _ta = (pipe.get("target_asset") or "").strip()
            _pc = (pipe.get("ext_catalog_name") or _p_cat).strip()
            _ps = (pipe.get("ext_schema_name") or _p_sch).strip()
            if _ta and _pc and _ps:
                _pfqn_lower = f"{_pc}.{_ps}.{_ta}".lower()
                _pipeline_targets_lower[_pfqn_lower] = f"{_sn}/{_pname}"

    for target_lower, job_label in targets_by_lower.items():
        if target_lower in _pipeline_targets_lower:
            pipe_label = _pipeline_targets_lower[target_lower]
            errors.append(
                f"Target conflict: job '{job_label}' resolves to target "
                f"'{targets_canonical.get(target_lower, target_lower)}' which is already "
                f"written by pipeline '{pipe_label}'. A job and pipeline cannot write to "
                f"the same target. Use 'target_asset' on the job to specify a different name, "
                f"or reuse the existing pipeline in the 'pipelines' section."
            )

    # Step B: Databricks API collision check (use canonical FQN, not lowercased)
    if targets_canonical and workspace_url:
        from datetime import datetime
        from datetime import timezone

        from dbrx_api.dbrx_auth.token_gen import get_auth_token

        try:
            from databricks.sdk import WorkspaceClient

            session_token = get_auth_token(datetime.now(timezone.utc))[0]
            w_client = WorkspaceClient(host=workspace_url, token=session_token)

            for target_lower, canonical_fqn in targets_canonical.items():
                job_label = targets_by_lower[target_lower]
                try:
                    w_client.tables.get(full_name=canonical_fqn)
                    # Table exists — check if tracked by us (include soft-deleted records
                    # so previously-managed tables that linger after pipeline/job deletion
                    # are recognized and reused instead of blocked)
                    is_tracked = False
                    if job_repo and not is_tracked:
                        try:
                            tracked_jobs = await job_repo.list_by_target_asset(canonical_fqn, include_deleted=True)
                            if tracked_jobs:
                                is_tracked = True
                        except Exception:
                            pass
                    if pipeline_repo and not is_tracked:
                        try:
                            tracked_pipes = await pipeline_repo.list_by_target_table(
                                canonical_fqn, include_deleted=True
                            )
                            if tracked_pipes:
                                is_tracked = True
                        except Exception:
                            pass

                    if not is_tracked:
                        errors.append(
                            f"Target table '{canonical_fqn}' (for job '{job_label}') already exists in Databricks "
                            f"but is not managed by Delta Share. Use 'target_asset' on the job to specify "
                            f"a different target name, or use 'prefix_assetname' on the share."
                        )
                    else:
                        # Distinguish actively tracked vs previously managed (soft-deleted)
                        _active_jobs = []
                        _active_pipes = []
                        try:
                            if job_repo:
                                _active_jobs = await job_repo.list_by_target_asset(canonical_fqn)
                            if pipeline_repo:
                                _active_pipes = await pipeline_repo.list_by_target_table(canonical_fqn)
                        except Exception:
                            pass
                        if _active_pipes:
                            # Cross-type conflict: an active pipeline writes to this target
                            _pipe_name = _active_pipes[0].get("pipeline_name", "?")
                            errors.append(
                                f"Target '{canonical_fqn}' (for job '{job_label}') is actively managed "
                                f"by pipeline '{_pipe_name}'. A job and pipeline cannot write to the "
                                f"same target. Use 'target_asset' on the job to specify a different name, "
                                f"or remove the pipeline first."
                            )
                        elif _active_jobs:
                            # Fetch enriched rows with share_name for clear error messages
                            _enriched_jobs = []
                            try:
                                _enriched_jobs = await job_repo.list_active_by_target_asset_with_share_name(
                                    canonical_fqn
                                )
                            except Exception:
                                _enriched_jobs = _active_jobs  # fallback to basic rows

                            # Parse YAML share_name and job prefix from job_label ("share/prefix")
                            _yaml_share = job_label.split("/")[0] if "/" in job_label else ""
                            _yaml_prefix = job_label.split("/")[-1] if "/" in job_label else job_label

                            def _job_matches_prefix(row_job_name: str, prefix: str) -> bool:
                                """Check if a DB job_name matches the YAML prefix (exact or schema-expanded)."""
                                rn = (row_job_name or "").strip().lower()
                                pf = prefix.strip().lower()
                                return rn == pf or rn.startswith(pf + "_")

                            # Rows for the share named in this YAML (may coexist with sibling shares).
                            _this_share_rows = [
                                r
                                for r in _enriched_jobs
                                if (r.get("share_name") or "").strip().lower() == _yaml_share.lower()
                            ]
                            _same_share_match = any(
                                _job_matches_prefix(r.get("job_name", ""), _yaml_prefix) for r in _this_share_rows
                            )
                            _cross_share = [
                                r
                                for r in _enriched_jobs
                                if (r.get("share_name") or "").strip().lower() != _yaml_share.lower()
                                and (r.get("share_name") or "").strip()  # skip NULL share_name
                            ]

                            if _same_share_match:
                                logger.debug(
                                    f"Target '{canonical_fqn}' exists and is actively tracked "
                                    f"for share '{_yaml_share}' with job prefix '{_yaml_prefix}' "
                                    f"(OK — UPDATE or sibling shares; "
                                    f"{len(_cross_share)} other share row(s) may reference same target)"
                                )
                            elif _cross_share:
                                _ex = _cross_share[0]
                                _ex_name = _ex.get("job_name", "?")
                                _ex_share = _ex.get("share_name") or str(_ex.get("share_id", "?"))
                                errors.append(
                                    f"Target '{canonical_fqn}' (for job '{job_label}') is already managed "
                                    f"by job '{_ex_name}' in share '{_ex_share}'. "
                                    f"Use 'reuse: true' to attach the existing job to this share, "
                                    f"or use a different 'target_asset'."
                                )
                            else:
                                _ex = _enriched_jobs[0] if _enriched_jobs else {}
                                _ex_name = _ex.get("job_name", "?")
                                errors.append(
                                    f"Target '{canonical_fqn}' (for job '{job_label}') is already managed "
                                    f"by a different job '{_ex_name}' in the same share. "
                                    f"Do not create a second job for the same target. "
                                    f"Use 'reuse: true' or change 'target_asset'."
                                )
                        else:
                            logger.info(
                                f"Target '{canonical_fqn}' exists in Databricks and was previously managed "
                                f"by Delta Share (soft-deleted record found). Will be reused."
                            )
                except Exception:
                    # Table doesn't exist — good
                    pass
        except ImportError:
            logger.debug("Databricks SDK not available for target collision check")
        except Exception as e:
            logger.debug(f"Target collision check skipped: {e}")

    # ── Step C: Cross-type check — jobs must not reference pipeline sources, and vice versa ──
    # A source_asset managed by a pipeline cannot be used in a job (and vice versa).
    # Users must use the same Databricks object type (pipeline or job) across shares.
    shares = config.get("share") or []
    for share_config in shares:
        share_name = (share_config.get("name") or "").strip()

        # ── Collect new (non-reuse) job entries: source, target, prefix ──
        delta_share = share_config.get("delta_share") or {}
        _ext_cat = (delta_share.get("ext_catalog_name") or "").strip()
        _ext_sch = (delta_share.get("ext_schema_name") or "").strip()
        _prefix = (delta_share.get("prefix_assetname") or "").strip()

        _new_jobs: List[Dict[str, str]] = []  # [{source, target, prefix}]
        for job in share_config.get("jobs") or []:
            if not isinstance(job, dict) or job.get("reuse", False):
                continue
            _src = (job.get("source_asset") or "").strip()
            if not _src or len(_src.split(".")) == 2:
                continue  # skip schema-level (targets unknown at preflight)
            _tgt_override = (job.get("target_asset") or "").strip() or None
            _j_cat = (job.get("ext_catalog_name") or _ext_cat).strip()
            _j_sch = (job.get("ext_schema_name") or _ext_sch).strip()
            if _j_cat and _j_sch:
                _derived = _derive_target_asset(_src, _j_cat, _j_sch, _prefix, _tgt_override)
                _new_jobs.append(
                    {"source": _src, "target": _derived.strip().lower(), "prefix": job.get("job_name_prefix", "?")}
                )

        _new_pipelines: List[Dict[str, str]] = []  # [{source, target, target_canonical, prefix}]
        for pipe in share_config.get("pipelines") or []:
            if not isinstance(pipe, dict) or pipe.get("reuse", False):
                continue
            _src = (pipe.get("source_asset") or pipe.get("source_table") or "").strip()
            _tgt_short = (pipe.get("target_asset") or "").strip()
            if not _tgt_short:
                _tgt_short = _src.split(".")[-1] if _src else ""
            if not (_src and _tgt_short):
                continue
            _p_cat = (pipe.get("ext_catalog_name") or _ext_cat).strip()
            _p_sch = (pipe.get("ext_schema_name") or _ext_sch).strip()
            _tgt_fqn = f"{_p_cat}.{_p_sch}.{_tgt_short}" if _p_cat and _p_sch else _tgt_short
            _new_pipelines.append(
                {
                    "source": _src,
                    "target": _tgt_fqn.lower(),
                    "target_canonical": _tgt_fqn,
                    "prefix": pipe.get("name_prefix") or pipe.get("name") or "?",
                }
            )

        # ── Collect reuse entries to validate cross-type ──
        _reuse_jobs: List[Dict[str, str]] = []
        for job in share_config.get("jobs") or []:
            if isinstance(job, dict) and job.get("reuse", False):
                _src = (job.get("source_asset") or "").strip()
                if _src:
                    _reuse_jobs.append({"source": _src, "prefix": job.get("job_name_prefix", "?")})

        _reuse_pipelines: List[Dict[str, str]] = []
        for pipe in share_config.get("pipelines") or []:
            if isinstance(pipe, dict) and pipe.get("reuse", False):
                _src = (pipe.get("source_table") or pipe.get("source_asset") or "").strip()
                if _src:
                    _reuse_pipelines.append({"source": _src, "prefix": pipe.get("name_prefix", "?")})

        # ── Rule 1: Target already owned by a different Databricks object type ──
        # A new job cannot write to a target that a pipeline already owns (and vice versa)
        if pipeline_repo:
            for _j in _new_jobs:
                try:
                    _pipe_rows = await pipeline_repo.list_by_target_table(_j["target"])
                    if _pipe_rows:
                        _pn = _pipe_rows[0].get("pipeline_name", "?")
                        errors.append(
                            f"Share '{share_name}': job '{_j['prefix']}' target '{_j['target']}' "
                            f"is already owned by pipeline '{_pn}'. "
                            f"Cannot write to the same target from both a job and a pipeline. "
                            f"Use a different target_asset for the job."
                        )
                except Exception:
                    pass

        if job_repo:
            for _p in _new_pipelines:
                try:
                    _job_rows = await job_repo.list_by_target_asset(_p["target"])
                    if _job_rows:
                        _jn = _job_rows[0].get("job_name", "?")
                        errors.append(
                            f"Share '{share_name}': pipeline '{_p['prefix']}' target '{_p['target']}' "
                            f"is already owned by job '{_jn}'. "
                            f"Cannot write to the same target from both a pipeline and a job. "
                            f"Use a different target_table for the pipeline."
                        )
                except Exception:
                    pass

        # ── Rule 2: Source+target combination already exists as other type ──
        if pipeline_repo:
            for _j in _new_jobs:
                try:
                    _pipe_rows = await pipeline_repo.list_by_source_table(_j["source"])
                    for _pr in _pipe_rows:
                        _pt = (_pr.get("target_table") or "").strip().lower()
                        if _pt and _pt == _j["target"]:
                            errors.append(
                                f"Share '{share_name}': source '{_j['source']}' → target '{_j['target']}' "
                                f"already exists as pipeline '{_pr.get('pipeline_name', '?')}'. "
                                f"Use 'reuse: true' in the pipelines section instead."
                            )
                            break
                except Exception:
                    pass

        if job_repo:
            for _p in _new_pipelines:
                try:
                    _job_rows = await job_repo.list_by_source_asset(_p["source"])
                    for _jr in _job_rows:
                        _jt = (_jr.get("target_asset") or "").strip().lower()
                        if _jt and _jt == _p["target"]:
                            errors.append(
                                f"Share '{share_name}': source '{_p['source']}' → target '{_p['target']}' "
                                f"already exists as job '{_jr.get('job_name', '?')}'. "
                                f"Use 'reuse: true' in the jobs section instead."
                            )
                            break
                except Exception:
                    pass

        # ── Rule 3: Reuse must match the correct Databricks object type ──
        # reuse: true in jobs section → source must exist as a job, not a pipeline
        # reuse: true in pipelines section → source must exist as a pipeline, not a job
        if pipeline_repo:
            for _rj in _reuse_jobs:
                try:
                    _pipe_rows = await pipeline_repo.list_by_source_table(_rj["source"])
                    if _pipe_rows and not (job_repo and await job_repo.list_by_source_asset(_rj["source"])):
                        _pn = _pipe_rows[0].get("pipeline_name", "?")
                        errors.append(
                            f"Share '{share_name}': job '{_rj['prefix']}' has reuse=true for "
                            f"source '{_rj['source']}', but this source exists as pipeline '{_pn}'. "
                            f"Move the reuse entry to the pipelines section."
                        )
                except Exception:
                    pass

        if job_repo:
            for _rp in _reuse_pipelines:
                try:
                    _job_rows = await job_repo.list_by_source_asset(_rp["source"])
                    if _job_rows and not (pipeline_repo and await pipeline_repo.list_by_source_table(_rp["source"])):
                        _jn = _job_rows[0].get("job_name", "?")
                        errors.append(
                            f"Share '{share_name}': pipeline '{_rp['prefix']}' has reuse=true for "
                            f"source '{_rp['source']}', but this source exists as job '{_jn}'. "
                            f"Move the reuse entry to the jobs section."
                        )
                except Exception:
                    pass

    if errors:
        raise ValueError("Job preflight check failed:\n\n" + "\n".join(f"  - {e}" for e in errors))

    if targets_canonical:
        logger.info(f"Job target collision check passed ({len(targets_canonical)} target(s) verified)")


async def validate_metadata(metadata: Dict[str, Any]) -> None:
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
        value = metadata.get(field)
        if value and isinstance(value, str) and value.strip():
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
        # Run in thread to avoid blocking the async event loop
        logger.info(f"Checking workspace URL reachability: {workspace_url}")

        def _check_reachability():
            return requests.head(workspace_url, timeout=10, allow_redirects=True)

        try:
            response = await asyncio.to_thread(_check_reachability)
            if response.status_code >= 500:
                raise ValueError(f"Workspace URL returned server error (HTTP {response.status_code}): {workspace_url}")
            logger.info(f"✓ workspace_url is reachable: {workspace_url} (HTTP {response.status_code})")
        except requests.exceptions.Timeout:
            raise ValueError(f"Workspace URL timed out (not reachable): {workspace_url}")
        except requests.exceptions.ConnectionError:
            raise ValueError(f"Workspace URL connection failed (not reachable): {workspace_url}")
        except requests.exceptions.RequestException as e:
            logger.warning(f"Workspace URL returned HTTP error but is reachable: {e}")
            logger.info(f"✓ workspace_url is reachable (server responded): {workspace_url}")

    except ValueError:
        raise
    except Exception as e:
        raise ValueError(f"Invalid workspace_url: {e}")

    # 6. Validate authentication token works for this workspace
    # Run in thread to avoid blocking the async event loop (SDK calls are synchronous)
    logger.info("Validating authentication token for workspace...")
    try:
        from datetime import datetime
        from datetime import timezone

        from databricks.sdk import WorkspaceClient
        from dbrx_api.dbrx_auth.token_gen import get_auth_token

        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)

        def _test_auth():
            return list(w_client.recipients.list(max_results=1))

        try:
            await asyncio.to_thread(_test_auth)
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
                raise ValueError(f"Authentication test failed for {workspace_url}: {auth_msg}")

    except ValueError:
        raise
    except Exception as test_error:
        logger.warning(f"Could not test authentication (proceeding anyway): {test_error}")

    logger.info("=" * 80)
    logger.info("✓ ALL METADATA VALIDATIONS PASSED")
    logger.info("=" * 80)


async def resolve_metadata_from_db(config: Dict[str, Any], pool) -> None:
    """Auto-populate optional metadata fields from tenant/project DB records.

    Resolves the following when not explicitly set in the YAML:
      - configurator  → project.configurator (first), then tenant.configurator_team
      - approver      → project.approver
      - executive_team → tenant.executive_team

    Mutates config["metadata"] in-place.
    """
    import json as _json

    from dbrx_api.workflow.db.repository_project import ProjectRepository
    from dbrx_api.workflow.db.repository_tenant import TenantRepository

    metadata = config["metadata"]
    tenant_name = metadata.get("business_line") or metadata.get("tenant")
    if not tenant_name:
        logger.debug("resolve_metadata_from_db: no tenant/business_line in metadata — skipping")
        return

    tenant_repo = TenantRepository(pool)
    tenant = await tenant_repo.get_by_name(tenant_name)
    if not tenant:
        logger.debug(f"resolve_metadata_from_db: tenant '{tenant_name}' not found in DB — skipping")
        return

    tenant_id = tenant["tenant_id"]

    project = None
    project_name = metadata.get("project_name")
    if project_name:
        project_repo = ProjectRepository(pool)
        project = await project_repo.get_by_tenant_and_name(tenant_id, project_name)

    def _parse_jsonb(value) -> List[str]:
        if isinstance(value, list):
            return value
        if isinstance(value, str):
            try:
                parsed = _json.loads(value)
                return parsed if isinstance(parsed, list) else []
            except (ValueError, TypeError):
                return [v.strip() for v in value.split(",") if v.strip()]
        return []

    if not metadata.get("configurator"):
        if project:
            proj_configurators = _parse_jsonb(project.get("configurator"))
            if proj_configurators:
                metadata["configurator"] = ", ".join(proj_configurators)
                logger.info(f"Auto-resolved configurator from project '{project_name}': {metadata['configurator']}")

        if not metadata.get("configurator"):
            tenant_configurators = _parse_jsonb(tenant.get("configurator_team"))
            if tenant_configurators:
                metadata["configurator"] = ", ".join(tenant_configurators)
                logger.info(f"Auto-resolved configurator from tenant '{tenant_name}': {metadata['configurator']}")

    if not metadata.get("approver") and project:
        proj_approvers = _parse_jsonb(project.get("approver"))
        if proj_approvers:
            metadata["approver"] = ", ".join(proj_approvers)
            logger.info(f"Auto-resolved approver from project '{project_name}': {metadata['approver']}")

    if not metadata.get("executive_team"):
        tenant_exec = _parse_jsonb(tenant.get("executive_team"))
        if tenant_exec:
            metadata["executive_team"] = ", ".join(tenant_exec)
            logger.info(f"Auto-resolved executive_team from tenant '{tenant_name}': {metadata['executive_team']}")


def _build_per_share_recipient_context(
    shares_config: List[Dict[str, Any]],
    missing_set: set,
) -> str:
    """Build YAML-like snippet showing which shares reference the missing recipients."""
    lines: list[str] = []
    for sc in shares_config:
        share_name = sc.get("name", "")
        refs = set(sc.get("recipients", [])) | set(sc.get("recipients_to_add", []))
        hits = sorted(refs & missing_set)
        if hits:
            lines.append(f"  share:\n    - name: {share_name}\n      recipients:\n")
            for h in hits:
                lines.append(f"        - {h}\n")
    return "".join(lines) if lines else ""


def _build_refresh_failure_warnings(
    failed_refreshes: List[Dict[str, Any]],
) -> List[str]:
    """Build actionable per-pipeline warning strings for refresh failures.

    Each warning clearly states which pipeline failed, which target was NOT
    attached to the share, and advises the user to check the Databricks job
    and resubmit with ``full_refresh: true`` in an UPDATE YAML.
    """
    warnings: List[str] = []
    for f in failed_refreshes:
        p_name = f.get("pipeline_name", "unknown")
        share_name = f.get("share_name", "unknown")
        source = f.get("source_table", "unknown")
        target = f.get("target_table", "unknown")
        error = f.get("message", "unknown")
        failure_type = f.get("failure_type", "refresh")

        if failure_type == "target_not_materialized":
            msg = (
                f"Pipeline '{p_name}': target table '{target}' was NOT created "
                f"in Databricks after pipeline refresh. The pipeline reported "
                f"success (IDLE) but the target table does not exist. "
                f"This typically means the DLT pipeline completed without "
                f"producing output (empty source table, schema mismatch, or "
                f"internal DLT error). Check the pipeline events in Databricks "
                f"for details. "
                f"Resubmit an UPDATE YAML with full_refresh: true for "
                f"source_asset '{source}' to retry."
            )
        elif failure_type == "attachment":
            msg = (
                f"Pipeline '{p_name}': target asset '{target}' was NOT attached "
                f"to share '{share_name}'. The pipeline refresh succeeded but "
                f"the share attachment failed. Error: {error}. "
                f"Resubmit an UPDATE YAML with full_refresh: true for "
                f"source_asset '{source}' to retry the attachment."
            )
        elif failure_type == "continuous_flip":
            msg = (
                f"Pipeline '{p_name}': full refresh succeeded and target asset "
                f"'{target}' was attached to share '{share_name}', but switching "
                f"to continuous mode FAILED. The pipeline remains in serverless mode. "
                f"Error: {error}. "
                f"Fix the underlying issue and resubmit an UPDATE YAML with "
                f"continuous: true to retry the mode switch."
            )
        else:
            msg = (
                f"Pipeline '{p_name}': full refresh FAILED — target asset "
                f"'{target}' was NOT attached to share '{share_name}'. "
                f"Please check the pipeline job in Databricks for failure details. "
                f"Error: {error}. "
                f"To retry, resubmit an UPDATE YAML with full_refresh: true "
                f"for source_asset '{source}'."
            )
        warnings.append(msg)
    return warnings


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
        "Resources (shares, recipients, pipelines, jobs) were created successfully in Databricks",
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


def _scrub_removed_targets(
    share_db_entries: List[Dict[str, Any]],
    removed_targets_by_share: Dict[str, set],
) -> None:
    """Remove revoked target assets from share_db_entries in-place.

    Guards against stale Databricks re-reads or carry-forward logic
    re-introducing assets that were explicitly removed in this request.
    """
    for sde in share_db_entries:
        sname = sde.get("share_name", "")
        if sname not in removed_targets_by_share:
            continue
        _bad = removed_targets_by_share[sname]
        _before = sde.get("share_assets") or []
        _after = [a for a in _before if a not in _bad]
        if len(_after) != len(_before):
            logger.info(
                f"Share '{sname}': scrubbed {len(_before) - len(_after)} "
                f"revoked target(s) from share_db_entries before DB persist"
            )
            sde["share_assets"] = _after


async def provision_sharepack_new(
    pool,
    share_pack: Dict[str, Any],
    settings: Optional["Settings"] = None,
):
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

    from dbrx_api.workflow.db.repository_job import JobRepository

    job_repo_preflight = JobRepository(pool) if hasattr(pool, "acquire") else None

    # Track created resources for rollback
    created_resources = {
        "recipients": [],
        "shares": [],
        "pipelines": [],
    }

    # Track persisted DB entity IDs for DB rollback on failure
    persisted_db_ids: Dict[str, list] = {
        "recipient_ids": [],
        "share_ids": [],
        "pipeline_ids": [],
        "activation_token_ids": [],
    }

    current_step = ""
    created_by = ""
    share_name_to_id: Dict[str, Any] = {}
    recipient_rollback_list = []
    recipient_db_entries = []
    activation_token_entries: List[Dict[str, Any]] = []
    share_rollback_list = []
    share_db_entries = []
    pipeline_rollback_list = []
    pipeline_db_entries = []
    pipeline_compute_migration_warnings: list[str] = []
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
        current_step = "Step 0/11: Validating metadata and configuration"
        await tracker.update(current_step)
        await validate_metadata(config["metadata"])
        await resolve_metadata_from_db(config, pool)
        propagate_shared_pipeline_configs(config)
        from dbrx_api.workflow.pipeline_continuous import (
            normalize_sharepack_config_pipelines as _normalize_sharepack_pipelines,
        )

        _normalize_sharepack_pipelines(config)
        await auto_resolve_pipelines_for_assets(config, pipeline_repo)
        validate_sharepack_config(config)
        validate_field_values(config)
        await validate_pipeline_source_uniqueness(config, pipeline_repo, job_repo=job_repo_preflight)
        validate_source_asset_access(config, workspace_url)
        await validate_job_target_collisions(
            config, workspace_url, job_repo=job_repo_preflight, pipeline_repo=pipeline_repo
        )

        # Step 1: Initialize and detect scope
        current_step = "Step 1/11: Initializing provisioning"
        await tracker.update(current_step)

        created_by = config["metadata"]["requestor"]
        has_recipients = bool(config.get("recipient"))
        has_shares = bool(config.get("share"))
        logger.info(f"Provisioning scope: recipients={has_recipients}, shares={has_shares}")

        # Step 2: Ensure recipients in Databricks, then persist to DB
        # Token operations (rotation, expiry) are deferred to after pipelines.
        recipient_warnings: list[str] = []
        deferred_token_ops: list = []
        if has_recipients:
            current_step = "Step 2/11: Creating/updating recipients (non-token ops)"
            await tracker.update(current_step)
            recipient_warnings, deferred_token_ops = await ensure_recipients(
                workspace_url=workspace_url,
                recipients_config=config["recipient"],
                rollback_list=recipient_rollback_list,
                db_entries=recipient_db_entries,
                created_resources=created_resources,
                activation_token_entries=activation_token_entries,
            )

            # Persist recipients to DB immediately after Databricks success.
            # Only track newly created recipient IDs for DB rollback.
            if recipient_db_entries:
                _created_recip_names = {
                    e["recipient_name"] for e in recipient_db_entries if e.get("action") == "created"
                }
                _rids = await persist_recipients_to_db(recipient_db_entries, share_pack_id, created_by, recipient_repo)
                for entry in recipient_db_entries:
                    _rid = entry.get("recipient_id")
                    if _rid and entry.get("recipient_name") in _created_recip_names:
                        persisted_db_ids["recipient_ids"].append(_rid)
                logger.info(f"Persisted {len(_rids)} recipient(s) to DB after Step 2")
        else:
            logger.info("No recipients in config - skipping recipient provisioning")
            await tracker.update("Step 2/11: Skipping recipients (not in config)")

        # Step 3: Validate recipient references in shares (3-tier: YAML → DB → Databricks)
        if has_shares:
            current_step = "Step 3/11: Validating recipient references"
            await tracker.update(current_step)
            logger.info("Validating that all recipients referenced in shares exist...")

            yaml_recipients = {r["name"] for r in config["recipient"]}

            referenced_recipients = set()
            for share_config in config["share"]:
                referenced_recipients.update(share_config.get("recipients", []))
                referenced_recipients.update(share_config.get("recipients_to_add", []))

            unknown_recipients = referenced_recipients - yaml_recipients

            if unknown_recipients:
                logger.info(
                    f"Found {len(unknown_recipients)} recipient(s) not in YAML, "
                    "checking database then Databricks..."
                )

                # Tier 1: Check database for previously provisioned recipients
                still_unknown = set()
                for rname in unknown_recipients:
                    try:
                        db_rows = await recipient_repo.list_by_recipient_name(rname)
                        if db_rows:
                            logger.info(f"✓ Recipient '{rname}' found in database (previously provisioned)")
                        else:
                            still_unknown.add(rname)
                    except Exception as db_err:
                        logger.warning(f"DB lookup failed for recipient '{rname}': {db_err}")
                        still_unknown.add(rname)

                # Tier 2: Check Databricks for remaining unknowns
                if still_unknown:
                    logger.info(f"{len(still_unknown)} recipient(s) not in DB, checking Databricks...")
                    from dbrx_api.dltshr.recipient import get_recipients

                    missing_recipients = []
                    for rname in still_unknown:
                        try:
                            existing = get_recipients(rname, workspace_url)
                            if existing:
                                logger.info(f"✓ Recipient '{rname}' found in Databricks (not in YAML or DB)")
                            else:
                                missing_recipients.append(rname)
                        except Exception as dbrx_err:
                            logger.warning(f"Could not verify recipient '{rname}' in Databricks: {dbrx_err}")
                            logger.warning(f"Assuming recipient '{rname}' exists (verification failed)")

                    # Tier 3: Fail with detailed error listing share-level context
                    if missing_recipients:
                        missing_sorted = sorted(missing_recipients)
                        per_share_lines = _build_per_share_recipient_context(
                            config["share"],
                            set(missing_sorted),
                        )
                        error_msg = (
                            f"Recipient validation failed.\n\n"
                            f"The following recipients do not exist anywhere:\n"
                            + "".join(f"  - {n}\n" for n in missing_sorted)
                            + "\n"
                            f"These recipients were:\n"
                            f"  - NOT found in the database (no prior provisioning record)\n"
                            f"  - NOT found in Databricks workspace ({workspace_url})\n"
                            f"  - NOT declared in the 'recipient' section of this YAML\n\n"
                            f"To fix this, define the missing recipients in your YAML "
                            f"under the 'recipient' section:\n\n"
                            f"  recipient:\n"
                            + "".join(f"    - name: {n}\n      type: D2O  # or D2D\n" for n in missing_sorted)
                            + "\n"
                            f"Then reference them under your share:\n\n" + per_share_lines + "\n"
                            f"No shares were created or modified. All changes have been rolled back."
                        )
                        raise ValueError(error_msg)

            logger.success("All recipient references validated successfully")
        else:
            await tracker.update("Step 3/11: Skipping recipient validation (no shares)")

        # Step 4: Ensure delta_share catalogs/schemas exist and apply tags
        if has_shares:
            current_step = "Step 4/11: Ensuring delta_share catalogs, schemas, and tags"
            await tracker.update(current_step)
            from dbrx_api.jobs.dbrx_catalog import ensure_catalog_and_schema

            for share_config_item in config["share"]:
                delta_share_meta = share_config_item.get("delta_share") or {}
                ext_cat = delta_share_meta.get("ext_catalog_name", "")
                ext_sch = delta_share_meta.get("ext_schema_name", "")
                share_tags = delta_share_meta.get("tags") or share_config_item.get("tags") or []

                if ext_cat and ext_sch:
                    s_name = share_config_item.get("name", "?")
                    logger.info(f"Share '{s_name}': ensuring catalog '{ext_cat}' and schema '{ext_cat}.{ext_sch}'")
                    result = ensure_catalog_and_schema(
                        workspace_url=workspace_url,
                        catalog_name=ext_cat,
                        schema_name=ext_sch,
                    )
                    logger.info(f"Share '{s_name}': {result['message']}")

                    if share_tags:
                        logger.info(f"Share '{s_name}': applying tags {share_tags} to catalog/schema")
                        tag_result = apply_share_tags(
                            workspace_url=workspace_url,
                            catalog_name=ext_cat,
                            schema_name=ext_sch,
                            tags=share_tags,
                        )
                        cat_applied = tag_result.get("catalog_tags_applied", [])
                        sch_applied = tag_result.get("schema_tags_applied", [])
                        if cat_applied or sch_applied:
                            logger.info(
                                f"Share '{s_name}': tags applied — " f"catalog: {cat_applied}, schema: {sch_applied}"
                            )
                        else:
                            logger.info(f"Share '{s_name}': all tags already present")

            logger.success("Delta share catalog/schema validation and tag application complete")
        else:
            await tracker.update("Step 4/11: Skipping delta_share validation (no shares)")

        # Step 5: Create/update shares WITHOUT assets (Databricks only — no DB writes)
        # Assets are NOT attached here.  Shares are created with recipients only.
        # Target assets will be attached after pipeline refresh (Step 7).
        if has_shares:
            current_step = "Step 5/11: Creating/updating shares (without assets — pipeline-first)"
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
                pipeline_repo=pipeline_repo,
                job_repo=job_repo_preflight,
            )

            from dbrx_api.workflow.orchestrator.uc_target_guard import UcTargetDeleteRunContext

            job_repo_removal_uc = JobRepository(pool) if hasattr(pool, "acquire") else None
            uc_ctx_asset_removal: Optional[UcTargetDeleteRunContext] = None
            if pipeline_repo and job_repo_removal_uc:
                uc_ctx_asset_removal = UcTargetDeleteRunContext(
                    pipeline_repo=pipeline_repo,
                    job_repo=job_repo_removal_uc,
                    deleted_databricks_pipeline_ids=set(),
                    deleted_databricks_job_ids=set(),
                )

            # Step 5.5: Delete pipelines for removed assets (DB-first, Databricks fallback)
            for item in removed_assets_per_share:
                _resolved_targets = list(
                    set(item.get("removed_target_assets", [])) | set(item.get("target_assets", []))
                )
                _share_cfg_pipes: dict = {}
                for _sc in config.get("share", []):
                    if _sc.get("name") == item["share_name"]:
                        _share_cfg_pipes = _sc
                        break
                deleted_pipelines = await delete_pipelines_for_removed_assets(
                    workspace_url=workspace_url,
                    share_name=item["share_name"],
                    removed_assets=item["removed_assets"],
                    pipeline_repo=pipeline_repo,
                    ext_catalog_name=item.get("ext_catalog_name"),
                    ext_schema_name=item.get("ext_schema_name"),
                    target_assets=_resolved_targets or None,
                    yaml_pipelines=_share_cfg_pipes.get("pipelines") if _share_cfg_pipes else None,
                    uc_ctx=uc_ctx_asset_removal,
                )
                if deleted_pipelines:
                    created_resources.setdefault("deleted_pipelines", []).extend(deleted_pipelines)
                    logger.info(
                        f"Deleted {len(deleted_pipelines)} pipeline(s) for removed assets "
                        f"from share '{item['share_name']}': {deleted_pipelines}"
                    )

            # Step 5.5b: Delete jobs for removed assets (parity with UPDATE — was missing on NEW).
            for item in removed_assets_per_share:
                _resolved_targets_jobs = list(
                    set(item.get("removed_target_assets", [])) | set(item.get("target_assets", []))
                )
                _share_delete_all_new = False
                _share_cfg_matched_new: dict = {}
                for _sc in config.get("share", []):
                    if _sc.get("name") == item["share_name"]:
                        _share_cfg_matched_new = _sc
                        if _sc.get("delete_all", False):
                            _share_delete_all_new = True
                        break
                _delta_jobs_new = (_share_cfg_matched_new.get("delta_share") or {}) if _share_cfg_matched_new else {}
                _prefix_jobs_new = (_delta_jobs_new.get("prefix_assetname") or "").strip()
                try:
                    from uuid import UUID as _UUID

                    from dbrx_api.workflow.orchestrator.job_flow import delete_jobs_for_removed_assets
                    from dbrx_api.workflow.orchestrator.provisioning_update import _resolve_share_id_for_job_removal
                except ImportError:
                    pass
                else:
                    if job_repo_removal_uc:
                        _pack_uuid = share_pack_id if isinstance(share_pack_id, _UUID) else _UUID(str(share_pack_id))
                        _job_removal_share_id = await _resolve_share_id_for_job_removal(
                            share_repo,
                            _pack_uuid,
                            item["share_name"],
                            share_db_entries,
                        )
                        deleted_jobs_new = await delete_jobs_for_removed_assets(
                            workspace_url=workspace_url,
                            share_name=item["share_name"],
                            removed_assets=item["removed_assets"],
                            target_assets=_resolved_targets_jobs or None,
                            job_repo=job_repo_removal_uc,
                            delete_all=_share_delete_all_new,
                            share_id=_job_removal_share_id,
                            yaml_jobs=_share_cfg_matched_new.get("jobs") if _share_cfg_matched_new else None,
                            ext_catalog_name=str(item.get("ext_catalog_name") or ""),
                            ext_schema_name=str(item.get("ext_schema_name") or ""),
                            prefix_assetname=_prefix_jobs_new,
                            uc_ctx=uc_ctx_asset_removal,
                        )
                        if deleted_jobs_new:
                            created_resources.setdefault("deleted_jobs", []).extend(deleted_jobs_new)
                            logger.info(
                                f"Deleted {len(deleted_jobs_new)} job(s) for removed assets "
                                f"from share '{item['share_name']}': {deleted_jobs_new}"
                            )

            # Build a per-share set of resolved target assets that were removed.
            _removed_targets_by_share: dict[str, set[str]] = {}
            for _ritem in removed_assets_per_share:
                _rshare = _ritem["share_name"]
                _rtgts = set(_ritem.get("removed_target_assets", []))
                _rtgts |= set(_ritem.get("target_assets", []))
                if _rtgts:
                    _removed_targets_by_share.setdefault(_rshare, set()).update(_rtgts)

            # After pipeline deletions, sync share_db_entries with actual
            # Databricks share state so removed target assets are reflected.
            _affected_shares = {item["share_name"] for item in removed_assets_per_share}
            if _affected_shares:
                for sde in share_db_entries:
                    if sde.get("share_name") in _affected_shares:
                        try:
                            _actual = get_share_objects(
                                share_name=sde["share_name"],
                                dltshr_workspace_url=workspace_url,
                            )
                            sde["share_assets"] = all_share_asset_fqns(_actual)
                        except Exception as _re_err:
                            logger.warning(
                                f"Failed to re-read share objects for "
                                f"'{sde['share_name']}' after removal: {_re_err}"
                            )

            _scrub_removed_targets(share_db_entries, _removed_targets_by_share)

            # Persist shares to DB immediately after Databricks success.
            # Only track newly created share IDs for DB rollback.
            if share_db_entries:
                _created_share_names = {e["share_name"] for e in share_db_entries if e.get("action") == "created"}
                share_name_to_id = await persist_shares_to_db(
                    share_db_entries,
                    share_pack_id,
                    share_repo,
                    created_by,
                    removed_targets_by_share=_removed_targets_by_share,
                )
                for _sname, _sid in share_name_to_id.items():
                    if _sname in _created_share_names:
                        persisted_db_ids["share_ids"].append(_sid)
                logger.info(f"Persisted {len(share_name_to_id)} share(s) to DB after Step 5")
        else:
            logger.info("No shares in config - skipping share provisioning")
            await tracker.update("Step 5/11: Skipping shares (not in config)")

        # Step 6: Create/update pipelines and schedules in Databricks, then persist to DB
        if has_shares:
            current_step = "Step 6/11: Creating/updating DLT pipelines and schedules"
            await tracker.update(current_step)
            await ensure_pipelines(
                workspace_url=workspace_url,
                shares_config=config["share"],
                rollback_list=pipeline_rollback_list,
                db_entries=pipeline_db_entries,
                created_resources=created_resources,
                pipeline_repo=pipeline_repo,
                pipeline_compute_migration_warnings=pipeline_compute_migration_warnings,
            )

            # Persist pipelines to DB immediately after Databricks success.
            # Only track newly created pipeline IDs for DB rollback.
            if pipeline_db_entries:
                _created_pipe_names = {e["pipeline_name"] for e in pipeline_db_entries if e.get("action") == "created"}
                _pids = await persist_pipelines_to_db(
                    pipeline_db_entries,
                    share_pack_id,
                    share_name_to_id,
                    share_repo,
                    pipeline_repo,
                    created_by,
                    workspace_url=workspace_url,
                )
                for entry in pipeline_db_entries:
                    _pid = entry.get("pipeline_id")
                    if _pid and entry.get("pipeline_name") in _created_pipe_names:
                        persisted_db_ids["pipeline_ids"].append(_pid)
                logger.info(f"Persisted {len(_pids)} pipeline(s) to DB after Step 6")
            if share_name_to_id:
                await propagate_share_ids_to_pipelines(share_name_to_id, pipeline_repo, created_by)

            # Step 7: Refresh newly created pipelines and attach TARGET assets to shares.
            # - Newly created pipelines (action="created") are refreshed (full_refresh)
            #   so that the target table is materialised in Databricks.
            # - Already-existing pipelines skip refresh (target already exists).
            # - After refresh, the fully-qualified target table
            #   ({ext_catalog}.{ext_schema}.{target_asset}) is attached to the share.
            # - Failed refreshes are skipped (partial success); their targets are NOT attached.
            # NOTE: From this point onward, failures must NOT trigger rollback.
            past_refresh_point = True
            if pipeline_db_entries:
                current_step = "Step 7/11: Refreshing pipelines and attaching target assets to shares"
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

                # Re-persist shares to DB with updated share_assets after attach.
                # Only track newly created share IDs for DB rollback.
                if share_db_entries:
                    _scrub_removed_targets(share_db_entries, _removed_targets_by_share)
                    share_name_to_id = await persist_shares_to_db(
                        share_db_entries,
                        share_pack_id,
                        share_repo,
                        created_by,
                        removed_targets_by_share=_removed_targets_by_share,
                    )
                    _created_share_names_refresh = {
                        e["share_name"] for e in share_db_entries if e.get("action") == "created"
                    }
                    persisted_db_ids["share_ids"] = [
                        sid for sname, sid in share_name_to_id.items() if sname in _created_share_names_refresh
                    ]
                    logger.info("Updated share assets in DB after Step 7 (refresh + attach)")
        else:
            await tracker.update("Step 6/11: Skipping pipelines (no shares in config)")

        # Step 6b: Create Databricks jobs (no initial run yet)
        job_provisioning_warnings: list[str] = []
        has_jobs = has_shares and any(s.get("jobs") for s in config.get("share", []))
        job_db_entries: list[Dict[str, Any]] = []
        job_repo = None
        if has_jobs:
            current_step = "Step 6b/11: Creating Databricks jobs"
            await tracker.update(current_step)
            from dbrx_api.workflow.orchestrator.job_flow import ensure_jobs

            if hasattr(pool, "acquire"):
                from dbrx_api.workflow.db.repository_job import JobRepository

                job_repo = JobRepository(pool)

            job_warnings, job_errors = await ensure_jobs(
                workspace_url=workspace_url,
                shares_config=config["share"],
                rollback_list=pipeline_rollback_list,
                db_entries=job_db_entries,
                created_resources=created_resources,
                job_repo=job_repo,
                share_name_to_id=share_name_to_id or None,
            )
            job_provisioning_warnings = list(job_warnings)
            if job_errors:
                raise ValueError(f"Job provisioning failed:\n" + "\n".join(job_errors))

            # Persist jobs to DB immediately (like pipelines at Step 6)
            # Jobs get DB records with initial_run_status=PENDING
            if job_db_entries:
                from dbrx_api.workflow.orchestrator.db_persist import persist_jobs_to_db

                _jids = await persist_jobs_to_db(
                    job_db_entries,
                    share_pack_id,
                    share_name_to_id,
                    share_repo,
                    job_repo,
                    created_by,
                    workspace_url=workspace_url,
                )
                logger.info(f"Persisted {len(_jids)} job(s) to DB after Step 6b (initial_run_status=PENDING)")

        # Step 6c: Run initial jobs and poll in batches of 5
        # Like pipeline refresh (Step 7): trigger + poll + update DB per batch
        if has_jobs and job_db_entries:
            current_step = "Step 6c/11: Running initial jobs and polling (batches of 5)"
            await tracker.update(current_step)
            from dbrx_api.workflow.orchestrator.job_flow import run_and_poll_jobs

            run_warnings, failed_runs = await run_and_poll_jobs(
                workspace_url=workspace_url,
                job_db_entries=job_db_entries,
                job_repo=job_repo,
                rollback_list=pipeline_rollback_list,
            )
            job_provisioning_warnings.extend(run_warnings)
            if failed_runs:
                failed_names = [f["job_name"] for f in failed_runs]
                logger.warning(f"Job initial run failures: {failed_names}")

        # Step 6d: Attach job target assets to shares + re-persist shares to DB
        if has_jobs and job_db_entries:
            current_step = "Step 6d/11: Attaching job target assets to shares"
            await tracker.update(current_step)
            from dbrx_api.workflow.orchestrator.job_flow import attach_job_targets_to_shares

            job_attach_failures = await attach_job_targets_to_shares(
                workspace_url=workspace_url,
                job_db_entries=job_db_entries,
                share_db_entries=share_db_entries,
                share_rollback_list=share_rollback_list,
                job_repo=job_repo,
            )
            if job_attach_failures:
                _fail_names = [f["job_name"] for f in job_attach_failures]
                logger.warning(f"Job target attachment failures: {_fail_names}")
                job_provisioning_warnings.extend(
                    [f"Job '{f['job_name']}': {f['message']}" for f in job_attach_failures]
                )

            # Re-persist shares to DB with updated share_assets (includes job targets)
            if share_db_entries:
                _scrub_removed_targets(share_db_entries, _removed_targets_by_share)
                share_name_to_id = await persist_shares_to_db(
                    share_db_entries,
                    share_pack_id,
                    share_repo,
                    created_by,
                    removed_targets_by_share=_removed_targets_by_share,
                )
                logger.info("Updated share assets in DB after Step 6d (job target attach)")

        # Step 8: Apply deferred D2O token operations (rotation, expiry).
        # These run AFTER all other Databricks ops so that rollback of
        # recipients/shares/pipelines stays clean if those fail first.
        token_warnings: list[str] = []
        if deferred_token_ops:
            current_step = "Step 8/11: Applying D2O token operations (rotation/expiry)"
            await tracker.update(current_step)
            token_warnings = apply_deferred_token_operations(
                deferred_token_ops, workspace_url, activation_token_entries, recipient_db_entries
            )

        # Inject configurator_emails for D2O activation (metadata.configurator + DB project configurators)
        from dbrx_api.workflow.email.sharepack_notifier import resolve_d2o_configurator_emails

        _d2o_cfg_emails = await resolve_d2o_configurator_emails(pool, config.get("metadata") or {})
        logger.info(
            f"D2O email injection: resolved {len(_d2o_cfg_emails)} configurator email(s), "
            f"recipient_db_entries={len(recipient_db_entries)}, "
            f"activation_tokens={len(activation_token_entries)}"
        )
        if _d2o_cfg_emails and recipient_db_entries:
            for _re in recipient_db_entries:
                if not _re.get("configurator_emails"):
                    _re["configurator_emails"] = list(_d2o_cfg_emails)

        # Persist activation tokens to DB after token ops
        if activation_token_entries:
            current_step = "Step 9/11: Persisting activation tokens to database"
            await tracker.update(current_step)
            _tids, _email_warns = await persist_activation_tokens_to_db(
                activation_token_entries,
                recipient_db_entries,
                activation_token_repo,
                created_by,
                settings=settings,
            )
            persisted_db_ids["activation_token_ids"].extend(_tids)
            token_warnings.extend(_email_warns)
            logger.info(f"Persisted {len(_tids)} activation token(s) to DB after Step 8")
        else:
            await tracker.update("Step 9/11: No activation tokens to persist")

        # Step 10: Clean up orphaned pipelines (whose assets were removed from shares)
        # NOTE: Cleanup only makes sense for UPDATE strategy where assets might be removed.
        # For NEW strategy, everything is brand new - there can't be orphaned pipelines.
        logger.info("Skipping pipeline cleanup for NEW strategy (no assets removed)")
        await tracker.update("Step 10/11: Skipping pipeline cleanup (NEW strategy - not applicable)")

        # Step 11: Determine if any changes were made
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

        for entry in job_db_entries:
            action = entry.get("action", "")
            if action in ("created", "upgrade_new", "reuse"):
                total_created += 1
                all_unchanged = False
            elif action == "updated":
                total_updated += 1
                all_unchanged = False

        # Collect all warnings from provisioning steps
        job_warns = job_provisioning_warnings if has_jobs else []
        all_warnings = (
            list(recipient_warnings) + token_warnings + job_warns + list(pipeline_compute_migration_warnings)
        )

        # Build actionable warnings for any pipeline refresh/attachment failures
        num_refresh_failures = len(failed_refreshes)
        if num_refresh_failures:
            refresh_warnings = _build_refresh_failure_warnings(failed_refreshes)
            retry_msg = _build_retry_yaml_message(failed_refreshes, config)
            refresh_warnings.append(retry_msg)
            all_warnings.extend(refresh_warnings)
            logger.warning(
                f"Share pack {share_pack_id}: {num_refresh_failures} pipeline(s) failed "
                "refresh/attachment — completing with warnings"
            )
            logger.info(
                f"Created {len(created_resources['recipients'])} recipients, "
                f"{len(created_resources['shares'])} shares, "
                f"{len(created_resources['pipelines'])} pipelines, "
                f"{len(created_resources.get('jobs', []))} jobs"
            )

        # Mark as completed (with warnings if any)
        if all_unchanged:
            completion_message = "Already up to date with share pack data"
            logger.info(f"Share pack {share_pack_id} is already up to date - no changes needed")
            if all_warnings:
                await tracker.complete_with_warnings(completion_message, all_warnings)
            else:
                await tracker.complete(completion_message)
        else:
            completion_message = f"Completed ({total_created} created, {total_updated} updated)"
            logger.success(f"Share pack {share_pack_id} provisioned successfully")
            logger.info(
                f"Created {len(created_resources['recipients'])} recipients, "
                f"{len(created_resources['shares'])} shares, "
                f"{len(created_resources['pipelines'])} pipelines, "
                f"{len(created_resources.get('jobs', []))} jobs"
            )
            if all_warnings:
                await tracker.complete_with_warnings(completion_message, all_warnings)
            else:
                await tracker.complete(completion_message)

        # Send email notification (success or warnings)
        try:
            from dbrx_api.workflow.email.sharepack_notifier import notify_sharepack_result

            await notify_sharepack_result(
                pool,
                share_pack,
                "COMPLETED",
                "NEW",
                all_warnings,
                created_resources=created_resources,
                settings=settings,
            )
        except Exception as email_err:
            logger.warning(f"Failed to send share pack email: {email_err}")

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

            # Post-refresh: DB records were already persisted incrementally.
            # Best-effort: persist any remaining activation tokens not yet saved.
            try:
                if deferred_token_ops:
                    try:
                        apply_deferred_token_operations(
                            deferred_token_ops, workspace_url, activation_token_entries, recipient_db_entries
                        )
                    except Exception as tok_err:
                        logger.warning(f"Deferred token ops failed during post-refresh recovery: {tok_err}")

                if activation_token_entries and not persisted_db_ids["activation_token_ids"]:
                    _tids, _email_warns = await persist_activation_tokens_to_db(
                        activation_token_entries,
                        recipient_db_entries,
                        activation_token_repo,
                        created_by,
                        settings=settings,
                    )
                    persisted_db_ids["activation_token_ids"].extend(_tids)
                    token_warnings.extend(_email_warns)
                logger.info("Post-refresh recovery: incremental DB state is consistent.")
            except Exception as db_err:
                logger.error(f"Post-refresh recovery persist failed: {db_err}", exc_info=True)

            retry_msg = _build_retry_yaml_message(failed_refreshes, config)
            error_detail = (
                f"Provisioning partially completed for {share_pack_id}.\n"
                f"Failure at: {current_step}\n"
                f"Error: {e}\n\n"
                f"{retry_msg}"
            )
            await tracker.fail(error_detail, current_step or "Post-refresh failure")
            try:
                from dbrx_api.workflow.email.sharepack_notifier import notify_sharepack_result

                await notify_sharepack_result(
                    pool,
                    share_pack,
                    "FAILED",
                    "NEW",
                    all_warnings,
                    error_message=str(e),
                    created_resources=created_resources,
                    settings=settings,
                )
            except Exception as notify_err:
                logger.warning(
                    "Failed to send share pack failure email (post-refresh): {}",
                    notify_err,
                    exc_info=True,
                )
            raise

        # ── PRE-REFRESH FAILURE: Full rollback (Databricks + DB) ─────────
        await tracker.fail(str(e), current_step or "Provisioning failed")
        try:
            from dbrx_api.workflow.email.sharepack_notifier import notify_sharepack_result

            await notify_sharepack_result(
                pool,
                share_pack,
                "FAILED",
                "NEW",
                [],
                error_message=str(e),
                settings=settings,
            )
        except Exception as notify_err:
            logger.warning(
                "Failed to send share pack failure email (pre-refresh): {}",
                notify_err,
                exc_info=True,
            )
        logger.error(f"Provisioning failed for {share_pack_id}: {e}", exc_info=True)
        logger.warning(f"Resources created before failure: {created_resources}")

        # Rollback DB records that were already persisted (soft-delete in reverse order)
        _has_db_rollback = any(persisted_db_ids[k] for k in persisted_db_ids)
        if _has_db_rollback:
            logger.info("Rolling back persisted DB records (soft-delete)...")
            for pid in persisted_db_ids["pipeline_ids"]:
                try:
                    await pipeline_repo.soft_delete(pid, "orchestrator", "Rollback: provisioning failed")
                    logger.info(f"DB rollback: soft-deleted pipeline {pid}")
                except Exception as db_rb_err:
                    logger.warning(f"DB rollback failed for pipeline {pid}: {db_rb_err}")
            for sid in persisted_db_ids["share_ids"]:
                try:
                    await share_repo.soft_delete(sid, "orchestrator", "Rollback: provisioning failed")
                    logger.info(f"DB rollback: soft-deleted share {sid}")
                except Exception as db_rb_err:
                    logger.warning(f"DB rollback failed for share {sid}: {db_rb_err}")
            for rid in persisted_db_ids["recipient_ids"]:
                try:
                    await recipient_repo.soft_delete(rid, "orchestrator", "Rollback: provisioning failed")
                    logger.info(f"DB rollback: soft-deleted recipient {rid}")
                except Exception as db_rb_err:
                    logger.warning(f"DB rollback failed for recipient {rid}: {db_rb_err}")
            for tid in persisted_db_ids["activation_token_ids"]:
                try:
                    await activation_token_repo.soft_delete(tid, "orchestrator", "Rollback: provisioning failed")
                    logger.info(f"DB rollback: soft-deleted activation token {tid}")
                except Exception as db_rb_err:
                    logger.warning(f"DB rollback failed for activation token {tid}: {db_rb_err}")
            logger.info("DB rollback complete.")

        # Rollback Databricks resources
        has_rollback = bool(pipeline_rollback_list or share_rollback_list or recipient_rollback_list)
        if has_rollback:
            logger.info(
                f"Starting rollback: {len(pipeline_rollback_list)} pipeline(s), "
                f"{len(share_rollback_list)} share(s), "
                f"{len(recipient_rollback_list)} recipient(s). "
                "This may take a minute — Databricks API calls are in progress..."
            )

        if pipeline_rollback_list:
            # Separate job rollback items (dicts with type="job") from pipeline rollback items (tuples)
            job_rollback_items = [i for i in pipeline_rollback_list if isinstance(i, dict) and i.get("type") == "job"]
            pipeline_only_rollback = [
                i for i in pipeline_rollback_list if not (isinstance(i, dict) and i.get("type") == "job")
            ]

            if pipeline_only_rollback:
                logger.info("Rolling back pipeline changes in Databricks...")
                try:
                    await asyncio.wait_for(
                        asyncio.to_thread(_rollback_pipelines, pipeline_only_rollback, workspace_url),
                        timeout=120,
                    )
                    logger.info("Pipeline rollback complete.")
                except asyncio.TimeoutError:
                    logger.error(
                        "Pipeline rollback timed out after 120s — some pipeline changes may not have been reverted."
                    )
                except Exception as rb_err:
                    logger.error(f"Pipeline rollback failed: {rb_err}", exc_info=True)

            if job_rollback_items:
                logger.info(f"Rolling back {len(job_rollback_items)} job(s) in Databricks...")
                for item in reversed(job_rollback_items):
                    try:
                        from dbrx_api.workflow.orchestrator.job_flow import _delete_databricks_job

                        _delete_databricks_job(workspace_url, item["databricks_job_id"])
                        logger.info(f"Rolled back job '{item.get('job_name', '?')}'")
                    except Exception as job_rb_err:
                        logger.error(f"Job rollback failed for '{item.get('job_name', '?')}': {job_rb_err}")
                logger.info("Job rollback complete.")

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
