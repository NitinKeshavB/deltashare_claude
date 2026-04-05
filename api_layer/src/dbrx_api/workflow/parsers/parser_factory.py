"""
Parser Factory

Auto-detects file format and dispatches to appropriate parser.
"""

from typing import Any
from typing import BinaryIO
from typing import Dict
from typing import List
from typing import Union

from dbrx_api.monitoring.structured_log import get_module_logger
from dbrx_api.workflow.models.share_pack import SharePackConfig

logger = get_module_logger(__name__)

# Placeholder values used when strategy is DELETE (name-only config)
_DELETE_PLACEHOLDER_EMAIL = "delete-placeholder@internal.local"
_DELETE_PLACEHOLDER_ASSET = "_placeholder._placeholder"
_DELETE_PLACEHOLDER_CATALOG = "_placeholder"
_DELETE_PLACEHOLDER_SCHEMA = "_placeholder"


def normalize_config_for_delete(data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Normalize name-only DELETE config into full SharePackConfig shape.

    Accepts:
    - recipient: list of names (strings) or list of {name}
    - share: list of names (strings) or list of {name, pipelines?: [name_prefix or {name_prefix}]}

    Returns dict suitable for SharePackConfig(**...) with placeholder values
    for required fields.
    """
    metadata = data.get("metadata") or {}
    strategy = str(metadata.get("strategy", "")).upper()
    if strategy != "DELETE":
        return data

    # Normalize recipient to list of full objects
    raw_recipient = data.get("recipient") or []
    recipient_list: List[Dict[str, Any]] = []
    for item in raw_recipient:
        if isinstance(item, str) and item.strip():
            recipient_list.append(
                {
                    "name": item.strip(),
                    "type": "D2O",
                    "recipient": _DELETE_PLACEHOLDER_EMAIL,
                    "recipient_databricks_org": "",
                }
            )
        elif isinstance(item, dict) and item.get("name"):
            recipient_list.append(
                {
                    "name": str(item["name"]).strip(),
                    "type": item.get("type", "D2O"),
                    "recipient": item.get("recipient") or _DELETE_PLACEHOLDER_EMAIL,
                    "recipient_databricks_org": item.get("recipient_databricks_org", ""),
                }
            )

    # Normalize share to list of full objects
    raw_share = data.get("share") or []
    share_list: List[Dict[str, Any]] = []
    for item in raw_share:
        if isinstance(item, str) and item.strip():
            share_list.append(
                {
                    "name": item.strip(),
                    "share_assets": [_DELETE_PLACEHOLDER_ASSET],
                    "recipients": [_DELETE_PLACEHOLDER_ASSET],
                    "delta_share": {
                        "ext_catalog_name": _DELETE_PLACEHOLDER_CATALOG,
                        "ext_schema_name": _DELETE_PLACEHOLDER_SCHEMA,
                        "tags": [],
                    },
                    "pipelines": [],
                }
            )
        elif isinstance(item, dict) and item.get("name"):
            pipelines_raw = item.get("pipelines") or []
            pipelines_list = []
            # Placeholder fields required by PipelineConfig when strategy is DELETE
            _placeholder_schedule = {"cron": "0 0 0 1 1 ?", "timezone": "UTC"}
            _placeholder_source_asset = "_placeholder.placeholder.placeholder"
            for p in pipelines_raw:
                if isinstance(p, str) and p.strip():
                    pipelines_list.append(
                        {
                            "name_prefix": p.strip(),
                            "schedule": _placeholder_schedule,
                            "source_asset": _placeholder_source_asset,
                            "scd_type": "1",
                            "key_columns": "",
                        }
                    )
                elif isinstance(p, dict) and (p.get("name_prefix") or p.get("name")):
                    pipelines_list.append(
                        {
                            "name_prefix": str(p.get("name_prefix") or p.get("name")).strip(),
                            "schedule": p.get("schedule", _placeholder_schedule),
                            "source_asset": p.get("source_asset", _placeholder_source_asset),
                            "scd_type": p.get("scd_type", "1"),
                            "key_columns": p.get("key_columns", ""),
                        }
                    )
            # Normalize jobs section for DELETE (same pattern as pipelines)
            jobs_raw = item.get("jobs") or []
            jobs_list = []
            for j in jobs_raw:
                if isinstance(j, str) and j.strip():
                    jobs_list.append(
                        {
                            "job_name_prefix": j.strip(),
                            "source_asset": _placeholder_source_asset,
                            "load_strategy": "full_refresh",
                            "reuse": False,
                        }
                    )
                elif isinstance(j, dict) and (j.get("job_name_prefix") or j.get("name")):
                    jobs_list.append(
                        {
                            "job_name_prefix": str(j.get("job_name_prefix") or j.get("name")).strip(),
                            "source_asset": j.get("source_asset", _placeholder_source_asset),
                            "load_strategy": j.get("load_strategy", "full_refresh"),
                            "reuse": False,
                        }
                    )

            share_list.append(
                {
                    "name": str(item["name"]).strip(),
                    "share_assets": [_DELETE_PLACEHOLDER_ASSET],
                    "recipients": [_DELETE_PLACEHOLDER_ASSET],
                    "delta_share": {
                        "ext_catalog_name": _DELETE_PLACEHOLDER_CATALOG,
                        "ext_schema_name": _DELETE_PLACEHOLDER_SCHEMA,
                        "tags": [],
                    },
                    "pipelines": pipelines_list,
                    "jobs": jobs_list,
                }
            )

    out = dict(data)
    out["recipient"] = recipient_list
    out["share"] = share_list
    return out


async def parse_sharepack_file(
    file_content: Union[str, bytes, BinaryIO],
    filename: str,
) -> SharePackConfig:
    """
    Auto-detect format and parse share pack file.

    Supports:
    - YAML (.yaml, .yml)
    - Excel (.xlsx, .xls)

    Args:
        file_content: File content (str for YAML, bytes/BinaryIO for Excel)
        filename: Original filename for format detection

    Returns:
        SharePackConfig instance

    Raises:
        ValueError: If file format is unsupported
        pydantic.ValidationError: If file structure is invalid
    """
    # Detect format from filename extension
    ext = filename.lower().split(".")[-1]

    logger.debug(f"Parsing share pack file: {filename} (detected format: {ext})")

    if ext in ("yaml", "yml"):
        from dbrx_api.workflow.parsers.yaml_parser import parse_yaml

        config = parse_yaml(file_content)
    elif ext in ("xlsx", "xls"):
        from dbrx_api.workflow.parsers.excel_parser import parse_excel

        config = parse_excel(file_content)
    else:
        raise ValueError(f"Unsupported file format: .{ext} (supported: .yaml, .yml, .xlsx, .xls)")

    # Run same strict validation as provisioning (metadata + sharepack config)
    await _validate_parsed_config(config)
    return config


async def _validate_parsed_config(config: SharePackConfig) -> None:
    """
    Run provisioning-time validation on parsed config so YAML and Excel fail consistently.

    Raises:
        ValueError: If metadata or sharepack config validation fails
    """
    try:
        config_dict = config.model_dump()
    except AttributeError:
        config_dict = config.dict()

    from dbrx_api.workflow.orchestrator.provisioning import validate_metadata
    from dbrx_api.workflow.orchestrator.provisioning import validate_sharepack_config
    from dbrx_api.workflow.pipeline_continuous import normalize_sharepack_config_pipelines

    await validate_metadata(config_dict["metadata"])

    # DELETE strategy uses name-only config with placeholder values — skip NEW/UPDATE validation
    # (the pipeline-vs-assets consistency checks do not apply to teardown configs)
    strategy = str(config_dict.get("metadata", {}).get("strategy", "NEW")).upper()
    if strategy != "DELETE":
        normalize_sharepack_config_pipelines(config_dict)
        validate_sharepack_config(config_dict)


async def expand_schema_jobs_at_upload(
    config: SharePackConfig,
    workspace_url: str,
) -> List[str]:
    """
    Expand 2-tier schema source_assets in job configs to concrete 3-tier objects.

    Called at upload/validation time for early error detection:
    - Validates the schema exists and is accessible
    - Enumerates objects for naming collision checks
    - Stores expanded objects on the config for cross-mechanism overlap detection

    This is a VALIDATION-ONLY expansion. The authoritative expansion happens
    at provisioning time in job_flow.py (hybrid approach for drift safety).

    Args:
        config: Parsed SharePackConfig
        workspace_url: Databricks workspace URL from YAML metadata

    Returns:
        List of warning messages (empty if all OK)

    Raises:
        ValueError: If schema does not exist or is empty
    """
    from datetime import datetime
    from datetime import timezone

    warnings: List[str] = []

    # Check if any share has jobs with 2-tier source_assets
    has_schema_jobs = False
    for share in config.share:
        for job in share.jobs:
            if job.source_asset and len(job.source_asset.split(".")) == 2 and not job.reuse:
                has_schema_jobs = True
                break
        if has_schema_jobs:
            break

    if not has_schema_jobs:
        return warnings

    # Lazy import to avoid circular deps and only load when needed
    try:
        from databricks.sdk import WorkspaceClient
        from dbrx_api.dbrx_auth.token_gen import get_auth_token

        session_token = get_auth_token(datetime.now(timezone.utc))[0]
        w_client = WorkspaceClient(host=workspace_url, token=session_token)
    except ImportError:
        warnings.append(
            "Databricks SDK not available — schema expansion skipped at upload. "
            "Will be performed at provisioning time."
        )
        return warnings
    except Exception as e:
        warnings.append(
            f"Could not connect to workspace for schema expansion: {e}. " "Will be performed at provisioning time."
        )
        return warnings

    for share in config.share:
        # Collect pipeline source_assets for overlap detection
        pipeline_assets = {p.source_asset.lower() for p in share.pipelines if p.source_asset}

        for job in share.jobs:
            if job.reuse or not job.source_asset:
                continue

            parts = job.source_asset.split(".")
            if len(parts) != 2:
                continue  # 3-tier, no expansion needed

            catalog_name, schema_name = parts[0], parts[1]

            try:
                tables = list(w_client.tables.list(catalog_name=catalog_name, schema_name=schema_name))
            except Exception as e:
                raise ValueError(
                    f"Job '{job.job_name_prefix}': Cannot list objects in schema "
                    f"'{job.source_asset}': {e}. "
                    f"Verify the schema exists and is accessible in workspace {workspace_url}."
                )

            if not tables:
                raise ValueError(
                    f"Job '{job.job_name_prefix}': Schema '{job.source_asset}' is empty "
                    f"(no tables or views found). Nothing to create jobs for."
                )

            expanded_names = []
            for t in tables:
                if t.full_name:
                    expanded_names.append(t.full_name)

            logger.info(
                f"Job '{job.job_name_prefix}': Schema '{job.source_asset}' expanded to "
                f"{len(expanded_names)} object(s) at upload validation"
            )

            # Auto-skip objects already covered by a pipeline in this share
            _skipped_pipeline = [n for n in expanded_names if n.lower() in pipeline_assets]
            if _skipped_pipeline:
                expanded_names = [n for n in expanded_names if n.lower() not in pipeline_assets]
                _msg = (
                    f"Job '{job.job_name_prefix}': auto-skipped {len(_skipped_pipeline)} object(s) "
                    f"in schema '{job.source_asset}' already covered by pipeline: {_skipped_pipeline}"
                )
                logger.info(_msg)
                warnings.append(_msg)

            if not expanded_names:
                raise ValueError(
                    f"Job '{job.job_name_prefix}': all objects in schema '{job.source_asset}' "
                    f"are already covered by pipelines in share '{share.name}'. "
                    f"No objects left to create jobs for."
                )

            # Store expanded objects on the job config for downstream collision detection
            # This is a transient attribute, not persisted
            object.__setattr__(job, "_expanded_objects", expanded_names)

    return warnings


def validate_sharepack_config(config: SharePackConfig) -> list[str]:
    """
    Perform additional validation on SharePackConfig beyond Pydantic.

    Args:
        config: SharePackConfig instance

    Returns:
        List of validation warning messages (empty if all OK)
    """
    warnings = []

    # Check for empty share assets
    for share in config.share:
        if not share.share_assets:
            warnings.append(f"Share '{share.name}' has no assets")

    # Check for empty pipelines
    for share in config.share:
        if not share.pipelines:
            warnings.append(f"Share '{share.name}' has no pipelines configured")

    # Check for missing recipient contact emails
    for recipient in config.recipient:
        if not recipient.recipient or "@" not in recipient.recipient:
            warnings.append(f"Recipient '{recipient.name}' has invalid contact email")

    # Check for D2D recipients without org ID
    for recipient in config.recipient:
        if recipient.type == "D2D" and not recipient.recipient_databricks_org:
            warnings.append(f"D2D recipient '{recipient.name}' missing recipient_databricks_org")

    # Check for D2O recipients without IP list (warning only)
    for recipient in config.recipient:
        if recipient.type == "D2O" and not recipient.recipient_ips:
            warnings.append(f"D2O recipient '{recipient.name}' has no IP access list (will allow all IPs)")

    return warnings
