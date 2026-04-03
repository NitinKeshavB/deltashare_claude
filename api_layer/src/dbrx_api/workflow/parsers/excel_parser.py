"""
Excel Parser

Parses Excel files into SharePackConfig models.
Expected sheets: Metadata, Recipients, Shares, Pipelines
"""

from io import BytesIO
from typing import BinaryIO
from typing import Union

from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)

try:
    import openpyxl

    OPENPYXL_AVAILABLE = True
except ImportError:
    OPENPYXL_AVAILABLE = False
    logger.warning("openpyxl not installed - Excel parsing will not work")

from dbrx_api.workflow.models.share_pack import SharePackConfig


def parse_excel(file_content: Union[bytes, BinaryIO]) -> SharePackConfig:
    """
    Parse Excel file into SharePackConfig.

    Expected sheets:
    - Metadata: key-value pairs (A=key, B=value)
    - Recipients: columns = name, type, recipient, recipient_databricks_org, recipient_ips, token_expiry, token_expiry_unit, token_rotation
    - Shares: columns = share_name, asset, recipient, ext_catalog_name, ext_schema_name, prefix_assetname, share_tags
    - Pipelines: columns = share_name, name_prefix, asset_name, schedule_type, cron, timezone, notification, tags, serverless, scd_type, key_columns

    Args:
        file_content: Excel file content as bytes or file-like object

    Returns:
        SharePackConfig instance

    Raises:
        ValueError: If required sheets are missing or data is invalid
        pydantic.ValidationError: If data doesn't match SharePackConfig schema
    """
    if not OPENPYXL_AVAILABLE:
        raise RuntimeError("openpyxl not installed - cannot parse Excel files")

    # Load workbook
    if isinstance(file_content, bytes):
        wb = openpyxl.load_workbook(BytesIO(file_content))
    else:
        wb = openpyxl.load_workbook(file_content)

    # Parse Metadata sheet
    metadata_dict = _parse_metadata_sheet(wb)

    # Parse Recipients sheet (optional when shares-only)
    if "Recipients" in wb.sheetnames:
        recipients = _parse_recipients_sheet(wb)
    else:
        recipients = []

    # Parse Shares sheet (optional when recipients-only)
    if "Shares" in wb.sheetnames:
        shares = _parse_shares_sheet(wb)
    else:
        shares = []

    # Parse Pipelines sheet (optional)
    pipelines_by_share = _parse_pipelines_sheet(wb)

    # Parse Jobs sheet (optional)
    jobs_by_share = _parse_jobs_sheet(wb)

    # Attach pipelines and jobs to shares
    for share in shares:
        share_name = share["name"]
        if share_name in pipelines_by_share:
            share["pipelines"] = pipelines_by_share[share_name]
        else:
            share["pipelines"] = []
        if share_name in jobs_by_share:
            share["jobs"] = jobs_by_share[share_name]
        else:
            share["jobs"] = []

    # Construct final dict
    config_dict = {
        "metadata": metadata_dict,
        "recipient": recipients,
        "share": shares,
    }

    # Normalize name-only config when strategy is DELETE
    from dbrx_api.workflow.parsers.parser_factory import normalize_config_for_delete

    config_dict = normalize_config_for_delete(config_dict)

    if not recipients and not shares:
        raise ValueError(
            "Excel must contain at least one of: Recipients sheet or Shares sheet. "
            "You can pass recipients alone, shares alone, or schedules alone."
        )

    # Validate and convert to SharePackConfig
    try:
        config = SharePackConfig(**config_dict)
        logger.debug(f"Successfully parsed Excel: {len(config.recipient)} recipients, {len(config.share)} shares")
        return config
    except Exception as e:
        logger.error(f"SharePackConfig validation error: {e}")
        raise


def _parse_metadata_sheet(wb) -> dict:
    """Parse Metadata sheet (key-value pairs)."""
    if "Metadata" not in wb.sheetnames:
        raise ValueError("Missing required sheet: Metadata")

    sheet = wb["Metadata"]
    metadata = {}

    for row in sheet.iter_rows(min_row=2, values_only=True):  # Skip header
        if row[0] is None:  # Skip empty rows
            continue
        key = str(row[0]).strip()
        value = row[1] if row[1] is not None else ""
        metadata[key] = value

    return metadata


def _parse_recipients_sheet(wb) -> list:
    """Parse Recipients sheet. Call only when 'Recipients' sheet is present."""
    sheet = wb["Recipients"]
    headers = [cell.value for cell in sheet[1]]  # First row is header

    recipients = []
    for row in sheet.iter_rows(min_row=2, values_only=True):
        if row[0] is None:  # Skip empty rows
            continue

        recipient_dict = {}
        for i, header in enumerate(headers):
            if header is None:
                continue
            value = row[i] if i < len(row) else None

            # Convert column names to model field names
            header_clean = header.strip().lower().replace(" ", "_")

            # Handle recipient_ips (comma-separated string → list)
            if header_clean == "recipient_ips":
                if value and isinstance(value, str) and value.strip():
                    recipient_dict[header_clean] = [ip.strip() for ip in value.split(",") if ip.strip()]
                else:
                    recipient_dict[header_clean] = []
            elif header_clean == "token_expiry":
                if value is not None and value != "":
                    recipient_dict[header_clean] = int(value)
                else:
                    recipient_dict[header_clean] = None
            elif header_clean == "token_expiry_unit":
                if value is not None and str(value).strip():
                    recipient_dict[header_clean] = str(value).strip().lower()
                else:
                    recipient_dict[header_clean] = None
            elif header_clean == "token_rotation":
                if value is None or value == "":
                    recipient_dict[header_clean] = None
                elif isinstance(value, str):
                    recipient_dict[header_clean] = value.lower() in ("true", "yes", "1")
                else:
                    recipient_dict[header_clean] = bool(value)
            else:
                recipient_dict[header_clean] = value if value is not None else ""

        recipients.append(recipient_dict)

    return recipients


def _parse_shares_sheet(wb) -> list:
    """Parse Shares sheet (grouped by share_name). Call only when 'Shares' sheet is present."""
    sheet = wb["Shares"]
    headers = [cell.value for cell in sheet[1]]

    # Group rows by share_name
    shares_dict = {}  # share_name → list of rows

    for row in sheet.iter_rows(min_row=2, values_only=True):
        if row[0] is None:  # Skip empty rows
            continue

        row_dict = {}
        for i, header in enumerate(headers):
            if header is None:
                continue
            value = row[i] if i < len(row) else None
            header_clean = header.strip().lower().replace(" ", "_")
            row_dict[header_clean] = value if value is not None else ""

        share_name = row_dict.get("share_name")
        if not share_name:
            continue

        if share_name not in shares_dict:
            shares_dict[share_name] = []
        shares_dict[share_name].append(row_dict)

    # Convert to share config format
    shares = []
    for share_name, rows in shares_dict.items():
        # Collect unique assets and recipients
        assets = []
        recipients = []

        # Get delta_share config from first row
        first_row = rows[0]
        delta_share = {
            "ext_catalog_name": first_row.get("ext_catalog_name", ""),
            "ext_schema_name": first_row.get("ext_schema_name", ""),
            "prefix_assetname": first_row.get("prefix_assetname", ""),
            "tags": [tag.strip() for tag in first_row.get("share_tags", "").split(",") if tag.strip()],
        }

        # Collect assets and recipients from all rows
        for row in rows:
            asset = row.get("asset")
            if asset and asset not in assets:
                assets.append(asset)

            recipient = row.get("recipient")
            if recipient and recipient not in recipients:
                recipients.append(recipient)

        shares.append(
            {
                "name": share_name,
                "share_assets": assets,
                "recipients": recipients,
                "delta_share": delta_share,
                "pipelines": [],  # Will be populated from Pipelines sheet
            }
        )

    return shares


def _parse_pipelines_sheet(wb) -> dict:
    """Parse Pipelines sheet (grouped by share_name)."""
    if "Pipelines" not in wb.sheetnames:
        logger.debug("Pipelines sheet not found - shares will have no pipelines")
        return {}

    sheet = wb["Pipelines"]
    headers = [cell.value for cell in sheet[1]]

    # Group by share_name
    pipelines_dict = {}  # share_name → list of pipeline configs

    for row in sheet.iter_rows(min_row=2, values_only=True):
        if row[0] is None:  # Skip empty rows
            continue

        row_dict = {}
        for i, header in enumerate(headers):
            if header is None:
                continue
            value = row[i] if i < len(row) else None
            header_clean = header.strip().lower().replace(" ", "_")
            row_dict[header_clean] = value if value is not None else ""

        share_name = row_dict.get("share_name")
        if not share_name:
            continue

        # Build pipeline config
        # source_asset: required for validation (share_assets must have matching pipeline)
        asset_name = row_dict.get("asset_name", "")
        source_asset = str(row_dict.get("source_asset", "")).strip() or (str(asset_name).strip() if asset_name else "")
        schedule_type = row_dict.get("schedule_type", "CRON").upper()

        if schedule_type == "CONTINUOUS":
            schedule_value = "continuous"
        else:
            schedule_value = {
                "cron": row_dict.get("cron", "0 0 * * *"),
                "timezone": row_dict.get("timezone", "UTC"),
            }

        schedule_key = source_asset or asset_name or "default"
        pipeline = {
            "name_prefix": row_dict.get("name_prefix", "pipeline"),
            "source_asset": source_asset or asset_name,
            "schedule": {schedule_key: schedule_value},
            "notification": [n.strip() for n in row_dict.get("notification", "").split(",") if n.strip()],
            "tags": dict(item.split(":") for item in row_dict.get("tags", "").split(",") if ":" in item),
            "serverless": row_dict.get("serverless", "false").lower() in ("true", "yes", "1"),
            "scd_type": row_dict.get("scd_type", "2"),
            "key_columns": row_dict.get("key_columns", ""),
        }

        if share_name not in pipelines_dict:
            pipelines_dict[share_name] = []
        pipelines_dict[share_name].append(pipeline)

    return pipelines_dict


def _parse_jobs_sheet(wb) -> dict:
    """Parse Jobs sheet (grouped by share_name).

    Expected columns: share_name, job_name_prefix, source_asset, target_asset,
    scd_type (or load_strategy), key_columns, watermark_column, schedule_cron, schedule_timezone,
    notification, notification_type, tags, serverless, cluster_config,
    ext_catalog_name, ext_schema_name, reuse
    """
    if "Jobs" not in wb.sheetnames:
        logger.debug("Jobs sheet not found - shares will have no jobs")
        return {}

    sheet = wb["Jobs"]
    headers = [cell.value for cell in sheet[1]]

    jobs_dict = {}  # share_name -> list of job configs

    for row in sheet.iter_rows(min_row=2, values_only=True):
        if row[0] is None:
            continue

        row_dict = {}
        for i, header in enumerate(headers):
            if header is None:
                continue
            value = row[i] if i < len(row) else None
            header_clean = header.strip().lower().replace(" ", "_")
            row_dict[header_clean] = value if value is not None else ""

        share_name = row_dict.get("share_name")
        if not share_name:
            continue

        # Build schedule
        cron = str(row_dict.get("schedule_cron", "")).strip()
        tz = str(row_dict.get("schedule_timezone", "UTC")).strip() or "UTC"
        schedule = {"cron": cron, "timezone": tz} if cron else None

        # Build job config
        job = {
            "job_name_prefix": row_dict.get("job_name_prefix", "job"),
            "source_asset": str(row_dict.get("source_asset", "")).strip(),
            "scd_type": str(row_dict.get("scd_type") or row_dict.get("load_strategy") or "").strip().lower() or None,
            "key_columns": str(row_dict.get("key_columns", "")).strip() or None,
            "watermark_column": str(row_dict.get("watermark_column", "")).strip() or None,
            "schedule": schedule,
            "notification": [n.strip() for n in str(row_dict.get("notification", "")).split(",") if n.strip()],
            "notification_type": [
                t.strip() for t in str(row_dict.get("notification_type", "failure,success")).split(",") if t.strip()
            ],
            "tags": dict(item.split(":") for item in str(row_dict.get("tags", "")).split(",") if ":" in item),
            "serverless": str(row_dict.get("serverless", "true")).strip().lower() in ("true", "yes", "1"),
            "reuse": str(row_dict.get("reuse", "false")).strip().lower() in ("true", "yes", "1"),
        }

        # Optional overrides
        target_asset = str(row_dict.get("target_asset", "")).strip()
        if target_asset:
            job["target_asset"] = target_asset
        ext_cat = str(row_dict.get("ext_catalog_name", "")).strip()
        if ext_cat:
            job["ext_catalog_name"] = ext_cat
        ext_sch = str(row_dict.get("ext_schema_name", "")).strip()
        if ext_sch:
            job["ext_schema_name"] = ext_sch

        if share_name not in jobs_dict:
            jobs_dict[share_name] = []
        jobs_dict[share_name].append(job)

    return jobs_dict
