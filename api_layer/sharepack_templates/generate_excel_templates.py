"""
Generate sample Excel share pack templates for NEW, UPDATE, and DELETE strategies.

Run: python generate_excel_templates.py
Produces:
  - sample_sharepack_new.xlsx
  - sample_sharepack_update.xlsx
  - sample_sharepack_delete.xlsx

Column names align with the Excel parser in dbrx_api/workflow/parsers/excel_parser.py.
"""

import os

import openpyxl
from openpyxl.styles import Alignment
from openpyxl.styles import Border
from openpyxl.styles import Font
from openpyxl.styles import PatternFill
from openpyxl.styles import Side
from openpyxl.utils import get_column_letter

# ── Styles ──────────────────────────────────────────────────────────────────

HEADER_FONT = Font(name="Calibri", bold=True, size=11, color="FFFFFF")
HEADER_FILL = PatternFill(start_color="2F5496", end_color="2F5496", fill_type="solid")
HEADER_ALIGNMENT = Alignment(horizontal="center", vertical="center", wrap_text=True)
CELL_ALIGNMENT = Alignment(vertical="top", wrap_text=True)
THIN_BORDER = Border(
    left=Side(style="thin"),
    right=Side(style="thin"),
    top=Side(style="thin"),
    bottom=Side(style="thin"),
)

# Metadata sheet uses key-value layout (column A = key, column B = value)
META_KEY_FILL = PatternFill(start_color="D6E4F0", end_color="D6E4F0", fill_type="solid")
META_KEY_FONT = Font(name="Calibri", bold=True, size=11)


def _style_header(ws, num_cols):
    """Apply header styling to the first row."""
    for col_idx in range(1, num_cols + 1):
        cell = ws.cell(row=1, column=col_idx)
        cell.font = HEADER_FONT
        cell.fill = HEADER_FILL
        cell.alignment = HEADER_ALIGNMENT
        cell.border = THIN_BORDER


def _style_data(ws, num_rows, num_cols, start_row=2):
    """Apply data cell styling."""
    for row_idx in range(start_row, num_rows + 1):
        for col_idx in range(1, num_cols + 1):
            cell = ws.cell(row=row_idx, column=col_idx)
            cell.alignment = CELL_ALIGNMENT
            cell.border = THIN_BORDER


def _auto_width(ws, num_cols, min_width=12, max_width=45):
    """Auto-fit column widths based on content."""
    for col_idx in range(1, num_cols + 1):
        col_letter = get_column_letter(col_idx)
        max_len = 0
        for row in ws.iter_rows(min_col=col_idx, max_col=col_idx, values_only=False):
            for cell in row:
                if cell.value:
                    max_len = max(max_len, len(str(cell.value)))
        ws.column_dimensions[col_letter].width = min(max(max_len + 2, min_width), max_width)


def _write_sheet(ws, headers, rows):
    """Write headers + data rows to a worksheet and apply styling."""
    ws.append(headers)
    for row in rows:
        ws.append(row)
    _style_header(ws, len(headers))
    _style_data(ws, len(rows) + 1, len(headers))
    _auto_width(ws, len(headers))


def _write_metadata_sheet(ws, kv_pairs):
    """
    Write metadata as key-value pairs (row 1 = header, row 2+ = key/value).

    The Excel parser reads: row[0]=key, row[1]=value, skipping header row.
    """
    ws.append(["Key", "Value"])
    _style_header(ws, 2)
    for key, value in kv_pairs:
        ws.append([key, value])
    for row_idx in range(2, len(kv_pairs) + 2):
        key_cell = ws.cell(row=row_idx, column=1)
        key_cell.font = META_KEY_FONT
        key_cell.fill = META_KEY_FILL
        key_cell.border = THIN_BORDER
        val_cell = ws.cell(row=row_idx, column=2)
        val_cell.alignment = CELL_ALIGNMENT
        val_cell.border = THIN_BORDER
    ws.column_dimensions["A"].width = 25
    ws.column_dimensions["B"].width = 60


# ═══════════════════════════════════════════════════════════════════════════
# NEW Template
# ═══════════════════════════════════════════════════════════════════════════


def generate_new_template(output_path):
    wb = openpyxl.Workbook()

    # ── Metadata ──
    ws_meta = wb.active
    ws_meta.title = "Metadata"
    _write_metadata_sheet(
        ws_meta,
        [
            ("requestor", "data.engineering@jll.com"),
            ("tenant", "Capital Markets"),
            ("project_name", "citibike_analytics"),
            ("strategy", "NEW"),
            ("delta_share_region", "AM"),
            ("workspace_url", "https://adb-1234567890123456.7.azuredatabricks.net"),
            ("approver_status", "approved"),
            ("servicenow", "RITM0012345"),
        ],
    )

    # ── Recipients ──
    ws_recip = wb.create_sheet("Recipients")
    recip_headers = [
        "name",
        "type",
        "recipient",
        "recipient_databricks_org",
        "recipient_ips",
        "description",
        "token_expiry",
        "token_expiry_unit",
        "token_rotation",
    ]
    recip_rows = [
        # D2O full config
        [
            "ext_citibike_consumer",
            "D2O",
            "client.contact@citibike.com",
            "",
            "10.0.1.0/24, 10.0.2.0/24, 203.0.113.50",
            "Citibike external analytics consumer with full token management",
            90,
            "days",
            "TRUE",
        ],
        # D2O minimal
        [
            "ext_partner_basic",
            "D2O",
            "",
            "",
            "",
            "Basic D2O partner — no IP restrictions, token never expires",
            "",
            "",
            "",
        ],
        # D2D Azure
        [
            "partner_azure_eastus",
            "D2D",
            "partner.team@azure-partner.com",
            "azure:eastus:a1b2c3d4-e5f6-7890-abcd-ef1234567890",
            "",
            "Azure East US partner workspace — Capital Markets division",
            "",
            "",
            "",
        ],
        # D2D AWS
        [
            "partner_aws_useast1",
            "D2D",
            "",
            "aws:us-east-1:f9e8d7c6-b5a4-3210-fedc-ba9876543210",
            "",
            "AWS US-East-1 partner workspace",
            "",
            "",
            "",
        ],
    ]
    _write_sheet(ws_recip, recip_headers, recip_rows)

    # ── Shares ──
    # Parser groups by share_name; each row = one asset + one recipient.
    ws_shares = wb.create_sheet("Shares")
    share_headers = [
        "share_name",
        "asset",
        "recipient",
        "ext_catalog_name",
        "ext_schema_name",
        "prefix_assetname",
        "share_tags",
    ]
    share_rows = [
        # Share 1: citibike_analytics_share (3 assets, 3 recipients)
        [
            "citibike_analytics_share",
            "dltshr_prod.02_silver.jc_citibike",
            "ext_citibike_consumer",
            "dltshr_demo",
            "03_gold",
            "ds_",
            "analytics, citibike",
        ],
        [
            "citibike_analytics_share",
            "dltshr_prod.02_silver.category_data",
            "partner_azure_eastus",
            "dltshr_demo",
            "03_gold",
            "ds_",
            "analytics, citibike",
        ],
        [
            "citibike_analytics_share",
            "dltshr_prod.03_gold.orders",
            "partner_aws_useast1",
            "dltshr_demo",
            "03_gold",
            "ds_",
            "analytics, citibike",
        ],
        # Share 2: citibike_raw_share (no pipelines/jobs)
        [
            "citibike_raw_share",
            "dltshr_prod.01_bronze.raw_rides",
            "ext_partner_basic",
            "",
            "",
            "",
            "",
        ],
        [
            "citibike_raw_share",
            "dltshr_prod.01_bronze.raw_stations",
            "partner_azure_eastus",
            "",
            "",
            "",
            "",
        ],
        # Share 3: citibike_gold_share (single pipeline)
        [
            "citibike_gold_share",
            "dltshr_prod.03_gold.trip_summary",
            "ext_citibike_consumer",
            "dltshr_demo",
            "03_gold",
            "",
            "",
        ],
    ]
    _write_sheet(ws_shares, share_headers, share_rows)

    # ── Pipelines ──
    ws_pipe = wb.create_sheet("Pipelines")
    pipe_headers = [
        "share_name",
        "name_prefix",
        "source_asset",
        "target_asset",
        "scd_type",
        "key_columns",
        "serverless",
        "schedule_type",
        "cron",
        "timezone",
        "notification",
        "notification_type",
        "tags",
        "ext_catalog_name",
        "ext_schema_name",
        "reuse",
    ]
    pipe_rows = [
        # Pipeline 1: SCD2 scheduled
        [
            "citibike_analytics_share",
            "scd2_citibike",
            "dltshr_prod.02_silver.jc_citibike",
            "",
            "2",
            "ride_id,start_station_id",
            "TRUE",
            "CRON",
            "0 0 6 * * ?",
            "America/New_York",
            "edp-alerts@jll.com, citibike-team@jll.com",
            "start, failure, success",
            "environment:production, domain:mobility, cost_center:CC-4200",
            "",
            "",
            "FALSE",
        ],
        # Pipeline 2: SCD1 scheduled
        [
            "citibike_analytics_share",
            "scd1_category",
            "dltshr_prod.02_silver.category_data",
            "",
            "1",
            "category_id",
            "TRUE",
            "CRON",
            "0 30 8 * * ?",
            "UTC",
            "edp-alerts@jll.com",
            "failure, success",
            "",
            "",
            "",
            "FALSE",
        ],
        # Pipeline 3: Continuous mode
        [
            "citibike_analytics_share",
            "continuous_metrics",
            "dltshr_prod.02_silver.streaming_metrics",
            "",
            "2",
            "metric_id,timestamp_utc",
            "TRUE",
            "CONTINUOUS",
            "",
            "",
            "edp-sre@jll.com",
            "failure",
            "mode:continuous, sla:realtime",
            "",
            "",
            "FALSE",
        ],
        # Pipeline 4: Reuse existing
        [
            "citibike_analytics_share",
            "shared_reference_pipeline",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "TRUE",
        ],
        # Pipeline 5: Custom catalog/schema override
        [
            "citibike_gold_share",
            "scd2_trip_summary",
            "dltshr_prod.03_gold.trip_summary",
            "",
            "2",
            "trip_id",
            "TRUE",
            "CRON",
            "0 0 7 * * ?",
            "America/New_York",
            "edp-alerts@jll.com",
            "failure, success",
            "",
            "dltshr_dev",
            "01_bronze",
            "FALSE",
        ],
    ]
    _write_sheet(ws_pipe, pipe_headers, pipe_rows)

    # ── Jobs ──
    ws_jobs = wb.create_sheet("Jobs")
    job_headers = [
        "share_name",
        "job_name_prefix",
        "source_asset",
        "target_asset",
        "scd_type",
        "key_columns",
        "watermark_column",
        "serverless",
        "schedule_cron",
        "schedule_timezone",
        "notification",
        "notification_type",
        "tags",
        "ext_catalog_name",
        "ext_schema_name",
        "reuse",
    ]
    job_rows = [
        # Job 1: SCD1 incremental
        [
            "citibike_analytics_share",
            "orders_sync",
            "dltshr_prod.03_gold.orders",
            "",
            "1",
            "order_id",
            "updated_at",
            "TRUE",
            "0 0 4 * * ?",
            "America/Chicago",
            "edp-alerts@jll.com, orders-team@jll.com",
            "failure, success",
            "domain:orders, load_type:incremental",
            "",
            "",
            "FALSE",
        ],
        # Job 2: Full refresh (auto-detected — no scd_type, key_columns, watermark)
        [
            "citibike_analytics_share",
            "customers_refresh",
            "dltshr_prod.03_gold.customers",
            "",
            "",
            "",
            "",
            "TRUE",
            "0 0 5 * * ?",
            "UTC",
            "edp-alerts@jll.com",
            "failure, success",
            "domain:customers, load_type:full_refresh",
            "",
            "",
            "FALSE",
        ],
        # Job 3: Schema-level discovery (2-tier source)
        [
            "citibike_analytics_share",
            "finance_sync",
            "dltshr_prod.02_silver",
            "",
            "",
            "",
            "",
            "TRUE",
            "0 0 3 * * ?",
            "UTC",
            "edp-alerts@jll.com, finance-team@jll.com",
            "failure, success",
            "domain:finance, discovery:schema",
            "",
            "",
            "FALSE",
        ],
        # Job 4: SCD2 with explicit target
        [
            "citibike_analytics_share",
            "heavy_load",
            "dltshr_prod.03_gold.large_dataset",
            "dltshr_demo.03_gold.ds_large_dataset",
            "2",
            "record_id",
            "modified_at",
            "FALSE",
            "0 0 1 * * ?",
            "UTC",
            "edp-alerts@jll.com",
            "failure",
            "compute:cluster, tier:heavy",
            "",
            "",
            "FALSE",
        ],
        # Job 5: Reuse existing job
        [
            "citibike_analytics_share",
            "shared_reference_job",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "TRUE",
        ],
    ]
    _write_sheet(ws_jobs, job_headers, job_rows)

    wb.save(output_path)
    print(f"  Created: {output_path}")


# ═══════════════════════════════════════════════════════════════════════════
# UPDATE Template
# ═══════════════════════════════════════════════════════════════════════════


def generate_update_template(output_path):
    wb = openpyxl.Workbook()

    # ── Metadata ──
    ws_meta = wb.active
    ws_meta.title = "Metadata"
    _write_metadata_sheet(
        ws_meta,
        [
            ("requestor", "data.engineer@jll.com"),
            ("tenant", "Global Real Estate Analytics"),
            ("project_name", "Client Portfolio Sharing"),
            ("strategy", "UPDATE"),
            ("delta_share_region", "AM"),
            ("workspace_url", "https://adb-1234567890123456.7.azuredatabricks.net"),
            ("approver_status", "approved"),
            ("servicenow", "RITM0012345"),
        ],
    )

    # ── Recipients ──
    ws_recip = wb.create_sheet("Recipients")
    recip_headers = [
        "name",
        "type",
        "recipient",
        "recipient_databricks_org",
        "recipient_ips_to_add",
        "recipient_ips_to_remove",
        "description",
        "token_expiry",
        "token_expiry_unit",
        "token_rotation",
    ]
    recip_rows = [
        # D2O: add + remove IPs
        [
            "external_analytics_client",
            "D2O",
            "client@analytics-partner.com",
            "",
            "10.20.30.0/24, 172.16.50.100",
            "10.10.10.0/24",
            "External analytics client - updated IP allowlist for Q2 2026",
            "",
            "",
            "",
        ],
        # D2O: rotate token with 30-day grace period
        [
            "ext_reporting_partner",
            "D2O",
            "",
            "",
            "",
            "",
            "Rotate token with 30-day grace period",
            30,
            "days",
            "TRUE",
        ],
        # D2D: update description only
        [
            "partner_databricks_workspace",
            "D2D",
            "",
            "azure:eastus2:abcdef01-2345-6789-abcd-ef0123456789",
            "",
            "",
            "Partner workspace - updated contact info for 2026",
            "",
            "",
            "",
        ],
    ]
    _write_sheet(ws_recip, recip_headers, recip_rows)

    # ── Shares ──
    ws_shares = wb.create_sheet("Shares")
    share_headers = [
        "share_name",
        "asset",
        "recipient",
        "share_assets_to_add",
        "share_assets_to_remove",
        "target_assets_to_remove",
        "recipients_to_add",
        "recipients_to_remove",
        "ext_catalog_name",
        "ext_schema_name",
        "prefix_assetname",
        "share_tags",
    ]
    share_rows = [
        # Share 1: full explicit update
        [
            "portfolio_analytics_share",
            "",
            "",
            "main_catalog.portfolio.transactions_2026_q2, main_catalog.portfolio.client_positions_v2",
            "main_catalog.portfolio.transactions_2025_q4",
            "client_analytics.shared_data.ds_deprecated_metrics",
            "external_analytics_client",
            "legacy_reporting_recipient",
            "client_analytics",
            "shared_data",
            "ds_",
            "portfolio, q2_2026",
        ],
        # Share 2: assets-only update (no recipient changes)
        [
            "market_data_share",
            "",
            "",
            "main_catalog.market.new_index_data",
            "",
            "",
            "",
            "",
            "client_analytics",
            "market_schema",
            "",
            "market",
        ],
    ]
    _write_sheet(ws_shares, share_headers, share_rows)

    # ── Pipelines ──
    ws_pipe = wb.create_sheet("Pipelines")
    pipe_headers = [
        "share_name",
        "name_prefix",
        "source_asset",
        "scd_type",
        "key_columns",
        "serverless",
        "schedule_type",
        "cron",
        "timezone",
        "notification",
        "notification_to_remove",
        "notification_type",
        "tags",
        "tags_to_remove",
        "full_refresh",
    ]
    pipe_rows = [
        # Update schedule + add notifications
        [
            "portfolio_analytics_share",
            "scd2_transactions",
            "main_catalog.portfolio.daily_transactions",
            "2",
            "txn_id,account_id",
            "TRUE",
            "CRON",
            "0 0 8 * * ?",
            "America/New_York",
            "new-alerts@jll.com",
            "old-alerts@jll.com",
            "failure, success",
            "environment:production",
            "",
            "FALSE",
        ],
        # Switch to continuous mode
        [
            "portfolio_analytics_share",
            "realtime_positions",
            "main_catalog.portfolio.live_positions",
            "2",
            "position_id",
            "TRUE",
            "CONTINUOUS",
            "",
            "",
            "sre-team@jll.com",
            "",
            "failure",
            "mode:continuous",
            "",
            "FALSE",
        ],
        # Trigger full refresh only
        [
            "market_data_share",
            "scd1_market_index",
            "main_catalog.market.index_daily",
            "1",
            "index_id",
            "TRUE",
            "CRON",
            "0 0 6 * * ?",
            "UTC",
            "",
            "",
            "",
            "",
            "",
            "TRUE",
        ],
    ]
    _write_sheet(ws_pipe, pipe_headers, pipe_rows)

    # ── Jobs ──
    ws_jobs = wb.create_sheet("Jobs")
    job_headers = [
        "share_name",
        "job_name_prefix",
        "source_asset",
        "scd_type",
        "key_columns",
        "watermark_column",
        "serverless",
        "schedule_cron",
        "schedule_timezone",
        "notification",
        "notification_to_remove",
        "notification_type",
        "tags",
        "tags_to_remove",
        "full_refresh",
    ]
    job_rows = [
        # Update schedule + tags
        [
            "portfolio_analytics_share",
            "orders_sync",
            "main_catalog.portfolio.orders",
            "1",
            "order_id",
            "updated_at",
            "TRUE",
            "0 0 9 * * ?",
            "America/Chicago",
            "orders-alerts@jll.com",
            "",
            "failure, success",
            "quarter:q2_2026",
            "quarter:q1_2026",
            "FALSE",
        ],
        # Load strategy upgrade (scd1 -> scd2, triggers safe upgrade)
        [
            "portfolio_analytics_share",
            "positions_sync",
            "main_catalog.portfolio.positions",
            "2",
            "position_id,account_id",
            "modified_at",
            "TRUE",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "FALSE",
        ],
        # Compute switch (serverless -> cluster)
        [
            "portfolio_analytics_share",
            "heavy_analytics",
            "main_catalog.portfolio.full_history",
            "full_refresh",
            "",
            "",
            "FALSE",
            "0 0 2 * * ?",
            "UTC",
            "infra-team@jll.com",
            "",
            "failure",
            "compute:cluster",
            "compute:serverless",
            "FALSE",
        ],
    ]
    _write_sheet(ws_jobs, job_headers, job_rows)

    wb.save(output_path)
    print(f"  Created: {output_path}")


# ═══════════════════════════════════════════════════════════════════════════
# DELETE Template
# ═══════════════════════════════════════════════════════════════════════════


def generate_delete_template(output_path):
    wb = openpyxl.Workbook()

    # ── Metadata ──
    ws_meta = wb.active
    ws_meta.title = "Metadata"
    _write_metadata_sheet(
        ws_meta,
        [
            ("requestor", "john.doe@jll.com"),
            ("tenant", "Global Real Estate Services"),
            ("project_name", "Client Analytics Platform"),
            ("strategy", "DELETE"),
            ("delta_share_region", "AM"),
            ("workspace_url", "https://adb-1234567890123456.7.azuredatabricks.net"),
            ("approver_status", "approved"),
            ("servicenow", "RITM0012345"),
        ],
    )

    # ── Recipients ──
    # DELETE recipients: name + type is sufficient.
    ws_recip = wb.create_sheet("Recipients")
    recip_headers = [
        "name",
        "type",
        "recipient_databricks_org",
        "description",
    ]
    recip_rows = [
        ["acme_analytics_d2o", "D2O", "", "Delete D2O recipient entirely"],
        ["partner_workspace_d2d", "D2D", "", "Delete D2D recipient entirely"],
        ["legacy_reporting_d2o", "D2O", "", "Decommissioned reporting partner"],
        [
            "sunset_team_d2d",
            "D2D",
            "aws:us-east-1:aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            "Sunset team workspace",
        ],
    ]
    _write_sheet(ws_recip, recip_headers, recip_rows)

    # ── Shares ──
    ws_shares = wb.create_sheet("Shares")
    share_headers = [
        "share_name",
        "description",
        "share_assets_to_remove",
        "target_assets_to_remove",
        "recipients_to_remove",
        "delete_all",
    ]
    share_rows = [
        # Full share deletion (no selective columns needed — entire share removed)
        [
            "gres_analytics_share",
            "Full decommission of analytics share",
            "",
            "",
            "",
            "",
        ],
        # Selective: remove specific source assets (pipelines auto-deleted)
        [
            "gres_reporting_share",
            "Remove selected pipelines from reporting share",
            "prod_catalog.finance.quarterly_results, prod_catalog.finance.annual_forecast",
            "client_catalog.client_schema.ds_quarterly_results",
            "",
            "",
        ],
        # Selective: remove recipients from share (not deleting the recipients themselves)
        [
            "gres_client_share",
            "Revoke access for specific recipients",
            "",
            "",
            "acme_analytics_d2o, legacy_reporting_d2o",
            "",
        ],
        # Schema-level job removal (requires delete_all=TRUE for safety)
        [
            "gres_bulk_share",
            "Bulk schema removal — delete all jobs from 2-tier source",
            "prod_catalog.legacy_schema",
            "",
            "",
            "TRUE",
        ],
    ]
    _write_sheet(ws_shares, share_headers, share_rows)

    wb.save(output_path)
    print(f"  Created: {output_path}")


# ═══════════════════════════════════════════════════════════════════════════
# Main
# ═══════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    script_dir = os.path.dirname(os.path.abspath(__file__))

    print("Generating Excel share pack templates...")
    generate_new_template(os.path.join(script_dir, "sample_sharepack_new.xlsx"))
    generate_update_template(os.path.join(script_dir, "sample_sharepack_update.xlsx"))
    generate_delete_template(os.path.join(script_dir, "sample_sharepack_delete.xlsx"))
    print("Done.")
