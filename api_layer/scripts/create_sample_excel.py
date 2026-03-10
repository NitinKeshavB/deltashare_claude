#!/usr/bin/env python3
"""
Generate sample Excel share pack file (NEW strategy).

Usage:
    cd api_layer && python scripts/create_sample_excel.py

Output:
    sharepack_templates/sample_sharepack.xlsx

Change the strategy in the Metadata sheet to UPDATE or DELETE as needed.
"""

from pathlib import Path

import openpyxl
from openpyxl.styles import Font
from openpyxl.styles import PatternFill

OUTPUT_DIR = Path(__file__).resolve().parent.parent / "sharepack_templates"
HEADER_FILL = PatternFill(start_color="4472C4", end_color="4472C4", fill_type="solid")
HEADER_FONT = Font(color="FFFFFF", bold=True)


def _create_metadata_sheet(wb, strategy: str, description: str) -> None:
    """Create Metadata sheet."""
    ws = wb.create_sheet("Metadata", 0)
    ws["A1"] = "Field"
    ws["B1"] = "Value"
    ws["A1"].fill = HEADER_FILL
    ws["B1"].fill = HEADER_FILL
    ws["A1"].font = HEADER_FONT
    ws["B1"].font = HEADER_FONT

    rows = [
        ("requestor", "test.user@jll.com"),
        ("project_name", f"SharePack Demo - {strategy} Strategy"),
        ("business_line", "Data Platform Engineering"),
        ("strategy", strategy),
        ("description", description),
        ("delta_share_region", "AM"),
        ("configurator", "data-platform-team@jll.com"),
        ("approver", "analytics-leadership@jll.com"),
        ("executive_team", "data-governance-team@jll.com"),
        ("approver_status", "approved"),
        ("workspace_url", "https://adb-1234567890123456.12.azuredatabricks.net"),
        ("servicenow", "INC0012345"),
        ("version", "1.0"),
        ("contact_email", "test.user@jll.com"),
    ]
    for i, (k, v) in enumerate(rows, start=2):
        ws[f"A{i}"] = k
        ws[f"B{i}"] = v
    ws.column_dimensions["A"].width = 22
    ws.column_dimensions["B"].width = 55


def _create_recipients_sheet_full(wb) -> None:
    """Create Recipients sheet with full D2O/D2D config."""
    ws = wb.create_sheet("Recipients", 1)
    headers = [
        "name",
        "type",
        "recipient",
        "recipient_databricks_org",
        "recipient_ips",
        "token_expiry",
        "token_expiry_unit",
        "token_rotation",
    ]
    for c, h in enumerate(headers, start=1):
        cell = ws.cell(row=1, column=c, value=h)
        cell.fill = HEADER_FILL
        cell.font = HEADER_FONT

    data = [
        (
            "external_partner_recipient",
            "D2O",
            "partner@external-company.com",
            "",
            "203.0.113.0/24,198.51.100.50",
            90,
            "days",
            False,
        ),
        (
            "internal_analytics_team",
            "D2D",
            "analytics-team@jll.com",
            "aws:us-west-2:a1b2c3d4-e5f6-7890-abcd-ef1234567890",
            "",
            "",
            "",
            False,
        ),
    ]
    for r, row in enumerate(data, start=2):
        for c, val in enumerate(row, start=1):
            ws.cell(row=r, column=c, value=val)
    for c in range(1, len(headers) + 1):
        ws.column_dimensions[openpyxl.utils.get_column_letter(c)].width = 18


def _create_shares_sheet_full(wb) -> list:
    """Create Shares sheet with full asset/recipient config."""
    ws = wb.create_sheet("Shares", 2)
    headers = [
        "share_name",
        "asset",
        "recipient",
        "ext_catalog_name",
        "ext_schema_name",
        "prefix_assetname",
        "share_tags",
    ]
    for c, h in enumerate(headers, start=1):
        cell = ws.cell(row=1, column=c, value=h)
        cell.fill = HEADER_FILL
        cell.font = HEADER_FONT

    data = [
        (
            "sales_analytics_share",
            "main_catalog.sales_schema.daily_sales",
            "external_partner_recipient",
            "analytics_prod",
            "shared_sales",
            "",
            "production,sales_analytics",
        ),
        (
            "sales_analytics_share",
            "main_catalog.sales_schema.customer_orders",
            "external_partner_recipient",
            "analytics_prod",
            "shared_sales",
            "",
            "production,sales_analytics",
        ),
        (
            "sales_analytics_share",
            "main_catalog.sales_schema.revenue_summary",
            "external_partner_recipient",
            "analytics_prod",
            "shared_sales",
            "",
            "production,sales_analytics",
        ),
        (
            "sales_analytics_share",
            "main_catalog.sales_schema.daily_sales",
            "internal_analytics_team",
            "analytics_prod",
            "shared_sales",
            "",
            "production,sales_analytics",
        ),
        (
            "operations_realtime_share",
            "operations_catalog.metrics_schema.system_health",
            "internal_analytics_team",
            "ops_analytics",
            "realtime_metrics",
            "",
            "production,operations,monitoring",
        ),
        (
            "operations_realtime_share",
            "operations_catalog.metrics_schema.error_logs",
            "internal_analytics_team",
            "ops_analytics",
            "realtime_metrics",
            "",
            "production,operations,monitoring",
        ),
        (
            "operations_realtime_share",
            "operations_catalog.metrics_schema.user_activity",
            "internal_analytics_team",
            "ops_analytics",
            "realtime_metrics",
            "",
            "production,operations,monitoring",
        ),
        (
            "compliance_audit_share",
            "compliance_catalog.audit_schema.transaction_logs",
            "external_partner_recipient",
            "compliance_prod",
            "audit_trail",
            "",
            "production,compliance,gdpr,sox",
        ),
        (
            "compliance_audit_share",
            "compliance_catalog.audit_schema.access_records",
            "external_partner_recipient",
            "compliance_prod",
            "audit_trail",
            "",
            "production,compliance,gdpr,sox",
        ),
        (
            "compliance_audit_share",
            "compliance_catalog.audit_schema.policy_changes",
            "external_partner_recipient",
            "compliance_prod",
            "audit_trail",
            "",
            "production,compliance,gdpr,sox",
        ),
    ]
    for r, row in enumerate(data, start=2):
        for c, val in enumerate(row, start=1):
            ws.cell(row=r, column=c, value=val)
    ws.column_dimensions["A"].width = 28
    ws.column_dimensions["B"].width = 50
    ws.column_dimensions["C"].width = 28
    ws.column_dimensions["D"].width = 18
    ws.column_dimensions["E"].width = 18
    ws.column_dimensions["F"].width = 12
    ws.column_dimensions["G"].width = 35
    return data


def _create_pipelines_sheet(wb) -> list:
    """Create Pipelines sheet."""
    ws = wb.create_sheet("Pipelines", 3)
    headers = [
        "share_name",
        "name_prefix",
        "source_asset",
        "asset_name",
        "schedule_type",
        "cron",
        "timezone",
        "notification",
        "tags",
        "serverless",
        "scd_type",
        "key_columns",
    ]
    for c, h in enumerate(headers, start=1):
        cell = ws.cell(row=1, column=c, value=h)
        cell.fill = HEADER_FILL
        cell.font = HEADER_FONT

    data = [
        (
            "sales_analytics_share",
            "sales_daily_sync",
            "main_catalog.sales_schema.daily_sales",
            "daily_sales",
            "CRON",
            "0 0 2 * * ?",
            "America/New_York",
            "analytics-team@jll.com,sales-ops@jll.com",
            "environment:production,dataset:daily_sales",
            False,
            "2",
            "sale_id,sale_date",
        ),
        (
            "sales_analytics_share",
            "sales_orders_sync",
            "main_catalog.sales_schema.customer_orders",
            "customer_orders",
            "CRON",
            "0 0 */6 * * ?",
            "UTC",
            "analytics-team@jll.com",
            "environment:production,dataset:customer_orders",
            True,
            "2",
            "order_id,customer_id,created_at",
        ),
        (
            "sales_analytics_share",
            "revenue_summary_sync",
            "main_catalog.sales_schema.revenue_summary",
            "revenue_summary",
            "CRON",
            "0 0 * * * ?",
            "America/New_York",
            "finance-team@jll.com,analytics-team@jll.com",
            "environment:production,dataset:revenue",
            True,
            "1",
            "",
        ),
        (
            "operations_realtime_share",
            "ops_health_stream",
            "operations_catalog.metrics_schema.system_health",
            "system_health",
            "CONTINUOUS",
            "",
            "UTC",
            "ops-team@jll.com",
            "environment:production,table:system_health,streaming:true",
            True,
            "1",
            "",
        ),
        (
            "operations_realtime_share",
            "ops_errors_sync",
            "operations_catalog.metrics_schema.error_logs",
            "error_logs",
            "CRON",
            "0 */15 * * * ?",
            "UTC",
            "ops-team@jll.com,sre-team@jll.com",
            "environment:production,table:error_logs",
            True,
            "1",
            "",
        ),
        (
            "operations_realtime_share",
            "ops_activity_sync",
            "operations_catalog.metrics_schema.user_activity",
            "user_activity",
            "CRON",
            "0 */30 * * * ?",
            "America/Los_Angeles",
            "analytics-team@jll.com",
            "environment:production,table:user_activity",
            True,
            "2",
            "user_id,activity_timestamp",
        ),
        (
            "compliance_audit_share",
            "compliance_txn_emea",
            "compliance_catalog.audit_schema.transaction_logs",
            "transaction_logs",
            "CRON",
            "0 0 1 * * ?",
            "Europe/London",
            "compliance-team@jll.com",
            "environment:production,region:EMEA,compliance:SOX",
            False,
            "2",
            "transaction_id,timestamp",
        ),
        (
            "compliance_audit_share",
            "compliance_access_apac",
            "compliance_catalog.audit_schema.access_records",
            "access_records",
            "CRON",
            "0 0 2 * * ?",
            "Asia/Tokyo",
            "compliance-team@jll.com",
            "environment:production,region:APAC,compliance:GDPR",
            True,
            "2",
            "access_id,user_id,timestamp",
        ),
        (
            "compliance_audit_share",
            "compliance_policy_stream",
            "compliance_catalog.audit_schema.policy_changes",
            "policy_changes",
            "CONTINUOUS",
            "",
            "UTC",
            "legal-team@jll.com,compliance-team@jll.com",
            "environment:production,compliance:ALL,priority:critical",
            True,
            "1",
            "",
        ),
    ]
    for r, row in enumerate(data, start=2):
        for c, val in enumerate(row, start=1):
            ws.cell(row=r, column=c, value=val)
    ws.column_dimensions["A"].width = 28
    ws.column_dimensions["B"].width = 24
    ws.column_dimensions["C"].width = 52
    ws.column_dimensions["D"].width = 20
    ws.column_dimensions["E"].width = 12
    ws.column_dimensions["F"].width = 18
    ws.column_dimensions["G"].width = 20
    ws.column_dimensions["H"].width = 45
    ws.column_dimensions["I"].width = 50
    ws.column_dimensions["J"].width = 10
    ws.column_dimensions["K"].width = 8
    ws.column_dimensions["L"].width = 30
    return data


def create_sample_excel() -> Path:
    """Create sample_sharepack.xlsx (NEW strategy)."""
    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    _create_metadata_sheet(wb, "NEW", "Create shares, recipients, pipelines from scratch")
    _create_recipients_sheet_full(wb)
    share_data = _create_shares_sheet_full(wb)
    pipeline_data = _create_pipelines_sheet(wb)
    path = OUTPUT_DIR / "sample_sharepack.xlsx"
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    wb.save(path)
    print(f"Created: {path} (strategy=NEW, {len(share_data)} share rows, {len(pipeline_data)} pipelines)")
    return path


if __name__ == "__main__":
    create_sample_excel()
