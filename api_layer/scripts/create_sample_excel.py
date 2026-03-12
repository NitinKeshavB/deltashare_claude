#!/usr/bin/env python3
"""Generate sample Excel share pack files for NEW, UPDATE, and DELETE strategies.

Covers all features including: target_asset, reuse, continuous,
cluster_config, notification_to_add/remove, target_assets_to_remove,
and schedule actions.

Usage:
    cd api_layer && python scripts/create_sample_excel.py

Output:
    sharepack_templates/sample_sharepack_new.xlsx
    sharepack_templates/sample_sharepack_update.xlsx
    sharepack_templates/sample_sharepack_delete.xlsx
"""

from pathlib import Path
from typing import Any
from typing import List
from typing import Tuple

import openpyxl
from openpyxl.styles import Font
from openpyxl.styles import PatternFill

OUTPUT_DIR = Path(__file__).resolve().parent.parent / "sharepack_templates"
HEADER_FILL = PatternFill(start_color="4472C4", end_color="4472C4", fill_type="solid")
HEADER_FONT = Font(color="FFFFFF", bold=True)


def _write_sheet(
    wb: Any,
    sheet_name: str,
    index: int,
    headers: List[str],
    data: List[Tuple],
    col_widths: dict[str, int] | None = None,
) -> None:
    """Write a sheet with styled headers and data rows."""
    ws = wb.create_sheet(sheet_name, index)
    for c, h in enumerate(headers, start=1):
        cell = ws.cell(row=1, column=c, value=h)
        cell.fill = HEADER_FILL
        cell.font = HEADER_FONT
    for r, row in enumerate(data, start=2):
        for c, val in enumerate(row, start=1):
            ws.cell(row=r, column=c, value=val)
    if col_widths:
        for col_letter, width in col_widths.items():
            ws.column_dimensions[col_letter].width = width
    else:
        for c in range(1, len(headers) + 1):
            ws.column_dimensions[openpyxl.utils.get_column_letter(c)].width = 22


def _create_metadata_sheet(wb: Any, strategy: str, description: str) -> None:
    """Create Metadata sheet (key-value layout)."""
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
        ("client", "Acme Corp"),
    ]
    for i, (k, v) in enumerate(rows, start=2):
        ws[f"A{i}"] = k
        ws[f"B{i}"] = v
    ws.column_dimensions["A"].width = 22
    ws.column_dimensions["B"].width = 55


# ============================================================================
# NEW Strategy
# ============================================================================


def _new_recipients() -> Tuple[List[str], List[Tuple]]:
    """NEW strategy recipient data."""
    headers = [
        "name",
        "type",
        "recipient",
        "recipient_databricks_org",
        "recipient_ips",
        "token_expiry",
        "token_expiry_unit",
        "token_rotation",
        "comment",
    ]
    data = [
        (
            "internal_analytics_d2d",
            "D2D",
            "analytics-team@jll.com",
            "aws:us-west-2:a1b2c3d4-e5f6-7890-abcd-ef1234567890",
            "",
            "",
            "",
            False,
            "Internal analytics team workspace - D2D sharing",
        ),
        (
            "partner_d2o_30day_rotate",
            "D2O",
            "partner@external-company.com",
            "",
            "203.0.113.0/24,198.51.100.50",
            30,
            "days",
            True,
            "External partner - 30 day token with rotation",
        ),
        (
            "vendor_d2o_90day_no_rotate",
            "D2O",
            "vendor@partner-corp.com",
            "",
            "192.168.1.0/24,10.0.0.50,24.239.148.111",
            90,
            "days",
            False,
            "Vendor partner - 90 day token no rotation",
        ),
        (
            "client_d2o_never_expire_rotate",
            "D2O",
            "client@acme-corp.com",
            "",
            "172.16.0.0/16",
            0,
            "",
            True,
            "Client with never-expiring token, rotation enabled for future",
        ),
        (
            "auditor_d2o_default",
            "D2O",
            "auditor@compliance-firm.com",
            "",
            "192.0.2.0/24,198.51.100.0/24",
            "",
            "",
            "",
            "Compliance auditor - Databricks default (no token tags)",
        ),
        (
            "contractor_d2o_12hour",
            "D2O",
            "contractor@temp-agency.com",
            "",
            "10.20.30.0/24",
            12,
            "hours",
            False,
            "Short-lived contractor access - 12 hours",
        ),
        (
            "analyst_d2o_60day",
            "D2O",
            "analyst@research-firm.com",
            "",
            "",
            60,
            "days",
            False,
            "Research analyst - 60 day token no IPs",
        ),
    ]
    return headers, data


def _new_shares() -> Tuple[List[str], List[Tuple]]:
    """NEW strategy share data."""
    headers = [
        "share_name",
        "comment",
        "recipients",
        "share_assets",
        "ext_catalog_name",
        "ext_schema_name",
        "tags",
    ]
    data = [
        (
            "sales_analytics_share",
            "Q1 sales analytics data - declarative management",
            "partner_d2o_30day_rotate,internal_analytics_d2d",
            "main_catalog.sales_schema.daily_sales,main_catalog.sales_schema.customer_orders,"
            "main_catalog.sales_schema.revenue_summary",
            "analytics_prod",
            "shared_sales",
            "production,sales_analytics",
        ),
        (
            "operations_realtime_share",
            "Real-time operational metrics",
            "internal_analytics_d2d,vendor_d2o_90day_no_rotate",
            "operations_catalog.metrics_schema.system_health,"
            "operations_catalog.metrics_schema.error_logs,"
            "operations_catalog.metrics_schema.user_activity",
            "ops_analytics",
            "realtime_metrics",
            "production,operations,monitoring",
        ),
        (
            "compliance_audit_share",
            "Compliance and audit data with multi-timezone schedules",
            "auditor_d2o_default",
            "compliance_catalog.audit_schema.transaction_logs," "compliance_catalog.audit_schema.access_records",
            "compliance_prod",
            "audit_trail",
            "production,compliance,gdpr,sox",
        ),
        (
            "reference_data_share",
            "Reference data shared without pipelines",
            "analyst_d2o_60day,client_d2o_never_expire_rotate",
            "reference_catalog.common_schema.country_codes," "reference_catalog.common_schema.currency_rates",
            "",
            "",
            "production,reference",
        ),
        (
            "snapshot_data_share",
            "Daily snapshot with full_refresh pipeline",
            "contractor_d2o_12hour",
            "warehouse_catalog.snapshot_schema.daily_inventory",
            "warehouse_ext",
            "snapshots",
            "production,warehouse",
        ),
        (
            "reuse_pipeline_share",
            "Share with reused existing Databricks pipeline",
            "partner_d2o_30day_rotate",
            "legacy_catalog.legacy_schema.legacy_table",
            "legacy_ext",
            "shared_legacy",
            "production,legacy",
        ),
    ]
    return headers, data


def _new_pipelines() -> Tuple[List[str], List[Tuple]]:
    """NEW strategy pipeline data."""
    headers = [
        "share_name",
        "name_prefix",
        "source_asset",
        "target_asset",
        "scd_type",
        "key_columns",
        "serverless",
        "continuous",
        "schedule_type",
        "cron_expression",
        "timezone",
        "notification",
        "tags",
        "ext_catalog_name",
        "ext_schema_name",
        "reuse",
    ]
    data = [
        (
            "sales_analytics_share",
            "sales_daily_sync",
            "main_catalog.sales_schema.daily_sales",
            "daily_sales",
            "2",
            "sale_id,sale_date",
            False,
            False,
            "cron",
            "0 0 2 * * ?",
            "America/New_York",
            "analytics-team@jll.com,sales-ops@jll.com",
            "environment:production,dataset:daily_sales,owner:sales_team",
            "",
            "",
            False,
        ),
        (
            "sales_analytics_share",
            "sales_orders_sync",
            "main_catalog.sales_schema.customer_orders",
            "customer_orders",
            "2",
            "order_id,customer_id,created_at",
            True,
            False,
            "cron",
            "0 0 */6 * * ?",
            "UTC",
            "analytics-team@jll.com",
            "environment:production,dataset:customer_orders",
            "",
            "",
            False,
        ),
        (
            "sales_analytics_share",
            "revenue_summary_sync",
            "main_catalog.sales_schema.revenue_summary",
            "revenue_summary",
            "1",
            "",
            True,
            False,
            "cron",
            "0 0 * * * ?",
            "America/New_York",
            "finance-team@jll.com,analytics-team@jll.com",
            "environment:production,dataset:revenue,owner:finance_team",
            "finance_catalog",
            "revenue_reports",
            False,
        ),
        (
            "operations_realtime_share",
            "ops_health_stream",
            "operations_catalog.metrics_schema.system_health",
            "system_health",
            "1",
            "",
            True,
            True,
            "continuous",
            "",
            "",
            "ops-team@jll.com",
            "environment:production,table:system_health,streaming:true",
            "",
            "",
            False,
        ),
        (
            "operations_realtime_share",
            "ops_errors_sync",
            "operations_catalog.metrics_schema.error_logs",
            "error_logs",
            "1",
            "",
            True,
            False,
            "cron",
            "0 */15 * * * ?",
            "UTC",
            "ops-team@jll.com,sre-team@jll.com",
            "environment:production,table:error_logs",
            "",
            "",
            False,
        ),
        (
            "operations_realtime_share",
            "ops_activity_sync",
            "operations_catalog.metrics_schema.user_activity",
            "user_activity_history",
            "2",
            "user_id,activity_timestamp",
            True,
            False,
            "cron",
            "0 */30 * * * ?",
            "America/Los_Angeles",
            "analytics-team@jll.com",
            "environment:production,table:user_activity",
            "",
            "",
            False,
        ),
        (
            "compliance_audit_share",
            "compliance_txn_emea",
            "compliance_catalog.audit_schema.transaction_logs",
            "transaction_logs",
            "2",
            "transaction_id,timestamp",
            False,
            False,
            "cron",
            "0 0 1 * * ?",
            "Europe/London",
            "compliance-team@jll.com",
            "environment:production,region:EMEA,compliance:SOX",
            "",
            "",
            False,
        ),
        (
            "compliance_audit_share",
            "compliance_access_apac",
            "compliance_catalog.audit_schema.access_records",
            "access_records",
            "2",
            "access_id,user_id,timestamp",
            True,
            False,
            "cron",
            "0 0 2 * * ?",
            "Asia/Tokyo",
            "compliance-team@jll.com",
            "environment:production,region:APAC,compliance:GDPR",
            "",
            "",
            False,
        ),
        (
            "snapshot_data_share",
            "inventory_full_refresh",
            "warehouse_catalog.snapshot_schema.daily_inventory",
            "daily_inventory",
            "full_refresh",
            "",
            True,
            False,
            "cron",
            "0 0 3 * * ?",
            "UTC",
            "warehouse-team@jll.com",
            "environment:production,type:full_refresh",
            "",
            "",
            False,
        ),
        (
            "reuse_pipeline_share",
            "legacy_sync",
            "legacy_catalog.legacy_schema.legacy_table",
            "legacy_table",
            "1",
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
            True,
        ),
    ]
    return headers, data


# ============================================================================
# UPDATE Strategy
# ============================================================================


def _update_recipients() -> Tuple[List[str], List[Tuple]]:
    """UPDATE strategy recipient data."""
    headers = [
        "name",
        "type",
        "recipient",
        "recipient_databricks_org",
        "recipient_ips",
        "recipient_ips_to_add",
        "recipient_ips_to_remove",
        "token_expiry",
        "token_expiry_unit",
        "token_rotation",
        "comment",
    ]
    data = [
        (
            "internal_analytics_d2d",
            "D2D",
            "analytics-team@jll.com",
            "aws:us-west-2:a1b2c3d4-e5f6-7890-abcd-ef1234567890",
            "",
            "",
            "",
            "",
            "",
            "",
            "D2D - updated description only",
        ),
        (
            "partner_d2o_30day_rotate",
            "D2O",
            "partner@external-company.com",
            "",
            "",
            "24.239.148.111,24.239.152.36",
            "198.51.100.50",
            30,
            "days",
            True,
            "Rotate: old token active 30d, new never expires",
        ),
        (
            "vendor_d2o_90day_no_rotate",
            "D2O",
            "vendor@partner-corp.com",
            "",
            "192.168.1.0/24,10.0.0.50,24.239.148.111,1.2.3.4",
            "",
            "",
            90,
            "days",
            False,
            "Extend current token to 90 days",
        ),
        (
            "client_d2o_immediate_rotate",
            "D2O",
            "client@acme-corp.com",
            "",
            "",
            "",
            "",
            0,
            "",
            True,
            "Immediate rotation: old expires now, new never expires",
        ),
        (
            "auditor_d2o_implicit_rotate",
            "D2O",
            "auditor@compliance-firm.com",
            "",
            "",
            "10.10.10.0/24",
            "",
            0,
            "",
            False,
            "Implicit rotation: token_expiry=0 + rotation=false",
        ),
        (
            "analyst_d2o_no_token_change",
            "D2O",
            "analyst@research-firm.com",
            "",
            "",
            "172.20.0.0/16",
            "",
            "",
            "",
            "",
            "No token changes - carry forward existing values",
        ),
        (
            "contractor_d2o_6hour_rotate",
            "D2O",
            "contractor@temp-agency.com",
            "",
            "",
            "",
            "",
            6,
            "hours",
            True,
            "Rotate: old token active 6 hours, new never expires",
        ),
        (
            "temp_access_d2o_30min",
            "D2O",
            "temp-user@external.com",
            "",
            "",
            "",
            "",
            30,
            "minutes",
            False,
            "Extend current token to 30 minutes",
        ),
    ]
    return headers, data


def _update_shares() -> Tuple[List[str], List[Tuple]]:
    """UPDATE strategy share data."""
    headers = [
        "share_name",
        "comment",
        "recipients",
        "share_assets",
        "share_assets_to_add",
        "share_assets_to_remove",
        "target_assets_to_remove",
        "recipients_to_add",
        "recipients_to_remove",
        "ext_catalog_name",
        "ext_schema_name",
        "tags",
    ]
    data = [
        (
            "sales_analytics_share",
            "Q1 sales analytics - updated",
            "partner_d2o_30day_rotate,internal_analytics_d2d,vendor_d2o_90day_no_rotate",
            "main_catalog.sales_schema.daily_sales,main_catalog.sales_schema.customer_orders,"
            "main_catalog.sales_schema.revenue_summary,main_catalog.sales_schema.quarterly_summary",
            "",
            "",
            "",
            "",
            "",
            "analytics_prod",
            "shared_sales",
            "production,sales_analytics,q1_update",
        ),
        (
            "operations_realtime_share",
            "Real-time ops - updated",
            "",
            "",
            "operations_catalog.metrics_schema.cpu_utilization",
            "operations_catalog.metrics_schema.error_logs",
            "",
            "auditor_d2o_implicit_rotate",
            "vendor_d2o_90day_no_rotate",
            "ops_analytics",
            "realtime_metrics",
            "production,operations",
        ),
        (
            "inventory_share",
            "Inventory — precise target removal",
            "",
            "",
            "",
            "warehouse_catalog.stock_schema.stock_data",
            "warehouse_ext.snapshots.stock_daily",
            "",
            "",
            "warehouse_ext",
            "snapshots",
            "production,warehouse",
        ),
        (
            "reference_data_share",
            "Reference data - adding new dataset",
            "",
            "",
            "reference_catalog.common_schema.timezone_list",
            "",
            "",
            "contractor_d2o_6hour_rotate",
            "",
            "",
            "",
            "",
        ),
        (
            "compliance_audit_share",
            "Compliance - Q2 refresh",
            "",
            "compliance_catalog.audit_schema.transaction_logs,"
            "compliance_catalog.audit_schema.access_records,"
            "compliance_catalog.audit_schema.policy_changes",
            "",
            "",
            "",
            "temp_access_d2o_30min",
            "",
            "compliance_prod",
            "audit_trail",
            "production,compliance,gdpr,sox",
        ),
        (
            "schedule_ops_share",
            "Schedule operations demo",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "platform_ext",
            "events",
            "production",
        ),
        (
            "reuse_pipeline_share",
            "Share with reused existing pipeline",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "legacy_ext",
            "shared_legacy",
            "production,legacy",
        ),
    ]
    return headers, data


def _update_pipelines() -> Tuple[List[str], List[Tuple]]:
    """UPDATE strategy pipeline data."""
    headers = [
        "share_name",
        "name_prefix",
        "source_asset",
        "target_asset",
        "scd_type",
        "key_columns",
        "serverless",
        "continuous",
        "schedule_type",
        "cron_expression",
        "timezone",
        "notification",
        "notification_to_add",
        "notification_to_remove_on_failure",
        "notification_to_remove_on_success",
        "notification_type",
        "tags",
        "ext_catalog_name",
        "ext_schema_name",
        "schedule_action",
        "reuse",
    ]
    data = [
        (
            "sales_analytics_share",
            "sales_daily_sync",
            "main_catalog.sales_schema.daily_sales",
            "daily_sales",
            "2",
            "sale_id,sale_date",
            True,
            False,
            "cron",
            "0 0 1 * * ?",
            "America/New_York",
            "",
            "data-quality@jll.com,new-analyst@jll.com",
            "",
            "",
            "failure,success",
            "environment:production,dataset:daily_sales,updated:true",
            "",
            "",
            "",
            False,
        ),
        (
            "sales_analytics_share",
            "quarterly_summary_sync",
            "main_catalog.sales_schema.quarterly_summary",
            "quarterly_summary",
            "1",
            "",
            False,
            False,
            "cron",
            "0 0 4 1 * ?",
            "UTC",
            "finance-team@jll.com",
            "",
            "",
            "",
            "start,failure,success",
            "environment:production,dataset:quarterly",
            "",
            "",
            "",
            False,
        ),
        (
            "sales_analytics_share",
            "revenue_override_sync",
            "main_catalog.sales_schema.revenue_summary",
            "revenue_summary",
            "1",
            "",
            True,
            False,
            "cron",
            "0 0 * * * ?",
            "America/New_York",
            "finance-team@jll.com",
            "",
            "",
            "",
            "failure",
            "environment:production,dataset:revenue",
            "finance_catalog",
            "revenue_reports",
            "",
            False,
        ),
        (
            "operations_realtime_share",
            "ops_health_sync",
            "operations_catalog.metrics_schema.system_health",
            "system_health",
            "1",
            "",
            True,
            False,
            "cron",
            "0 */5 * * * ?",
            "UTC",
            "",
            "sre-team@jll.com,oncall-pager@jll.com",
            "old-ops-lead@jll.com",
            "former-sre@jll.com",
            "failure,success",
            "environment:production,table:system_health",
            "",
            "",
            "",
            False,
        ),
        (
            "inventory_share",
            "stock_daily_sync",
            "warehouse_catalog.stock_schema.stock_data",
            "stock_daily",
            "1",
            "",
            True,
            False,
            "cron",
            "0 0 5 * * ?",
            "UTC",
            "warehouse-team@jll.com",
            "",
            "",
            "",
            "",
            "environment:production",
            "",
            "",
            "",
            False,
        ),
        (
            "compliance_audit_share",
            "compliance_txn_emea",
            "compliance_catalog.audit_schema.transaction_logs",
            "transaction_logs",
            "2",
            "transaction_id,timestamp",
            True,
            False,
            "cron",
            "0 0 1 * * ?",
            "Europe/London",
            "compliance-team@jll.com,legal-team@jll.com",
            "",
            "old-compliance-lead@jll.com",
            "",
            "failure,success",
            "environment:production,region:EMEA,compliance:SOX",
            "",
            "",
            "",
            False,
        ),
        (
            "compliance_audit_share",
            "compliance_policy_refresh",
            "compliance_catalog.audit_schema.policy_changes",
            "policy_changes",
            "full_refresh",
            "",
            True,
            False,
            "cron",
            "0 0 6 * * ?",
            "UTC",
            "compliance-team@jll.com",
            "",
            "",
            "",
            "start,failure,success",
            "environment:production,compliance:ALL",
            "compliance_archive",
            "policy_snapshots",
            "",
            False,
        ),
        (
            "schedule_ops_share",
            "event_stream_continuous",
            "platform_catalog.events_schema.event_stream",
            "event_stream",
            "1",
            "",
            True,
            True,
            "continuous",
            "",
            "",
            "platform-team@jll.com",
            "",
            "",
            "",
            "",
            "environment:production,streaming:true",
            "",
            "",
            "",
            False,
        ),
        (
            "schedule_ops_share",
            "daily_report_unschedule",
            "platform_catalog.reports_schema.daily_report",
            "daily_report",
            "1",
            "",
            True,
            False,
            "",
            "",
            "",
            "platform-team@jll.com",
            "",
            "",
            "",
            "",
            "environment:production",
            "",
            "",
            "remove",
            False,
        ),
        (
            "schedule_ops_share",
            "weekly_report_reschedule",
            "platform_catalog.reports_schema.weekly_report",
            "weekly_report",
            "1",
            "",
            True,
            False,
            "cron",
            "0 0 8 * * 1",
            "UTC",
            "platform-team@jll.com",
            "",
            "",
            "",
            "",
            "environment:production",
            "",
            "",
            "",
            False,
        ),
        (
            "reuse_pipeline_share",
            "legacy_sync",
            "legacy_catalog.legacy_schema.legacy_table",
            "legacy_table",
            "1",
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
            "",
            "",
            True,
        ),
    ]
    return headers, data


# ============================================================================
# DELETE Strategy
# ============================================================================


def _delete_recipients() -> Tuple[List[str], List[Tuple]]:
    """DELETE strategy recipient data (name and type only)."""
    headers = ["name", "type", "recipient_databricks_org", "comment"]
    data = [
        (
            "internal_analytics_d2d",
            "D2D",
            "aws:us-west-2:a1b2c3d4-e5f6-7890-abcd-ef1234567890",
            "Delete D2D recipient",
        ),
        ("partner_d2o_30day_rotate", "D2O", "", "Delete D2O recipient - tokens revoked"),
        ("vendor_d2o_90day_no_rotate", "D2O", "", "Delete D2O recipient - tokens revoked"),
        ("client_d2o_never_expire_rotate", "D2O", "", "Delete D2O recipient"),
        ("auditor_d2o_default", "D2O", "", "Delete D2O recipient"),
        ("analyst_d2o_60day", "D2O", "", "Delete D2O recipient"),
        ("contractor_d2o_12hour", "D2O", "", "Delete D2O recipient"),
        ("temp_access_d2o_30min", "D2O", "", "Delete D2O recipient"),
    ]
    return headers, data


def _delete_shares() -> Tuple[List[str], List[Tuple]]:
    """DELETE strategy share data (name only)."""
    headers = ["share_name", "comment"]
    data = [
        ("sales_analytics_share", "Delete share and associated pipelines"),
        ("operations_realtime_share", "Delete share and associated pipelines"),
        ("compliance_audit_share", "Delete share and associated pipelines"),
        ("reference_data_share", "Delete share (no pipelines)"),
        ("snapshot_data_share", "Delete share and associated pipelines"),
        ("reuse_pipeline_share", "Delete share - pipeline kept if part of another share"),
    ]
    return headers, data


# ============================================================================
# Generators
# ============================================================================


def create_new_excel() -> Path:
    """Create sample_sharepack_new.xlsx."""
    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    _create_metadata_sheet(wb, "NEW", "Create shares, recipients, pipelines from scratch")

    h, d = _new_recipients()
    _write_sheet(wb, "Recipients", 1, h, d)

    h, d = _new_shares()
    _write_sheet(
        wb,
        "Shares",
        2,
        h,
        d,
        {
            "A": 28,
            "B": 50,
            "C": 50,
            "D": 60,
            "E": 18,
            "F": 18,
            "G": 35,
        },
    )

    h, d = _new_pipelines()
    _write_sheet(
        wb,
        "Pipelines",
        3,
        h,
        d,
        {
            "A": 28,
            "B": 24,
            "C": 52,
            "D": 24,
            "E": 12,
            "F": 30,
            "G": 10,
            "H": 10,
            "I": 12,
            "J": 18,
            "K": 22,
            "L": 45,
            "M": 55,
            "N": 16,
            "O": 16,
            "P": 8,
        },
    )

    path = OUTPUT_DIR / "sample_sharepack_new.xlsx"
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    wb.save(path)
    print(f"Created: {path}")
    return path


def create_update_excel() -> Path:
    """Create sample_sharepack_update.xlsx."""
    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    _create_metadata_sheet(wb, "UPDATE", "Update existing shares, recipients, pipelines")

    h, d = _update_recipients()
    _write_sheet(wb, "Recipients", 1, h, d)

    h, d = _update_shares()
    _write_sheet(
        wb,
        "Shares",
        2,
        h,
        d,
        {
            "A": 28,
            "B": 40,
            "C": 55,
            "D": 60,
            "E": 52,
            "F": 52,
            "G": 40,
            "H": 30,
            "I": 30,
            "J": 18,
            "K": 18,
            "L": 35,
        },
    )

    h, d = _update_pipelines()
    _write_sheet(
        wb,
        "Pipelines",
        3,
        h,
        d,
        {
            "A": 28,
            "B": 28,
            "C": 52,
            "D": 24,
            "E": 12,
            "F": 30,
            "G": 10,
            "H": 10,
            "I": 12,
            "J": 18,
            "K": 22,
            "L": 50,
            "M": 40,
            "N": 30,
            "O": 30,
            "P": 22,
            "Q": 55,
            "R": 16,
            "S": 16,
            "T": 14,
            "U": 8,
        },
    )

    path = OUTPUT_DIR / "sample_sharepack_update.xlsx"
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    wb.save(path)
    print(f"Created: {path}")
    return path


def create_delete_excel() -> Path:
    """Create sample_sharepack_delete.xlsx."""
    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    _create_metadata_sheet(wb, "DELETE", "Delete shares, recipients, and their pipelines")

    h, d = _delete_recipients()
    _write_sheet(wb, "Recipients", 1, h, d, {"A": 30, "B": 8, "C": 52, "D": 40})

    h, d = _delete_shares()
    _write_sheet(wb, "Shares", 2, h, d, {"A": 30, "B": 55})

    path = OUTPUT_DIR / "sample_sharepack_delete.xlsx"
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    wb.save(path)
    print(f"Created: {path}")
    return path


if __name__ == "__main__":
    print("Generating SharePack Excel templates...")
    print()
    create_new_excel()
    create_update_excel()
    create_delete_excel()
    print()
    print("Done! All 3 Excel templates generated in sharepack_templates/")
