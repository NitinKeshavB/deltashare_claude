# SharePack Excel & CSV Templates

This directory contains CSV templates for creating SharePack Excel files. The CSVs represent the **NEW** strategy by default.

## Directory Structure

```
excel_template/
├── 01_metadata.csv       # Metadata sheet (strategy, workspace URL, contacts)
├── 02_recipient.csv      # Recipients sheet (D2D, D2O with token config)
├── 03_share.csv          # Shares sheet (assets, recipients, delta_share config)
├── 04_pipelines.csv      # Pipelines sheet (SCD type, schedules, compute, target_asset, reuse)
├── create_excel_template.py  # CSV → Excel converter
└── README.md             # This file
```

## Generating Excel Files

### Option 1: Full Generator (All 3 Strategies)

The main generator creates `.xlsx` files for **NEW**, **UPDATE**, and **DELETE** strategies:

```bash
cd api_layer
python scripts/create_sample_excel.py
```

Output:
- `sharepack_templates/sample_sharepack_new.xlsx`
- `sharepack_templates/sample_sharepack_update.xlsx`
- `sharepack_templates/sample_sharepack_delete.xlsx`

### Option 2: CSV → Excel (NEW Strategy Only)

```bash
cd api_layer/excel_template
python create_excel_template.py
```

### Option 3: Manual Import

1. Create a new Excel workbook
2. Create sheets: `metadata`, `recipient`, `share`, `pipelines`
3. Import each CSV into its corresponding sheet
4. Save as `.xlsx`

## Template Coverage

### NEW Strategy

| Section | Examples |
|---------|----------|
| **Recipients** | D2D, D2O with declarative IPs, explicit IPs, token_expiry + rotation, token_expiry without rotation, token_expiry=0, no token tags, token_expiry_unit=hours, no IPs |
| **Shares** | Declarative assets, explicit assets, declarative recipients, explicit recipients, with/without pipelines, `reuse: true` |
| **Pipelines** | SCD Type 1, SCD Type 2, full_refresh, cron schedules, continuous, serverless, cluster compute, catalog/schema overrides, `target_asset`, `reuse: true` |

### UPDATE Strategy

| Section | Examples |
|---------|----------|
| **Recipients** | D2D metadata update, D2O IP add/remove, declarative IP replacement, rotate with grace period, extend current token, immediate rotation, implicit rotation, carry forward, token_expiry_unit=hours/minutes |
| **Shares** | Declarative asset state, explicit add/remove assets, `target_assets_to_remove` (3-tier target names), declarative/explicit recipients, pipeline updates, shares without pipeline changes |
| **Pipelines** | Schedule changes (cron, continuous, `{action: remove}`), compute changes, `notification_to_add`/`notification_to_remove`, `notification_type`, new pipelines, `reuse: true`, `full_refresh: true` |

### DELETE Strategy

| Section | Examples |
|---------|----------|
| **Recipients** | D2D and D2O recipients (name and type only) |
| **Shares** | Share names only (associated pipelines auto-deleted; cross-share protection preserves shared pipelines) |

## D2O Token Behavior

### NEW Strategy (no old token to rotate)

| `token_rotation` | `token_expiry` | API Call | Result |
|-------------------|----------------|----------|--------|
| omitted | omitted | None | Token never expires |
| `false` | `30` | `update_expiration_time(30d)` | Token expires in 30 days |
| `false` | `0` | None | Token never expires |
| `true` | `30` | `update_expiration_time(30d)` | Token expires in 30 days; rotation stored for scheduling |
| `true` | `0` | None | Token never expires; rotation stored for scheduling |

### UPDATE Strategy (existing recipient with active token)

| `token_rotation` | `token_expiry` | API Call | Result |
|-------------------|----------------|----------|--------|
| omitted | omitted | None | Carry forward existing values |
| `false` | `30` | `update_expiration_time(30d)` | Current token expires in 30 days |
| `false` | `0` | `rotate_token(expire_in_seconds=0)` | Implicit rotation: old expires immediately, new never expires |
| `true` | `30` | `rotate_token(expire_in_seconds=30d)` | Old token active for 30 days (grace), new never expires |
| `true` | `0` | `rotate_token(expire_in_seconds=0)` | Old expires immediately, new never expires |

## Cell Separators

Multi-value cells use these separators:

| CSV files | Excel files |
|-----------|-------------|
| Pipe `\|` for: recipients, share_assets, key_columns, notification, tags, recipient_ips | Comma `,` for: recipients, share_assets, key_columns, notification, tags, recipient_ips |

## Pipeline Fields Reference

| Field | NEW | UPDATE | DELETE | Description |
|-------|-----|--------|--------|-------------|
| `name_prefix` | Required | Required | — | Pipeline name prefix |
| `source_asset` | Required | Required | — | 3-tier source table name |
| `target_asset` | Required | Required | — | Target table name |
| `scd_type` | Required | Required | — | `1`, `2`, or `full_refresh` |
| `key_columns` | SCD2 only | SCD2 only | — | Comma-separated key columns |
| `serverless` | Required | Required | — | `true` or `false` |
| `continuous` | Optional | Optional | — | `true` for streaming (requires serverless) |
| `schedule_type` | Required | Optional | — | `cron` or `continuous` |
| `cron_expression` | If cron | If cron | — | Quartz cron expression |
| `timezone` | If cron | If cron | — | IANA timezone |
| `notification` | Optional | Optional | — | Replace notification list |
| `notification_to_add` | — | Optional | — | Append to existing list |
| `notification_to_remove_*` | — | Optional | — | Remove by notification type |
| `notification_type` | — | Optional | — | `start`, `failure`, `success` |
| `tags` | Optional | Optional | — | `key:value` pairs |
| `ext_catalog_name` | Optional | Optional | — | Pipeline-level catalog override |
| `ext_schema_name` | Optional | Optional | — | Pipeline-level schema override |
| `reuse` | Optional | Optional | — | `true` to attach existing pipeline |
| `full_refresh` | — | Optional | — | `true` to trigger full refresh after update |
| `schedule_action` | — | Optional | — | `remove` to unschedule job |

## Validation

After creating your Excel file, upload via the API:

```bash
curl -X POST "http://localhost:8000/workflow/sharepack/upload_and_validate" \
  -H "X-Workspace-URL: https://your-workspace.azuredatabricks.net" \
  -F "file=@sample_sharepack_new.xlsx"
```

## YAML Templates

Equivalent YAML templates are in `sharepack_templates/`:
- `sample_sharepack_new.yaml`
- `sample_sharepack_update.yaml`
- `sample_sharepack_delete.yaml`

See `SHARE_PACK_AUTHORING_GUIDE.md` for complete field reference.
