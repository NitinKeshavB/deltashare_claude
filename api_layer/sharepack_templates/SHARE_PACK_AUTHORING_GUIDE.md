# Share Pack Authoring Guide

Complete reference for authoring Share Pack YAML/Excel files for the **NEW**, **UPDATE**, and **DELETE** provisioning strategies.

---

## Table of Contents

1. [Overview](#overview)
2. [Metadata Section](#metadata-section)
3. [NEW Strategy](#new-strategy)
4. [UPDATE Strategy](#update-strategy)
5. [DELETE Strategy](#delete-strategy)
6. [Recipient Configuration](#recipient-configuration)
7. [Share Configuration](#share-configuration)
8. [Pipeline Configuration](#pipeline-configuration)
9. [Job Configuration](#job-configuration)
10. [Validation Rules](#validation-rules)
11. [Complete Examples](#complete-examples)

---

## Overview

| Strategy | Purpose | Config Format |
|----------|---------|---------------|
| **NEW** | Create shares, recipients, pipelines, and/or jobs from scratch | Full YAML with recipients, shares, pipelines/jobs |
| **UPDATE** | Modify existing resources selectively (add/remove assets, update configs) | Full YAML; only specified sections are changed |
| **DELETE** | Remove shares, recipients, and their pipelines/jobs | Name-only config: recipient names, share names |

> **Pipelines vs Jobs:** Pipelines use DLT (require CDF on source). Jobs use merge incremental/full refresh (work with any table, view, or schema). A share can use both — each source asset must be in one or the other, not both.

---

## Metadata Section

**Required for all strategies.** Use `metadata` (or `sharepack` at top level) with these fields:

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `workspace_url` | string | Yes | Databricks workspace URL (HTTPS) |
| `strategy` | string | No | `NEW` (default), `UPDATE`, or `DELETE` |
| `contact_email` | string | Yes | Contact email |
| `business_line` | string | Yes | Tenant/business line name |
| `delta_share_region` | string | Yes | `AM` or `EMEA` |
| `configurator` | string | Yes | AD group or comma-separated emails |
| `approver` | string | Yes | AD group or comma-separated emails |
| `executive_team` | string | Yes | AD group or comma-separated emails |
| `requestor` | string | Yes | Email of person submitting |
| `servicenow` | string | Yes | ServiceNow ticket number or link |
| `version` | string | No | Default `1.0` |
| `approver_status` | string | No | `approved`, `declined`, `request_more_info`, `pending` (default: `approved`) |
| `project_name` | string | No | Project name |
| `description` | string | No | Share pack description |
| `client` | string | No | Client name |
| `last_updated` | string | No | Last updated timestamp |
| `owner` | string | No | Owner |

---

## NEW Strategy

Creates all resources from scratch. Use when provisioning a new data sharing setup.

### Required Sections

- `metadata` (with `workspace_url`, `strategy: NEW` or omit strategy)
- At least one of: `recipient`, `share`

### Recipient Options (NEW)

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `name` | string | Yes | Unique recipient name |
| `type` | string | Yes | `D2D` or `D2O` |
| `recipient` | string | No | Recipient email (identification only) |
| `description` / `comment` | string | No | Recipient description |
| `recipient_databricks_org` | string | Yes (D2D) | Format: `cloud:region:uuid` (e.g. `azure:eastus:12345678-...`) |
| `recipient_ips` | list | No (D2O) | Complete list of IPs/CIDR (declarative) |
| `recipient_ips_to_add` | list | No (D2O) | IPs to add (explicit) |
| `recipient_ips_to_remove` | list | No (D2O) | IPs to remove (explicit) |
| `token_expiry` | int | No (D2O) | With `token_rotation=true`: grace period for old token (how long before it expires). With `token_rotation=false`: set/extend current token lifetime. Must be >= 1 day without rotation. Omit = no token changes. |
| `token_expiry_unit` | string | No (D2O) | Unit for `token_expiry`: `seconds`, `minutes`, `hours`, `days` (default: `days`) |
| `token_rotation` | bool | No (D2O) | When `true`: generate new never-expiring token; old token stays active for `token_expiry` grace period (or expires immediately if `token_expiry` is 0/omitted) |

### Share Options (NEW)

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `name` | string | Yes | Share name |
| `description` / `comment` | string | No | Share description |
| `share_assets` | list | No | Complete list of assets (declarative) |
| `share_assets_to_add` | list | No | Assets to add (explicit) |
| `share_assets_to_remove` | list | No | Assets to remove (explicit) |
| `recipients` | list | No | Complete list of recipient names (declarative) |
| `recipients_to_add` | list | No | Recipients to add (explicit) |
| `recipients_to_remove` | list | No | Recipients to remove (explicit) |
| `delta_share` | object | Yes (if pipelines) | Target workspace config |
| `pipelines` | list | No | Pipeline configs |

### Asset Format

- **Tables/Views:** `catalog.schema.table_name` or `catalog.schema.view_name`
- **Schemas:** `catalog.schema_name` (two-part)

---

## UPDATE Strategy

Modifies existing resources selectively. Only specified sections are changed; unspecified sections are left unchanged.

### Key Behaviors

- **Selective updates:** Only modifies resources present in the YAML
- **Explicit approach (recommended):** Use `share_assets_to_add`, `share_assets_to_remove`, `recipients_to_add`, `recipients_to_remove`
- **Pipeline cleanup:** Automatically deletes pipelines for removed assets; verifies pipelines for newly added assets
- **Rollback on failure:** Databricks changes are rolled back if any step fails
- **UPDATE cannot create new pipelines:** Only modifies existing ones. Use NEW strategy to create pipelines.

### Share Asset Approaches (UPDATE)

**Explicit (recommended):**
```yaml
share_assets_to_add:
  - catalog.schema.new_table
share_assets_to_remove:
  - catalog.schema.old_table
```

**Declarative:**
```yaml
share_assets:
  - catalog.schema.table1
  - catalog.schema.table2
```
*Warning:* Replaces ALL assets. Omitting an existing asset removes it.

**Mixed (declarative + add only):**
```yaml
share_assets:
  - catalog.schema.existing_table
share_assets_to_add:
  - catalog.schema.new_table
```

### Recipient Approaches (UPDATE)

**Explicit (required when removing recipients):**
```yaml
recipients_to_add:
  - new_recipient
recipients_to_remove:
  - old_recipient
```

Do **not** combine `recipients` with `recipients_to_remove` in the same share block — validation will fail. Use `recipients_to_add` for the recipients that should stay or be added, and `recipients_to_remove` for detachments.

**Declarative (append-only; cannot remove in the same block):**
```yaml
recipients:
  - recipient_a
  - recipient_b
```

### Recipient IP Approaches (UPDATE, D2O only)

**Explicit:**
```yaml
recipient_ips_to_add:
  - 192.168.1.0/24
  - 10.0.0.100
recipient_ips_to_remove:
  - 10.0.0.50
```

**Declarative:**
```yaml
recipient_ips:
  - 192.168.1.0/24
  - 10.0.0.100
```

---

## DELETE Strategy

Removes shares, recipients, and their pipelines. **Name-only config** — no full resource definitions.

### Required

- `metadata.workspace_url` (required)
- `metadata.strategy: DELETE`
- At least one of: `recipient`, `share`

### Recipient Format (DELETE)

List of names only:

```yaml
recipient:
  - recipient_name_1
  - recipient_name_2
```

Or with objects:
```yaml
recipient:
  - name: recipient_name_1
  - name: recipient_name_2
```

### Share Format (DELETE)

**Names only:**
```yaml
share:
  - share_name_1
  - share_name_2
```

**With optional explicit pipeline names:**
```yaml
share:
  - name: share_name_1
    pipelines: []   # All pipelines deleted automatically
  - name: share_name_2
    pipelines:
      - pipeline_prefix_1
      - pipeline_prefix_2
```

### Execution Order

1. **Pipelines** (unschedule + delete) — for each share
2. **Shares** — delete from Databricks
3. **Recipients** — delete from Databricks

### Pipeline Behavior (DELETE)

- **All pipelines for each share are always deleted**
- If `pipelines` is listed: those are deleted first; remaining pipelines are then deleted
- **Listing only some pipeline names does NOT preserve the rest** — unlisted pipelines are also deleted
- To avoid confusion: either list ALL pipeline names or omit `pipelines` entirely

### Discovery

- Uses DB records first
- Falls back to Databricks search by share name when no DB records exist

---

## Recipient Configuration

### D2D (Databricks-to-Databricks)

| Field | Required | Description |
|-------|----------|-------------|
| `name` | Yes | Unique recipient name |
| `type` | Yes | `D2D` |
| `recipient_databricks_org` | Yes | Format: `cloud:region:uuid` |
| `recipient` | No | Email for identification |
| `description` | No | Description |

*D2D does not support IP access lists.*

### D2O (Databricks-to-Open)

| Field | Required | Description |
|-------|----------|-------------|
| `name` | Yes | Unique recipient name |
| `type` | Yes | `D2O` |
| `recipient` | No | Email for identification |
| `description` | No | Description |
| `recipient_ips` | No | Complete IP list (declarative) |
| `recipient_ips_to_add` | No | IPs to add (explicit) |
| `recipient_ips_to_remove` | No | IPs to remove (explicit) |
| `token_expiry` | No | With rotation: grace period for old token. Without rotation: set/extend current token lifetime (>= 1 day). |
| `token_expiry_unit` | No | Unit for `token_expiry`: `seconds`, `minutes`, `hours`, `days` (default: `days`) |
| `token_rotation` | No | When `true`: generate new never-expiring token; old token gets `token_expiry` grace period |

---

## Share Configuration

### DeltaShareConfig (required when pipelines present)

| Field | Required | Description |
|-------|----------|-------------|
| `ext_catalog_name` | Yes | Target catalog name |
| `ext_schema_name` | Yes | Target schema name |
| `tags` | No | List of tags |

---

## Pipeline Configuration

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `name_prefix` | string | Yes | Pipeline name prefix (pipeline = `{prefix}_{asset}`) |
| `source_asset` | string | Yes | Source table: `catalog.schema.table` |
| `target_asset` | string | No | Target table name |
| `description` / `comment` | string | No | Pipeline description |
| `schedule` | object/string | Yes | `{cron, timezone}`, `"continuous"`, `{action: remove}`, or `{action: pause}` |
| `notification` | list | No | Email/AD group list |
| `tags` | dict | No | Key-value tags |
| `serverless` | bool | No | Use serverless compute (default: false) |
| `scd_type` | string | No | `1`, `2`, or `full_refresh` (default: `2`) |
| `key_columns` | string | Yes (SCD2) | Comma-separated key columns |
| `ext_catalog_name` | string | No | Override target catalog |
| `ext_schema_name` | string | No | Override target schema |
| `reuse` | bool | No | Attach existing Databricks pipeline for this share only (no Databricks changes); new workflow DB row **clones** persisted columns from an existing sibling row (same Databricks pipeline id)—cluster config, notifications, tags, SCD fields, pre-continuous snapshot, etc.—while **job id, cron, and timezone** are taken from the **live** workspace schedule |

### Schedule Format

**Cron:**
```yaml
schedule:
  cron: "0 0 12 * * ?"
  timezone: "America/New_York"
```

**Continuous:**
```yaml
schedule: "continuous"
```

**Remove schedule jobs in Databricks** (pipeline remains; workflow DB `schedule_type` = `DELETED`, last cron/timezone retained when known):
```yaml
schedule:
  action: remove
```

**Pause the Databricks schedule** (cron retained on the job; DB `schedule_type` = `PAUSED`). If no schedule job exists, DB may show `NO_SCHEDULE` and provisioning adds a warning.
```yaml
schedule:
  action: pause
```

### Continuous mode: notifications and tags

When you move a pipeline from a **cron schedule** to **`continuous: true`** (or `schedule: continuous`), schedule **job** notification recipients are **migrated onto the pipeline** using **per-channel** lists (`on_success`, `on_failure`, `on_start`). Use **`notification_to_remove`** with keys such as `on_success` to remove addresses from **that channel only**; other channels keep their recipients.

**Databricks vs database:** DLT **pipeline** notifications do **not** include **start** alerts in the API the same way Jobs do. The share-pack flow still persists **`on_start`** in the **workflow database** so those recipients are not lost and can be restored when you switch back to a **scheduled** pipeline.

For **`reuse: true`**, each share gets its own `pipeline_id` row: fields are copied from an existing DB row for that pipeline where possible, **schedule identifiers** come from the live Jobs schedule, **live** continuous/serverless flags drive `schedule_type`, and **tags** merge pipeline GET, sibling row, then schedule job tags (schedule wins on duplicate keys). If no sibling row exists yet, the row is built from Databricks only (same as prior behavior).

---

## Job Configuration

Jobs provide **merge incremental** (SCD1/SCD2) and **full refresh** data sync using Databricks Jobs.
Unlike pipelines, jobs do **not** require Change Data Feed (CDF) on the source — they work with tables, views, and entire schemas.

A share can have **both** `pipelines` and `jobs` sections, but each source asset must be covered by exactly one mechanism (not both).

### Job Fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `job_name_prefix` | string | Yes | Job name prefix (job = `{prefix}_{schema}_{object}`) |
| `source_asset` | string | Yes | 2-tier (`catalog.schema`) or 3-tier (`catalog.schema.table`) |
| `target_asset` | string | No | Override target table name (defaults to source object name) |
| `description` / `comment` | string | No | Job description |
| `scd_type` | string | No | `1`, `2`, or `full_refresh` (auto-detected if omitted; matches pipeline convention) |
| `key_columns` | string | Required for scd1/scd2 | Comma-separated primary key columns |
| `watermark_column` | string | Required for scd1/scd2 | Sequence-by column for incremental loads |
| `object_overrides` | list | No | Per-object config for schema-level jobs (see below) |
| `schedule` | object | No | `{cron, timezone}` or `{action: remove}` / `{action: pause}` (both **pause** the Databricks job schedule only; cron/timezone stay in the DB; email warns that the trigger was not deleted) |
| `notification` | list | No | Email/AD group list (APPEND-ONLY) |
| `notification_type` | list | No | Event types: `[start, failure, success]` (default: `[failure, success]`) |
| `notification_to_add` | list | No | Append emails (UPDATE strategy) |
| `notification_to_remove` | dict | No | Remove by type: `{on_failure: [...]}` |
| `tags` | dict | No | Key-value tags (APPEND-ONLY) |
| `tags_to_remove` | list | No | Tag keys to remove |
| `serverless` | bool | No | Serverless compute (default: `true`) |
| `cluster_config` | dict | No | Cluster config when `serverless: false` |
| `ext_catalog_name` | string | No | Override target catalog (falls back to `delta_share` config) |
| `ext_schema_name` | string | No | Override target schema |
| `reuse` | bool | No | Attach existing Databricks job (no modifications) |

### Load Strategy Auto-Detection

| Source Asset | key_columns | watermark_column | scd_type | Result |
|-------------|-------------|------------------|---------------|--------|
| 3-tier | provided | provided | `scd1`/`scd2` | Merge Incremental |
| 3-tier | provided | provided | omitted | Merge Incremental (defaults to `scd1`) |
| 3-tier | NOT provided | NOT provided | omitted | Full Refresh |
| 3-tier | NOT provided | NOT provided | `full_refresh` | Full Refresh |
| 2-tier (schema) | N/A | N/A | omitted | Full Refresh for each discovered object |

### Schema Discovery (2-tier source_asset)

When `source_asset` is 2-tier (e.g., `main_catalog.finance`), the system auto-discovers all tables and views:

```yaml
jobs:
  - job_name_prefix: finance_sync
    source_asset: main_catalog.finance     # 2-tier = auto-discover
    schedule:
      cron: "0 0 4 * * ?"
      timezone: "UTC"
    # Creates one full_refresh job per object found in the schema
```

Use `object_overrides` to make specific objects use incremental instead of full refresh:

```yaml
jobs:
  - job_name_prefix: finance_sync
    source_asset: main_catalog.finance
    object_overrides:
      - name: main_catalog.finance.revenue_summary
        scd_type: "2"
        key_columns: "txn_id"
        watermark_column: "updated_at"
    schedule:
      cron: "0 0 4 * * ?"
      timezone: "UTC"
```

### Job Naming

```
Job name:   {job_name_prefix}_{schema}_{object_name}
Target:     {ext_catalog}.{ext_schema}.{prefix_assetname}_{object_name}

Example:
  job_name_prefix: orders_sync
  source_asset: main_catalog.sales.customer_orders
  Job name: orders_sync_sales_customer_orders
  Target:   tgt_catalog.tgt_schema.ds_customer_orders  (with prefix_assetname: ds_)
```

### Safe Upgrade (Load Strategy Change)

When an UPDATE pack changes the load strategy (e.g., `full_refresh` -> `scd2`):

1. New versioned job created (`_v2`, `_v3` suffix)
2. New job runs against the **same target table** (never dropped)
3. If new job succeeds: old job inactivated in DB, then deleted from Databricks
4. If new job fails: old job keeps running, user gets WARNING

**Target tables are NEVER dropped during upgrades** (compliance rule).

### Removal

```yaml
# Remove by source name (3-tier):
share_assets_to_remove:
  - main_catalog.sales.customer_orders

# Remove by target name (precise, use for disambiguation):
target_assets_to_remove:
  - tgt_catalog.tgt_schema.ds_customer_orders

# Remove entire schema (requires confirmation):
share_assets_to_remove:
  - main_catalog.finance            # 2-tier
delete_all: true                    # Required for schema bulk removal
```

### Templates

- `sample_new_shares_with_jobs.yaml` — Full NEW examples
- `sample_update_shares_with_jobs.yaml` — UPDATE examples
- `sample_delete_shares_with_jobs.yaml` — DELETE examples

---

## Validation Rules

### Share Assets

- No overlap: asset cannot be in both `share_assets_to_add` and `share_assets_to_remove`
- Cannot mix: `share_assets` (declarative) with `share_assets_to_remove` (explicit)
- Can mix: `share_assets` with `share_assets_to_add`

### Recipients

- No overlap: recipient cannot be in both `recipients_to_add` and `recipients_to_remove`
- Forbidden combination: **`recipients` and `recipients_to_remove` cannot appear together** on the same share (even when the lists do not overlap). Use **`recipients_to_add`** instead of `recipients` when you need `recipients_to_remove`

### Recipient IPs (D2O)

- No overlap: IP cannot be in both `recipient_ips_to_add` and `recipient_ips_to_remove`

### Desired State (UPDATE)

```python
desired_assets = (current_assets | assets_to_add) - assets_to_remove
desired_recipients = (current_recipients | recipients_to_add) - recipients_to_remove
```

---

## D2O Token Expiration and Rotation

D2O recipients use TOKEN authentication. Token lifecycle is controlled by `token_expiry`, `token_expiry_unit`, and `token_rotation`.

### Databricks APIs Used

**`rotate_recipient_token(expire_in_seconds)`** — Rotation API
- Sets `expire_in_seconds` on the **current** active token (grace period for the customer to switch)
- Always generates a **new** token that **never expires**
- `expire_in_seconds=0` → current token expires immediately
- Max 2 active tokens at any time

**`update_recipient_expiration_time(expiration_time_in_days)`** — Expiry API
- Extends or shortens the life of the **current** token — no new token generated
- `expiration_time_in_days` must be >= 1
- Once a token expires it cannot be reactivated

### Token Behavior by Strategy

**NEW strategy** (recipient just created — no existing token to rotate from):

| `token_rotation` | `token_expiry` | SDK Call | Result |
|-------------------|----------------|----------|--------|
| omitted | omitted | None | Token never expires (Databricks default) |
| `false` | `30` | `update_expiration_time(30d)` | Current token expires in 30 days |
| `false` | `0` | None | Token never expires (no rotation needed, nothing to expire) |
| `true` | `30` | `update_expiration_time(30d)` | Current token expires in 30 days; `token_rotation=true` stored for future scheduling |
| `true` | `0` or omitted | None | Token never expires; `token_rotation=true` stored for future scheduling |

> On NEW creation there is no old token to rotate from, so `rotate_token` is never called.
> `token_expiry > 0` uses `update_expiration_time` on the freshly created token.

**UPDATE strategy** (existing recipient with active token in use):

| `token_rotation` | `token_expiry` | SDK Call | Result |
|-------------------|----------------|----------|--------|
| omitted | omitted | None | No changes; carry forward existing values |
| `false` | `30` | `update_expiration_time(30d)` | Current token set to expire in 30 days |
| `false` | `0` | `rotate_token(expire_in_seconds=0)` | Old token expires immediately, new token never expires (implicit rotation) |
| `true` | `30` | `rotate_token(expire_in_seconds=30d)` | Old token stays active 30 days (grace), new token never expires |
| `true` | `0` or omitted | `rotate_token(expire_in_seconds=0)` | Old token expires immediately, new token never expires |

**DELETE strategy:** Tokens are revoked when the recipient is deleted.

### Database Tracking

| Table | Column | Meaning |
|-------|--------|---------|
| `recipients` | `token_expiry_days` | Configured rotation/expiry interval (from YAML) |
| `recipients` | `token_rotation` | Whether rotation is enabled |
| `recipients` | `token_expires_on` | When the active token expires. With rotation: `9999-12-31` (new token never expires). Without rotation: `now + token_expiry`. |
| `recipient_activation_tokens` | `token_expiry_in_databricks` | Actual expiry timestamp from Databricks (synced daily) |
| `recipient_activation_tokens` | `old_token_expires_at` | When the previous (rotated-out) token expires (grace period end) |
| `recipient_activation_tokens` | `token_status` | `ACTIVE`, `ROTATED`, `REVOKED`, `EXPIRED` |

### Example: Rotate with 30-day grace period

```yaml
recipient:
  - name: external_client
    type: D2O
    token_expiry: 30
    token_rotation: true
```

Result: Old token stays active for 30 days (grace period for customer to switch). New token generated — never expires. Database: `token_expires_on = 9999-12-31`, `old_token_expires_at = now + 30 days`.

### Example: Set expiry without rotation

```yaml
recipient:
  - name: external_client
    type: D2O
    token_expiry: 90
    token_rotation: false
```

Result: Current token's lifetime set to 90 days from now. No new token generated. Database: `token_expires_on = now + 90 days`.

### Example: Immediate rotation (no grace period)

```yaml
recipient:
  - name: external_client
    type: D2O
    token_rotation: true
```

Result: Old token expires immediately. New token generated — never expires.

### Example: Sub-day grace period

```yaml
recipient:
  - name: external_client
    type: D2O
    token_expiry: 12
    token_expiry_unit: hours
    token_rotation: true
```

Result: Old token stays active for 12 hours (grace). New token generated — never expires.

---

## Complete Examples

### NEW Strategy - Full Provisioning

```yaml
metadata:
  version: "1.0"
  strategy: "NEW"
  workspace_url: "https://adb-xxx.azuredatabricks.net"
  contact_email: "data.team@company.com"
  business_line: "Data Engineering"
  delta_share_region: "AM"
  configurator: "data-engineering-team"
  approver: "data-governance"
  executive_team: "data-leadership"
  requestor: "user@company.com"
  servicenow: "REQ123456"

recipient:
  - name: partner_company
    type: D2D
    recipient_databricks_org: "azure:eastus:12345678-1234-1234-1234-123456789012"
    description: "Partner company recipient"

  - name: external_client
    type: D2O
    description: "External client"
    recipient_ips_to_add:
      - "192.168.1.0/24"
      - "10.0.0.100"
    token_expiry: 90           # Old token stays active 90 days (grace period)
    token_rotation: true       # Rotate: new token never expires

share:
  - name: analytics_share
    description: "Shared analytics data"
    share_assets_to_add:
      - catalog.schema.sales_table
      - catalog.schema.customer_view
    recipients_to_add:
      - partner_company
      - external_client
    delta_share:
      ext_catalog_name: customer_analytics
      ext_schema_name: shared_data
      tags:
        - analytics
    pipelines:
      - name_prefix: "scd2"
        source_asset: "catalog.bronze.raw_sales"
        key_columns: "sale_id,timestamp"
        scd_type: "2"
        schedule:
          cron: "0 0 6 * * ?"
          timezone: "UTC"
        notification:
          - "team@company.com"
        serverless: true
```

### UPDATE Strategy - Incremental Changes

```yaml
metadata:
  strategy: "UPDATE"
  workspace_url: "https://adb-xxx.azuredatabricks.net"
  contact_email: "data.team@company.com"
  business_line: "Data Engineering"
  delta_share_region: "AM"
  configurator: "data-engineering-team"
  approver: "data-governance"
  executive_team: "data-leadership"
  requestor: "user@company.com"
  servicenow: "REQ123457"

recipient:
  - name: new_partner
    type: D2D
    recipient_databricks_org: "azure:eastus:aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    description: "New partner added in Q2"

share:
  - name: analytics_share
    share_assets_to_add:
      - catalog.schema.transactions_2024_q2
      - catalog.schema.metrics_2024_q2
    share_assets_to_remove:
      - catalog.schema.transactions_2023_q4
    recipients_to_add:
      - new_partner
    recipients_to_remove:
      - old_partner
```

### DELETE Strategy - Teardown

```yaml
metadata:
  strategy: "DELETE"
  workspace_url: "https://adb-xxx.azuredatabricks.net"
  contact_email: "data.team@company.com"
  business_line: "Data Engineering"
  delta_share_region: "AM"
  configurator: "data-engineering-team"
  approver: "data-governance"
  executive_team: "data-leadership"
  requestor: "user@company.com"
  servicenow: "REQ123458"

recipient:
  - external_client
  - partner_company

share:
  - analytics_share
  - name: sales_share
    pipelines:
      - scd2_sales
      - scd2_customers
```

---

## Quick Reference

| Strategy | Recipient | Share | Pipelines |
|----------|-----------|-------|-----------|
| **NEW** | Full config (name, type, D2D/D2O options) | Full config (assets, recipients, delta_share, pipelines) | Full config |
| **UPDATE** | Full or partial (only changed fields) | Full or partial (explicit add/remove preferred) | Update existing only |
| **DELETE** | Names only | Names only, optional `pipelines: [names]` | All deleted per share |

---

**See also:** [Share Assets - Explicit Approach](SHARE_ASSETS_EXPLICIT_APPROACH.md) for detailed explicit vs declarative guidance.
