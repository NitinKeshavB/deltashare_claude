# Share Pack Templates

Full reference templates for share pack configuration (YAML and Excel). Both formats use the **same validation** at upload: `validate_metadata` and `validate_sharepack_config` from the orchestrator.

## Strategies

| Strategy | Use Case | Config Format |
|----------|----------|---------------|
| **NEW** | Create shares, recipients, pipelines, and/or jobs from scratch | Full YAML with recipients, shares, pipelines/jobs |
| **UPDATE** | Modify existing resources (add/remove assets, update configs) | Full YAML; only specified sections changed |
| **DELETE** | Remove shares, recipients, and their pipelines/jobs | Name-only: `recipient: [names]`, `share: [names]` |

> **Pipelines vs Jobs:** Pipelines use DLT (require CDF on source). Jobs use merge incremental/full refresh (work with any table, view, or schema). A share can use both — each source asset must be in one or the other, not both.

For UPDATE strategy, use the **explicit approach** (`share_assets_to_add`, `share_assets_to_remove`, `target_assets_to_remove`) for safer incremental changes — see [SHARE_ASSETS_EXPLICIT_APPROACH.md](SHARE_ASSETS_EXPLICIT_APPROACH.md).

## YAML Templates

| File | Strategy | Description |
|------|----------|-------------|
| `sample_sharepack_new.yaml` | NEW | All recipient, share, and pipeline combinations including `reuse: true`, continuous, cluster/serverless |
| `sample_sharepack_update.yaml` | UPDATE | Explicit add/remove, `target_assets_to_remove`, schedule transitions, notification management, `reuse: true` |
| `sample_sharepack_delete.yaml` | DELETE | Name-only teardown with cross-share protection documentation |

### Mixed Pipeline + Job Templates (recommended for new shares)

| File | Strategy | Description |
|------|----------|-------------|
| `sample_new_mixed_pipelines_and_jobs.yaml` | NEW | D2O/D2D recipients, pipelines (SCD1/SCD2, custom catalog), jobs (full_refresh, SCD1, schema discovery), governance rules |
| `sample_update_mixed_pipelines_and_jobs.yaml` | UPDATE | Schedule changes, notification add/remove, asset removal (source + target), load strategy upgrade, schema job updates |
| `sample_delete_mixed_pipelines_and_jobs.yaml` | DELETE | Source-based removal, target-based removal, schema bulk delete, cross-share protection |

### Job-Only Templates (Databricks Merge Jobs)

| File | Strategy | Description |
|------|----------|-------------|
| `sample_new_shares_with_jobs.yaml` | NEW | Incremental (SCD1/SCD2), full refresh, schema discovery, object_overrides, cluster, reuse |
| `sample_update_shares_with_jobs.yaml` | UPDATE | Schedule, notifications, tags, compute switch, load strategy upgrade (_v2), asset add/remove |
| `sample_delete_shares_with_jobs.yaml` | DELETE | 3-tier removal, target-based, schema bulk with `delete_all: true`, cross-share protection |

## Excel Templates

### Mixed Pipeline + Job Excel Templates

| File | Strategy | Sheets | Description |
|------|----------|--------|-------------|
| `sample_new_mixed_pipelines_and_jobs.xlsx` | NEW | Metadata, Recipients, Shares, Pipelines, Jobs | D2O/D2D recipients, SCD1/SCD2 pipelines, full_refresh/SCD1/schema jobs |
| `sample_update_mixed_pipelines_and_jobs.xlsx` | UPDATE | Metadata, Recipients, Shares, Pipelines, Jobs | Schedule changes, notification add/remove, asset removal, job updates |
| `sample_delete_mixed_pipelines_and_jobs.xlsx` | DELETE | Metadata, Recipients, Shares | Source-based removal, target-based removal, recipient deletion |

### Excel Sheet Structure

| Sheet | Columns | Notes |
|-------|---------|-------|
| **Metadata** | Key, Value | key-value pairs (row per field) |
| **Recipients** | name, type, description, recipient_databricks_org, recipient_ips, token_expiry, token_rotation | IPs comma-separated |
| **Shares** | share_name, asset, recipient, ext_catalog_name, ext_schema_name, prefix_assetname, share_tags | Multiple rows per share (one per asset/recipient) |
| **Pipelines** | share_name, name_prefix, source_asset, target_asset, scd_type, key_columns, schedule_type, cron, timezone, serverless, notification, notification_type, tags, ext_catalog_name, ext_schema_name, reuse | Tags as `key:value` comma-separated |
| **Jobs** | share_name, job_name_prefix, source_asset, target_asset, scd_type, key_columns, watermark_column, schedule_cron, schedule_timezone, serverless, notification, notification_type, tags, ext_catalog_name, ext_schema_name, reuse | Schema jobs: leave target_asset empty |

## Key Features Covered

### Pipeline Features
- **`target_asset`**: Explicit target table name on every pipeline
- **`reuse: true`**: Attach existing Databricks pipeline to a share — auto-populates from DB (only `name_prefix`, `source_asset`, `reuse: true` required; provide `target_asset` when source has multiple pipelines)
- **`continuous: true`**: Streaming pipeline (requires `serverless: true`)
- **`cluster_config`**: Cluster compute (when `serverless: false`)
- **`notification_to_add` / `notification_to_remove`**: Incremental notification management (UPDATE)
- **`notification_type`**: Selective alerts (`start`, `failure`, `success`)
- **Schedule actions**: `schedule: continuous`, `schedule: {action: remove}`, cron transitions

### Job Features (Databricks Merge Jobs)
- **`scd_type`**: `1` (upsert/SCD1), `2` (history/SCD2), `full_refresh` (drop+reload). Auto-detected if omitted.
- **Schema discovery**: 2-tier `source_asset` auto-discovers all objects; one job per object (full_refresh default)
- **`object_overrides`**: Per-object incremental config within schema jobs (specific objects get scd1/scd2)
- **`reuse: true`**: Attach existing Databricks job to a share (cross-share reuse, no modifications)
- **Safe upgrade**: Load strategy changes create versioned job (_v2, _v3); target table NEVER dropped
- **Compute switching**: `serverless` ↔ `cluster_config` updated in-place (no new job)
- **`tags_to_remove`**: Explicit tag key removal (tags are append-only otherwise)
- **`delete_all: true`**: Required for schema bulk removal (2-tier `share_assets_to_remove`)
- **Naming**: Job = `{prefix}_{schema}_{object}`, Target = `{ext_cat}.{ext_sch}.{prefix_asset}_{object}`
- **Collision**: Reuse if target tracked in our DB; error if external table exists

### Share Features
- **`share_assets_to_remove`**: Remove by SOURCE asset name (no pipeline entry needed unless source has multiple pipelines)
- **`target_assets_to_remove`**: Remove by 3-tier TARGET name (surgical removal when source feeds multiple pipelines)
- **`share_assets_to_add`**: Auto-lookup pipeline from DB (follows `reuse: true` rules)
- **Cross-share protection**: Pipeline preserved when only one of its shares is deleted; target revoked from share, DB record soft-deleted

### Design Principles
- **Append-only**: `share_assets`, `recipients`, `notification` never remove existing values — only add. Use explicit `*_to_remove` fields for removal.
- **Governance**: Only TARGET assets are attached to shares (never source). Source assets are used for pipeline creation/lookup only.
- **Cross-share safe**: Databricks pipeline/job deleted only when last share reference is removed.
- **Pipeline-per-share**: Every share asset gets its own pipeline/job DB record; Databricks resource is shared across shares.
- **Compliance**: Target tables never dropped during upgrades; full SCD2 audit trail with `change_reason` on every DB version.

## Regenerating Excel Templates

From the `api_layer` directory (requires `openpyxl`):

```bash
python scripts/create_sample_excel.py
```

This creates all 3 `.xlsx` files with sheets: **Metadata**, **Recipients**, **Shares**, **Pipelines**, **Jobs** (DELETE only has Metadata, Recipients, Shares).

## Validation (YAML and Excel)

- **Parser**: Both YAML and Excel are parsed into `SharePackConfig` (Pydantic).
- **NEW/UPDATE**: Strict validation runs:
  - `validate_metadata(config["metadata"])` — workspace_url, servicenow, approver_status, etc.
  - `validate_sharepack_config(config)` — recipients, shares, pipelines/jobs, share_assets vs pipeline/job `source_asset` coverage, schedule for non-continuous pipelines.
- **DELETE**: Uses name-only config; `metadata.workspace_url` is required. Full share/pipeline validation is skipped.

Upload and provisioning use this validation; invalid files return 400 with a clear error.

## Validators (optional)

- `validate_yaml.py` — validate a YAML file.
- `validate_excel.py` — validate an Excel file (structure and content).

Usage: `python validate_yaml.py sample_sharepack_new.yaml`

## Complete Reference

See [SHARE_PACK_AUTHORING_GUIDE.md](SHARE_PACK_AUTHORING_GUIDE.md) for the full field reference, token behavior tables, and all validation rules.
