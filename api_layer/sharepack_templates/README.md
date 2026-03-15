# Share Pack Templates

Full reference templates for share pack configuration (YAML and Excel). Both formats use the **same validation** at upload: `validate_metadata` and `validate_sharepack_config` from the orchestrator.

## Strategies

| Strategy | Use Case | Config Format |
|----------|----------|---------------|
| **NEW** | Create shares, recipients, pipelines from scratch | Full YAML with recipients, shares, pipelines |
| **UPDATE** | Modify existing resources (add/remove assets, update configs) | Full YAML; only specified sections changed |
| **DELETE** | Remove shares, recipients, and their pipelines | Name-only: `recipient: [names]`, `share: [names]` |

For UPDATE strategy, use the **explicit approach** (`share_assets_to_add`, `share_assets_to_remove`, `target_assets_to_remove`) for safer incremental changes — see [SHARE_ASSETS_EXPLICIT_APPROACH.md](SHARE_ASSETS_EXPLICIT_APPROACH.md).

## YAML Templates

| File | Strategy | Description |
|------|----------|-------------|
| `sample_sharepack_new.yaml` | NEW | All recipient, share, and pipeline combinations including `reuse: true`, continuous, cluster/serverless |
| `sample_sharepack_update.yaml` | UPDATE | Explicit add/remove, `target_assets_to_remove`, schedule transitions, notification management, `reuse: true` |
| `sample_sharepack_delete.yaml` | DELETE | Name-only teardown with cross-share protection documentation |

## Excel Templates

| File | Strategy | Description |
|------|----------|-------------|
| `sample_sharepack_new.xlsx` | NEW | Full config with all recipient/share/pipeline combinations |
| `sample_sharepack_update.xlsx` | UPDATE | Incremental changes, `target_assets_to_remove`, notification_to_add/remove, schedule actions |
| `sample_sharepack_delete.xlsx` | DELETE | Name-only config for teardown |

## Key Features Covered

### Pipeline Features
- **`target_asset`**: Explicit target table name on every pipeline
- **`reuse: true`**: Attach existing Databricks pipeline to a share — auto-populates from DB (only `name_prefix`, `source_asset`, `reuse: true` required; provide `target_asset` when source has multiple pipelines)
- **`continuous: true`**: Streaming pipeline (requires `serverless: true`)
- **`cluster_config`**: Cluster compute (when `serverless: false`)
- **`notification_to_add` / `notification_to_remove`**: Incremental notification management (UPDATE)
- **`notification_type`**: Selective alerts (`start`, `failure`, `success`)
- **Schedule actions**: `schedule: continuous`, `schedule: {action: remove}`, cron transitions

### Share Features
- **`share_assets_to_remove`**: Remove by SOURCE asset name (no pipeline entry needed unless source has multiple pipelines)
- **`target_assets_to_remove`**: Remove by 3-tier TARGET name (surgical removal when source feeds multiple pipelines)
- **`share_assets_to_add`**: Auto-lookup pipeline from DB (follows `reuse: true` rules)
- **Cross-share protection**: Pipeline preserved when only one of its shares is deleted; target revoked from share, DB record soft-deleted

### Design Principles
- **Append-only**: `share_assets`, `recipients`, `notification` never remove existing values — only add. Use explicit `*_to_remove` fields for removal.
- **Governance**: Only TARGET assets are attached to shares (never source). Source assets are used for pipeline creation/lookup only.
- **Cross-share safe**: Databricks pipeline deleted only when last share reference is removed.
- **Pipeline-per-share**: Every share asset gets its own pipeline DB record; Databricks pipeline is shared across shares.

## Regenerating Excel Templates

From the `api_layer` directory (requires `openpyxl`):

```bash
python scripts/create_sample_excel.py
```

This creates all 3 `.xlsx` files with sheets: **Metadata**, **Recipients**, **Shares**, **Pipelines** (DELETE only has Metadata, Recipients, Shares).

## Validation (YAML and Excel)

- **Parser**: Both YAML and Excel are parsed into `SharePackConfig` (Pydantic).
- **NEW/UPDATE**: Strict validation runs:
  - `validate_metadata(config["metadata"])` — workspace_url, servicenow, approver_status, etc.
  - `validate_sharepack_config(config)` — recipients, shares, pipelines, share_assets vs `source_asset`, schedule for non-continuous pipelines.
- **DELETE**: Uses name-only config; `metadata.workspace_url` is required. Full share/pipeline validation is skipped.

Upload and provisioning use this validation; invalid files return 400 with a clear error.

## Validators (optional)

- `validate_yaml.py` — validate a YAML file.
- `validate_excel.py` — validate an Excel file (structure and content).

Usage: `python validate_yaml.py sample_sharepack_new.yaml`

## Complete Reference

See [SHARE_PACK_AUTHORING_GUIDE.md](SHARE_PACK_AUTHORING_GUIDE.md) for the full field reference, token behavior tables, and all validation rules.
