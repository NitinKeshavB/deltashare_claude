# Job

**Canonical name**: Job
**Synonyms (use)**: Databricks Job, Sync Job
**Synonyms (avoid)**: Task (Databricks term for a sub-step of a Job), Cron
**Domain**: Workflow — Provisioning

## Definition
A Databricks Job that runs **merge incremental** (SCD1/SCD2) or **full-refresh** logic to sync a [Source Asset](source-asset.md) to a [Target Asset](target-asset.md). One Job per Target Asset. Unlike a [Pipeline](pipeline.md), a Job does **not** require CDF on the source.

## Business Rules
- **[Load Strategy](load-strategy.md) auto-detection**: no `load_strategy` + no `key_columns`/`watermark` → `full_refresh`; `key_columns + watermark_column` → `scd1`.
- **Schema discovery**: 2-tier source → auto-discover all objects, one Job per object (`full_refresh` default).
- **Schema + pipeline coexistence**: schema-level Jobs auto-skip objects already covered by a Pipeline in the same Share (at upload time via `parser_factory` and at provisioning time via `_prepare_job_specs`).
- **`object_overrides`**: per-object incremental config inside a schema-level Job (selected objects get `scd1`/`scd2`, rest stay `full_refresh`).
- **Job naming**: `{job_name_prefix}_{schema}_{object_name}` (e.g., `orders_sync_sales_orders`).
- **Target collision preflight**: checks active **and** soft-deleted DB rows; cross-share target ownership validated.
- **Cross-type validation**: a Job and Pipeline cannot share a full 3-tier target (different catalog/schema with same name is fine).
- **[Safe Upgrade](safe-upgrade.md)** on load strategy change: new versioned Job (`_v2`, `_v3`) created → run → verified → old deleted last. Target tables NEVER dropped during upgrade.
- **Compute switching** (serverless ↔ cluster): in-place `jobs.update()`, no new Job.
- **Notifications/tags**: append-only with `_to_add` / `_to_remove` semantics.
- **Carry-forward**: unspecified UPDATE fields keep existing values (never wiped).
- **Initial run**: every new Job runs immediately; FAILED initial run → `COMPLETED_WITH_WARNINGS` (Job stays, user notified). Status updated in-place (no SCD2 version for PENDING→COMPLETED).
- **Polling**: 60-second interval, 3600-second timeout.
- **Schema removal** with 2-tier requires `delete_all: true`.
- **Ambiguity**: same source + multiple targets → disambiguate via `target_asset` or ERROR with `target_assets_to_remove` suggestion.
- **[Cross-Share Reuse](cross-share-reuse.md)** (`reuse: true`): attach existing Job from any Share; no modifications, protected on delete; tie-break prefers row on current `share_id`, then matching `target_asset`, else ERROR.
- **Immutable on UPDATE**: `source_asset` and `target_asset`.
- **Removal cleanup**: no cross-share → delete target table + revoke + delete Job + soft-delete row. Cross-share → revoke from THIS share only + soft-delete this share's row.

## Lifecycle / States
```
declare → preflight (target, cross-share, cross-type) → create
       → initial run (sync) → ready
       → upgrade (load_strategy change): _v2 created → verified → _v1 deleted
       → updates: tags / notifications / schedule / compute ↻
       → removal (Phase 0 by target, Phase 1 by source) → cleanup
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Business | `jobs/dbrx_jobs.py` | SDK wrapper (`create`, `run_now`, `update`, `delete`) |
| Orchestrator | `workflow/orchestrator/job_flow.py` | `ensure_jobs`, `delete_jobs_for_removed_assets`, target collision validation |
| Schema expansion | `workflow/parsers/parser_factory.py::expand_schema_jobs_at_upload()` | |
| Repository | `workflow/db/repository_job.py` | SCD2 + upgrade tracking columns |
| Persist | `workflow/db/db_persist.py::persist_jobs_to_db()` | Upgrade orchestration (inactivate old + create new + delete old DB job) |
| Schema | `deltashare.jobs` | Compliance cols: `source_schema`, `initial_run_status/at/error`, `previous_job_name/databricks_job_id/load_strategy`, `upgrade_reason` |

## Related Terms
- [Pipeline](pipeline.md): the DLT alternative.
- [Load Strategy](load-strategy.md), [Safe Upgrade](safe-upgrade.md), [Cross-Share Reuse](cross-share-reuse.md), [Target Asset](target-asset.md).

## Open Questions
- [ ] None.
