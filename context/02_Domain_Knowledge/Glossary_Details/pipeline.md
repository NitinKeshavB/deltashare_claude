# Pipeline

**Canonical name**: Pipeline
**Synonyms (use)**: DLT Pipeline (when distinguishing from Databricks Jobs)
**Synonyms (avoid)**: ETL, Workflow (the workflow domain is something else here)
**Domain**: Workflow — Provisioning

## Definition
A Databricks **Delta Live Tables (DLT)** pipeline that synchronizes a [Source Asset](source-asset.md) to a [Target Asset](target-asset.md). The target it produces is attached to the parent Share. Pipelines require **Change Data Feed (CDF)** to be enabled on the source.

## Business Rules
- **Default notification types**: `[failure, success]` when `notification_type` is not specified.
- **Notification migration**: notifications move between schedule and pipeline on continuous↔scheduled mode switches.
- **Tag migration**: same pattern as notifications.
- **Append-only**: notifications, tags MERGE with existing; never replace. Use `_to_remove` for removals.
- **Continuous mode**: created as serverless first → refresh → flip to continuous → delete schedule.
- **Cluster→serverless coercion**: continuous mode requires serverless; cluster pipelines auto-migrate, emitting `completion_warning_cluster_to_serverless_continuous`.
- **Cross-share sync**: pipeline field updates propagate to all sibling DB records, then Databricks re-read for drift detection.
- **Schedule removal**: `schedule: {action: remove}` sets `schedule_type = "PAUSED"` in DB (not `NONE`).
- **Polling**: 60-second interval, 3600-second timeout.
- **Revoke uses correct object type**: `_classify_assets_for_revoke()` reads the actual share to decide TABLE vs VIEW.
- **DLT spec supports** `on-update-success`, `on-update-failure`, `on-update-fatal-failure`, `on-flow-failure`. `on_start` lives on the schedule job, not the pipeline.

## Lifecycle / States
```
declare → preflight (target collision, source CDF) → create (serverless)
       → refresh → ready
       → [continuous] flip to continuous → delete schedule
       → updates: tags / notifications / schedule / compute / continuous toggle ↻
       → removal (Phase 0 by target, Phase 1 by source) → delete in Databricks → soft-delete row
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Business | `jobs/dbrx_pipelines.py` | SDK wrapper |
| Continuous helpers | `workflow/pipeline_continuous.py` | Detects continuous intent, cluster→serverless coercion |
| Notifications | `workflow/db/pipeline_notification_structured.py`, `pipeline_notification_recovery.py` | Structured dict in DB ↔ DLT spec converters |
| Orchestrator | `workflow/orchestrator/pipeline_flow.py` | `ensure_pipelines`, `delete_pipelines_for_removed_assets` |
| Repository | `workflow/db/repository_pipeline.py` | |
| API | `routes/routes_pipelines.py` | CRUD + preflight delete |
| Schema | `deltashare.pipelines` | SCD2 |

## Related Terms
- [Job](job.md): the non-DLT alternative.
- [Schedule Type](schedule-type.md), [Cross-Share Reuse](cross-share-reuse.md), [Target Asset](target-asset.md).

## Open Questions
- [ ] None.
