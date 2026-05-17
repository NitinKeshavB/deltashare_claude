# Schedule Type

**Canonical name**: Schedule Type
**Synonyms (use)**: —
**Synonyms (avoid)**: Trigger, Cadence
**Domain**: Workflow — Pipelines

## Definition
The schedule mode of a [Pipeline](pipeline.md). Enum lives in `workflow/enums.py::ScheduleType` and covers Databricks-side modes plus DB-side states for paused, deleted, and missing schedules:

- `CRON` — scheduled via cron expression.
- `CONTINUOUS` — pipeline runs continuously (serverless required).
- `PAUSED` — DB-side state for an explicitly paused/removed schedule.
- `DELETED` — DB-side state for a tombstoned schedule.
- `NO_SCHEDULE` — DB-side state for a pipeline with no schedule attached.

## Business Rules
- Switching `CRON ↔ CONTINUOUS`:
  - Tag and notification migration runs (between schedule and pipeline records).
  - Continuous mode is created as serverless first → refresh → flip to continuous → delete schedule.
  - Cluster compute is auto-coerced to serverless if continuous is requested (warning emitted).
- `schedule: {action: remove}` → DB `schedule_type = "PAUSED"` (not `NONE`, not `NO_SCHEDULE`).
- Rollback captures the `continuous` flag — mode switches are fully reversible on pre-refresh failure.

## Lifecycle / States
```
NO_SCHEDULE → CRON → CONTINUOUS ↻ → PAUSED ↻ → DELETED
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Enum | `workflow/enums.py::ScheduleType` | |
| Continuous helpers | `workflow/pipeline_continuous.py` | `pipeline_effective_continuous`, cluster→serverless coercion |
| Business | `jobs/dbrx_schedule.py` | Create / update cron / timezone / pause / unpause |
| Orchestrator | `workflow/orchestrator/pipeline_flow.py` | Mode-switch logic, schedule recovery |

## Related Terms
- [Pipeline](pipeline.md).

## Open Questions
- [ ] None.
