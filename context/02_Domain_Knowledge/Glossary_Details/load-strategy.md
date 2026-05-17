# Load Strategy

**Canonical name**: Load Strategy
**Synonyms (use)**: —
**Synonyms (avoid)**: Merge Mode, Sync Mode
**Domain**: Workflow — Jobs

## Definition
How a [Job](job.md) writes to its [Target Asset](target-asset.md). Three values: `scd1` (upsert), `scd2` (history tracking), `full_refresh` (drop + reload). Enum lives in `workflow/enums.py::LoadStrategy`.

## Business Rules
- **Auto-detection**: no `load_strategy` + no `key_columns`/`watermark_column` → `full_refresh`; `key_columns + watermark_column` → `scd1`.
- Changing the load strategy is a [Safe Upgrade](safe-upgrade.md) operation — creates a versioned Job (`_v2`); old Job deleted last; target table NEVER dropped.
- `scd1` and `scd2` require `key_columns` (and typically `watermark_column`); `full_refresh` ignores them.
- Schema-level Jobs default to `full_refresh`; per-object overrides via `object_overrides` can set `scd1`/`scd2`.

## Lifecycle / States
```
declared (or auto-detected) → applied to Job
                           → changed → Safe Upgrade (new versioned Job)
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Enum | `workflow/enums.py::LoadStrategy` | `scd1`, `scd2`, `full_refresh` |
| Auto-detect | `workflow/orchestrator/job_flow.py` | |
| Upgrade | `workflow/orchestrator/job_flow.py`, `workflow/db/db_persist.py::persist_jobs_to_db()` | |

## Related Terms
- [Job](job.md), [Safe Upgrade](safe-upgrade.md), [SCD Type 2](scd2.md).

## Open Questions
- [ ] None.
