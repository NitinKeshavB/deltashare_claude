# Safe Upgrade

**Canonical name**: Safe Upgrade
**Synonyms (use)**: —
**Synonyms (avoid)**: Migration, Cutover — too generic, hide the "old deleted last + target preserved" guarantees.
**Domain**: Workflow — Jobs

## Definition
The mechanism for changing a [Job](job.md)'s [Load Strategy](load-strategy.md). A new versioned Job (`_v2`, `_v3`, …) is created and run; the **old Job is deleted last**, only after the new Job is verified; the **Target Table is NEVER dropped** during the upgrade (compliance rule).

## Business Rules
- Triggered only by a load-strategy change. Compute switching (serverless ↔ cluster) uses in-place `jobs.update()` instead.
- New Job name carries a version suffix (`_v2`, `_v3`, …) so both Jobs can coexist briefly.
- New Job runs first; on FAILED initial run the upgrade does NOT complete and the old Job stays in place.
- Old Job is deleted **after** the new Job's run is verified — never before.
- Target Table is preserved across upgrades; SCD2 history on the table is retained.
- `repository_job.py` carries upgrade-tracking columns: `previous_job_name`, `previous_databricks_job_id`, `previous_load_strategy`, `upgrade_reason`.
- `persist_jobs_to_db()` is the orchestrator: inactivate old DB row → create new DB row → delete old Databricks Job.

## Lifecycle / States
```
v1 (active) → declare load_strategy change → create v2 in Databricks → run v2 → verified
           → persist v2 DB row (active) → inactivate v1 DB row → delete v1 in Databricks
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Orchestrator | `workflow/orchestrator/job_flow.py` | |
| Persist | `workflow/db/db_persist.py::persist_jobs_to_db()` | |
| Repository | `workflow/db/repository_job.py` | Upgrade-tracking columns |
| Schema | `deltashare.jobs` | |

## Related Terms
- [Job](job.md), [Load Strategy](load-strategy.md), [Target Asset](target-asset.md), [SCD Type 2](scd2.md).

## Open Questions
- [ ] None.
