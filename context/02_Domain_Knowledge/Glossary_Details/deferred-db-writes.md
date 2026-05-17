# Deferred DB Writes

**Canonical name**: Deferred DB Writes
**Synonyms (use)**: —
**Synonyms (avoid)**: Two-Phase Commit (different semantics — there is no 2PC coordinator), Saga (the orchestrator owns rollback, not the steps).
**Domain**: Workflow — Provisioning

## Definition
The orchestrator persistence pattern: every `ensure_*` flow (`ensure_recipients`, `ensure_shares`, `ensure_pipelines`, `ensure_jobs`) does **Databricks-only operations** first. Database persistence runs in `workflow/db/db_persist.py` only after every Databricks step in the run has succeeded.

Mutable `rollback_list` and `db_entries` lists are passed into each flow; they are owned by the orchestrator entry point. On failure, the orchestrator has full visibility into what was created and is responsible for rolling back every entry on the `rollback_list`.

## Business Rules
- DB writes happen exactly once per Share Pack run, at the end.
- `db_persist.py::persist_jobs_to_db()` additionally handles upgrade tracking (old job inactivation + new job creation + old Databricks job deletion).
- If any `ensure_*` step fails, the orchestrator runs `rollback_list` in **LIFO** order and skips persistence entirely.
- Direct API routes (`routes_share.py`, `routes_recipient.py`, `routes_pipelines.py`) use a different pattern — [Databricks-First Sync with Retry](../../07_Code_Patterns/Backend_Patterns/Patterns/B-007-databricks-first-sync.md) (B-007) — because there is no orchestrator there.

## Lifecycle / States
```
orchestrator entry → ensure_recipients (DBricks) → rollback_list/db_entries appended
                  → ensure_shares (DBricks)      → ...
                  → ensure_pipelines (DBricks)   → ...
                  → ensure_jobs (DBricks)        → ...
                  → ALL OK? → db_persist (DB writes happen here, once)
                            → status_tracker.complete()
                  → ANY FAIL? → rollback (LIFO) → status_tracker.fail()  (no DB writes)
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Orchestrators | `workflow/orchestrator/provisioning.py`, `provisioning_update.py`, `provisioning_delete.py` | Own `rollback_list` + `db_entries` |
| Flows | `workflow/orchestrator/recipient_flow.py`, `share_flow.py`, `pipeline_flow.py`, `job_flow.py` | `ensure_*` accept the mutable lists |
| Persistence | `workflow/db/db_persist.py` | Final DB write step |

## Related Terms
- [Share Pack](share-pack.md), [Strategy](strategy.md), [SCD Type 2](scd2.md), [Safe Upgrade](safe-upgrade.md).

## Open Questions
- [ ] Whether to introduce true transactional boundaries across Databricks ops (currently best-effort rollback).
