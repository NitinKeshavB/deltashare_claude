# B-005: Deferred DB Writes

**State**: stable
**Language**: Python 3.12+
**Layer**: Workflow / Orchestrator

## Intent
Every `ensure_*` flow does **Databricks-only** operations. Database persistence runs in `workflow/db/db_persist.py` only after every Databricks step in the run succeeds. On any failure, the DB is left untouched.

This pattern is **the** correctness invariant of the workflow system — it prevents the most damaging error class (Databricks succeeded but DB lost the truth, or DB succeeded for a Databricks op that later rolled back).

## When to use
- Every orchestrator entry point: `provisioning.py`, `provisioning_update.py`, `provisioning_delete.py`.

## When NOT to use
- Direct API routes use [B-007 Databricks-First Sync with Retry](B-007-databricks-first-sync.md) instead — they have no orchestrator wrapper, so the sync happens inline and is best-effort with a response header.

## Structure
```
orchestrator entry (provisioning.py)
  ├── rollback_list: list[RollbackEntry] = []   # owned by orchestrator
  ├── db_entries:   list[DbEntry]       = []    # owned by orchestrator
  ├── ensure_recipients(..., rollback_list, db_entries)   # mutates the lists
  ├── ensure_shares(..., rollback_list, db_entries)
  ├── ensure_pipelines(..., rollback_list, db_entries)
  ├── ensure_jobs(..., rollback_list, db_entries)
  ├── if any raised → run rollback_list (LIFO) → status_tracker.fail()  (NO DB writes)
  └── else            → db_persist.persist_all(db_entries)             → status_tracker.complete()
```

## Key invariants
- [ ] No `repository.upsert()` / `repository.create()` call inside any `ensure_*` flow.
- [ ] All persistence funnels through `db_persist.py` and runs exactly once per run.
- [ ] `persist_jobs_to_db()` additionally orchestrates [Safe Upgrade](../../../02_Domain_Knowledge/Glossary_Details/safe-upgrade.md): old job inactivated → new job created → old Databricks job deleted last.
- [ ] Rollback is run **only when persistence has not started** — once `db_persist.py` is running, treat partial DB success as a separate failure mode.

## Example (minimal)
```python
async def run(parsed, ...):
    rollback_list, db_entries = [], []
    try:
        await ensure_recipients(parsed, w_client, rollback_list, db_entries)
        await ensure_shares(parsed, w_client, rollback_list, db_entries)
        await ensure_pipelines(parsed, w_client, rollback_list, db_entries)
        await ensure_jobs(parsed, w_client, rollback_list, db_entries)
    except Exception as e:
        for r in reversed(rollback_list):
            try: r.undo(w_client)
            except Exception: log.error(...)
        await status_tracker.fail(reason=str(e))
        raise
    await db_persist.persist_all(pool, db_entries)
    await status_tracker.complete()
```

## Test strategy
- Per-flow unit tests: pass in pre-built `rollback_list`/`db_entries`; assert what each flow appends.
- Orchestrator-level test: inject a fault into `ensure_pipelines`; assert `db_persist` is **never** called and `rollback_list` is fully run in LIFO order.

## Related patterns
- B-004 Workflow Strategy Orchestrator (the caller).
- B-006 Centralized Rollback (the rollback half of this pattern).
- D-001 SCD Type 2 Repository (the persistence target).
- D-004 In-Place Status Update (status writes are exempt from the deferred rule).
