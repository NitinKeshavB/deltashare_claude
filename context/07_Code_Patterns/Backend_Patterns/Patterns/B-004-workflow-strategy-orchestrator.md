# B-004: Workflow Strategy Orchestrator

**State**: stable
**Language**: Python 3.12+
**Layer**: Workflow / Orchestrator

## Intent
Dispatch a [Share Pack](../../../02_Domain_Knowledge/Glossary_Details/share-pack.md) to one of three orchestrator entry points based on its declared [Strategy](../../../02_Domain_Knowledge/Glossary_Details/strategy.md) — NEW, UPDATE, or DELETE — and ensure every entry point uses the same [Deferred DB Writes](B-005-deferred-db-writes.md) + [Centralized Rollback](B-006-centralized-rollback.md) pattern.

## When to use
- Every queued Share Pack consumed by the worker (`workflow/queue/queue_consumer.py`).

## When NOT to use
- Direct API routes (`routes_share.py`, `routes_recipient.py`, etc.) — they use [B-007 Databricks-First Sync with Retry](B-007-databricks-first-sync.md).
- Tenant Pack onboarding — it has its own orchestrator (`workflow/orchestrator/tenant_onboarding.py`) which does not follow the per-resource `ensure_*` flow shape.

## Structure
```
workflow/validators/strategy_detector.py
  └── detect_strategy(parsed_pack) -> Strategy

workflow/orchestrator/
  ├── provisioning.py            # NEW       → ensure_recipients/shares/pipelines/jobs (deferred DB)
  ├── provisioning_update.py     # UPDATE    → same + ensure_*_for_removed_assets
  ├── provisioning_delete.py     # DELETE    → revoke + UC target guard + soft-delete
  ├── recipient_flow.py          # ensure_recipients
  ├── share_flow.py              # ensure_shares + source-asset filtering
  ├── pipeline_flow.py           # ensure_pipelines + delete_pipelines_for_removed_assets
  ├── job_flow.py                # ensure_jobs + delete_jobs_for_removed_assets + Safe Upgrade
  ├── db_persist.py              # all DB writes (called only after Databricks success)
  ├── status_tracker.py          # in-place for intermediate; SCD2 for terminal
  ├── uc_target_guard.py         # 3-tier target safe-drop (DELETE)
  └── removal_verify.py          # preflight: no orphaned pipeline/job DB rows
```

## Key invariants
- [ ] Workspace URL validation runs **before** strategy detection (fail-fast).
- [ ] All three entry points use `rollback_list` + `db_entries` + `db_persist.py`.
- [ ] DELETE is one-way: no rollback, but UC target guard ensures no orphaned tables.
- [ ] `has_recipients` / `has_shares` / `has_jobs` guards make every section optional.

## Example (minimal)
```python
async def consume(message: SharePackMessage):
    parsed = parse_share_pack(message.payload)
    strategy = detect_strategy(parsed)
    if strategy == Strategy.NEW:
        await provisioning.run(parsed, ...)
    elif strategy == Strategy.UPDATE:
        await provisioning_update.run(parsed, ...)
    elif strategy == Strategy.DELETE:
        await provisioning_delete.run(parsed, ...)
```

## Test strategy
- Unit-test each `ensure_*` flow with mocked SDK + an in-memory `rollback_list`/`db_entries`.
- Integration test: one Share Pack of each strategy against a stub Databricks SDK; assert `db_persist.py` is called exactly once on success and zero times on failure.

## Related patterns
- B-005 Deferred DB Writes.
- B-006 Centralized Rollback.
- B-012 Two-Phase Asset Removal.
- D-001 SCD Type 2 Repository.
- D-004 In-Place Status Update.
- D-005 UC Target Guard.
