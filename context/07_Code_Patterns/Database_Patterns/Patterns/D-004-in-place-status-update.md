# D-004: In-Place Status Update

**State**: stable
**Language**: Python 3.12+
**Layer**: Database / Persistence

## Intent
Provisioning runs emit many status transitions ("recipients done", "shares done", "polling pipeline X", …) — but versioning every intermediate state as an SCD2 row produces a noisy history (~30 versions per run). This pattern uses in-place `UPDATE` for intermediate progress and reserves SCD2 versions for **terminal** states only.

## When to use
- Share Pack status (`deltashare.share_packs.status`): intermediate transitions use `update_status_in_place()`; only `complete`/`complete_with_warnings`/`fail` create SCD2 versions.
- Job initial-run status (`deltashare.jobs.initial_run_status`): PENDING → COMPLETED uses `update_initial_run_status_in_place()`.
- Activation token `email_sent` / `emailed_at` field updates.

## When NOT to use
- Any field that is part of a domain payload requiring an audit trail — use SCD2 ([D-001](D-001-scd2-repository.md)).
- Anything writing the entity_id or version columns themselves.

## Structure
```
status_tracker.py
  ├── async update(pool, share_pack_id, status, message=None)
  │     # IN-PLACE
  │     UPDATE deltashare.share_packs
  │     SET status=$2, status_message=$3, updated_at=now()
  │     WHERE id=$1 AND is_current=true
  ├── async complete(pool, share_pack_id)
  │     repository.upsert(..., status=COMPLETED)   # NEW SCD2 VERSION
  ├── async complete_with_warnings(pool, share_pack_id, warnings)
  │     repository.upsert(..., status=COMPLETED_WITH_WARNINGS)   # NEW SCD2 VERSION
  └── async fail(pool, share_pack_id, reason)
        repository.upsert(..., status=FAILED, error=reason)      # NEW SCD2 VERSION
```

## Key invariants
- [ ] In-place updates target **only** the `is_current=true` row.
- [ ] In-place updates touch ONLY a whitelisted set of columns (status text + timestamps).
- [ ] Terminal states ALWAYS go through the SCD2 path so the audit trail is preserved.
- [ ] Reduces ~30 versions per run to ~2-3.

## Example (minimal)
```python
async def update_status_in_place(pool, share_pack_id, status, msg=None):
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE deltashare.share_packs SET status=$2, status_message=$3, updated_at=now() "
            "WHERE id=$1 AND is_current=true",
            share_pack_id, status, msg,
        )
```

## Test strategy
- Drive a fake share pack through 5 intermediate updates + one `complete()` → assert exactly 2 SCD2 rows exist (initial insert + COMPLETED).
- Assert in-place updates do NOT touch `version` / `effective_to`.

## Related patterns
- D-001 SCD Type 2 Repository.
- B-004 Workflow Strategy Orchestrator (caller).
