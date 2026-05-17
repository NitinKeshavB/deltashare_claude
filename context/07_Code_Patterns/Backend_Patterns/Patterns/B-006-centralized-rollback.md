# B-006: Centralized Rollback

**State**: stable
**Language**: Python 3.12+
**Layer**: Workflow / Orchestrator

## Intent
Make rollback the orchestrator's responsibility — not the flow's. Each `ensure_*` flow appends entries to a shared `rollback_list` (and `db_entries`) owned by the orchestrator entry point. On failure, the orchestrator runs `rollback_list` in **LIFO** order; flows themselves never call `delete` to undo their own work.

## When to use
- Pair with [B-005 Deferred DB Writes](B-005-deferred-db-writes.md) in every orchestrator entry point.

## When NOT to use
- DELETE strategy doesn't need rollback (one-way operation), but the same `rollback_list` shape is still threaded through for shape consistency — it just stays empty.
- API routes use [B-007 Databricks-First Sync with Retry](B-007-databricks-first-sync.md) — no rollback list there.

## Structure
```
RollbackEntry  = Callable[[WorkspaceClient], None]   # or richer dataclass with .undo()
rollback_list: list[RollbackEntry]

ensure_pipelines(parsed, w_client, rollback_list, db_entries):
    pipeline_id = w_client.pipelines.create(...).pipeline_id
    rollback_list.append(lambda w: w.pipelines.delete(pipeline_id))   # captures id
    ...
    if schedule_was_attached:
        rollback_list.append(lambda w: w.jobs.delete(schedule_job_id))
    if continuous_mode_was_set:
        rollback_list.append(lambda w: w.pipelines.update(pipeline_id, continuous=False))
```

## Key invariants
- [ ] Rollback runs in **LIFO** order — last operation first.
- [ ] Each rollback callable is **idempotent** (Databricks may have already deleted the resource).
- [ ] Failures inside rollback are logged at ERROR and **never re-raise** — finishing rollback matters more than perfect cleanup.
- [ ] For mode switches (e.g. continuous flag), the **previous** state is captured at append time, not looked up at rollback time.
- [ ] `db_entries` is **never** rolled back — by [B-005](B-005-deferred-db-writes.md) the DB hasn't been written to yet.

## Example (minimal)
```python
def run_rollback(w_client, rollback_list):
    for entry in reversed(rollback_list):
        try:
            entry(w_client)
        except Exception as ex:
            log.error("rollback step failed", error=str(ex), exc_info=True)
```

## Test strategy
```python
def test_rollback_runs_in_lifo_order():
    calls = []
    rollback_list = [lambda _: calls.append(1), lambda _: calls.append(2), lambda _: calls.append(3)]
    run_rollback(w_client=None, rollback_list=rollback_list)
    assert calls == [3, 2, 1]

def test_rollback_continues_on_failure():
    rollback_list = [lambda _: (_ for _ in ()).throw(RuntimeError("boom")), lambda _: marker.set()]
    run_rollback(None, rollback_list)
    assert marker.is_set()
```

## Related patterns
- B-004 Workflow Strategy Orchestrator (owns the list).
- B-005 Deferred DB Writes (the persistence half).
