# D-005: UC Target Guard / Cross-Share Ownership

**State**: stable
**Language**: Python 3.12+
**Layer**: Database / Provisioning safety

## Intent
Unity Catalog target tables (3-tier FQNs) are only dropped when **no remaining** Pipeline or Job DB row represents an active consumer — including exclusions for resources already deleted in the **same** DELETE pack run. Prevents orphaning UC tables when multiple Pipelines/Jobs share a target.

## When to use
- `provisioning_delete.py` and any flow that contemplates dropping a UC table.
- [Cross-Share Reuse](../../../02_Domain_Knowledge/Glossary_Details/cross-share-reuse.md) — protects shared targets.

## When NOT to use
- Single-consumer scenarios with explicit user `delete_all: true` — guard is still consulted but expected to allow.
- Pipeline/Job DDL operations that are NOT removing a UC target.

## Structure
```
workflow/orchestrator/uc_target_guard.py
  ├── @dataclass
  │   class UcTargetDeleteRunContext:
  │       deleted_databricks_pipeline_ids: set[str]
  │       deleted_databricks_job_ids:      set[str]
  │
  ├── async should_delete_uc_target_in_databricks(
  │       pool, target_fqn, run_ctx
  │   ) -> bool:
  │       # case-insensitive across BOTH pipeline and job repositories
  │       pipes = await pipeline_repo.consumers_of_target(pool, target_fqn)
  │       jobs  = await job_repo.consumers_of_target(pool, target_fqn)
  │       remaining = [
  │           c for c in (pipes + jobs)
  │           if c.databricks_id not in (run_ctx.deleted_databricks_pipeline_ids
  │                                      | run_ctx.deleted_databricks_job_ids)
  │       ]
  │       return len(remaining) == 0
  │
  └── async delete_uc_target_table_if_allowed(
          w_client, pool, target_fqn, run_ctx
      ):
          if await should_delete_uc_target_in_databricks(pool, target_fqn, run_ctx):
              try:
                  w_client.tables.delete(target_fqn)
              except DatabricksError as e:
                  log.warning("UC drop failed (ignored): %s", e)
          # never raises
```

## Key invariants
- [ ] Target FQN matching is **case-insensitive**.
- [ ] Resources deleted in the **same** DELETE run (tracked in `UcTargetDeleteRunContext`) are excluded from "remaining consumers" — prevents the run from blocking its own cleanup.
- [ ] SDK errors during the drop are logged as WARNING and **never** re-raised — DB state is the source of truth.
- [ ] Soft-deleted DB rows do NOT count as consumers; only active rows do.

## Example (minimal)
```python
run_ctx = UcTargetDeleteRunContext(set(), set())
for pipeline in to_delete:
    w_client.pipelines.delete(pipeline.databricks_pipeline_id)
    run_ctx.deleted_databricks_pipeline_ids.add(pipeline.databricks_pipeline_id)
    await pipeline_repo.soft_delete(pool, pipeline.id, actor)
    await delete_uc_target_table_if_allowed(w_client, pool, pipeline.target_table, run_ctx)
```

## Test strategy
- Two pipelines on same target → delete one → assert UC table NOT dropped.
- Delete the second in the same run → assert UC table dropped.
- Mixed consumers (1 pipeline + 1 job on same target) → assert symmetric behaviour.
- SDK failure on `tables.delete` → assert no exception leaks out, WARNING logged.

## Related patterns
- B-012 Two-Phase Asset Removal (cousin pattern for UPDATE).
- [Cross-Share Reuse](../../../02_Domain_Knowledge/Glossary_Details/cross-share-reuse.md), [Target Asset](../../../02_Domain_Knowledge/Glossary_Details/target-asset.md).
