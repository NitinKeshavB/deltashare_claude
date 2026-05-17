# B-012: Two-Phase Asset Removal

**State**: stable
**Language**: Python 3.12+
**Layer**: Workflow / Orchestrator

## Intent
Cleanly delete Pipelines/Jobs when their underlying Share asset is removed, without orphaning DB rows or producing false "multiple matches" failures when several consumers share a source.

Phase 0 matches the **resolved/explicit Target** set; Phase 1 matches by **Source** with target-set narrowing and same-run exclusions.

## When to use
- `provisioning_update.py` UPDATE flow, Step 5.5: after `ensure_shares` collects `removed_assets_per_share`, call:
  - `delete_pipelines_for_removed_assets(...)` — `workflow/orchestrator/pipeline_flow.py`
  - `delete_jobs_for_removed_assets(...)` — `workflow/orchestrator/job_flow.py`

## When NOT to use
- DELETE strategy — entire pack is removed via `provisioning_delete.py`, which uses UC Target Guard ([D-005](../../Database_Patterns/Patterns/D-005-uc-target-guard.md)) instead.

## Structure
```
delete_pipelines_for_removed_assets(
    pool, share_id, removed_assets, removed_target_assets,
    target_assets_to_remove, ext_catalog_name, ext_schema_name,
    yaml_pipelines=None,   # share's `pipelines:` list, for further disambiguation
)

  Phase 0 — by target FQN:
    targets = (removed_target_assets ∪ target_assets_to_remove)   # resolved/explicit
    for row in db.list_active(share_id):
        if row.target_table in targets:
            delete in Databricks → soft-delete row
            processed_pipeline_ids.add(row.id)

  Phase 1 — by source FQN:
    for src in removed_assets:
        candidates = db.list_by_source(share_id, src)
        if len(candidates) == 0:
            candidates = db.list_by_target(share_id, src)  # fallback
        # Narrow when ambiguous:
        if len(candidates) > 1 and targets:
            candidates = [c for c in candidates if c.target_table in targets]
        # Exclude already-handled rows:
        candidates = [c for c in candidates if c.id not in processed_pipeline_ids]
        # YAML disambiguation (optional):
        if yaml_pipelines:
            expected = derive_expected_targets(yaml_pipelines, ext_catalog_name, ext_schema_name)
            candidates = [c for c in candidates if c.target_table in expected]
        if len(candidates) != 1: ERROR
        delete in Databricks → soft-delete row
```

(`delete_jobs_for_removed_assets` is the mirror, with `yaml_jobs` + delta_share catalog/schema/prefix for further disambiguation.)

## Key invariants
- [ ] Phase 0 must run before Phase 1.
- [ ] Phase 1 excludes `processed_{pipeline,job}_ids` from Phase 0 — prevents false "multiple matches" on stale in-memory listings.
- [ ] Same source with multiple targets → require disambiguation via `target_assets_to_remove` or `yaml_*` derived targets, else ERROR.
- [ ] Schema-level removals still require `delete_all: true`.
- [ ] Failures propagate — no broad `except` swallow (per the failures-of-history CLAUDE_1.md mandate).

## Example (minimal)
See Structure above.

## Test strategy
- Unit: build a fake repo with 3 pipelines on different targets sharing one source; assert correct narrowing.
- Unit: simulate Phase 0 deleting pipeline X; assert Phase 1 does not re-pick X.
- Unit: assert `delete_all: true` is required for schema-level Source removal.

## Related patterns
- B-004 Workflow Strategy Orchestrator (invokes).
- B-005 Deferred DB Writes / B-006 Centralized Rollback (caller pattern).
- D-005 UC Target Guard (cousin pattern used in DELETE).
