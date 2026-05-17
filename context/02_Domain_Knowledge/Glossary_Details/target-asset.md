# Target Asset

**Canonical name**: Target Asset
**Synonyms (use)**: Target Table
**Synonyms (avoid)**: Destination, Output, Sink — all generic streaming-jargon collisions.
**Domain**: Workflow — Pipelines & Jobs

## Definition
The downstream Databricks object that a Pipeline or Job writes to. Always a 3-tier FQN. Only Target Assets are attached to Shares — never Source Assets. Default naming convention:

```
{ext_catalog_name}.{ext_schema_name}.{prefix}_{object_name}
```

If `prefix` is not provided, the target name equals the source object name.

## Business Rules
- A Target Asset can be written by **at most one** Pipeline OR Job (per Share). A Pipeline and a Job can NEVER write to the same full 3-tier FQN target. Enforced by `validate_job_target_collisions` and `validate_pipeline_source_uniqueness`.
- Cross-share Target ownership: if another Share already writes to the same 3-tier target and this Share does not already have a matching managed row, validation FAILS unless `reuse: true` is set.
- Target tables are **never dropped** during a [Safe Upgrade](safe-upgrade.md) (compliance rule).
- Soft-deleted DB rows for previously-managed targets do NOT block re-creation — they are intentionally reusable.
- UC table deletion is gated by `should_delete_uc_target_in_databricks()` — only drops when no other active consumer references the FQN.

## Lifecycle / States
```
declared in YAML / derived from source
       → preflight collision check
       → created in Databricks (first refresh / first run)
       → attached to Share
       → upgraded? → new versioned consumer; target table preserved
       → removed: revoke from share → soft-delete row → drop UC table (if last consumer)
```

## Code Locations
| Layer | File / Pattern | Notes |
|-------|---------------|-------|
| Preflight | `workflow/orchestrator/job_flow.py::validate_job_target_collisions`, `pipeline_flow.py::validate_pipeline_source_uniqueness` | Cross-share + cross-type checks |
| Removal guard | `workflow/orchestrator/uc_target_guard.py` | `should_delete_uc_target_in_databricks()`, `delete_uc_target_table_if_allowed()` |
| Share attach | `dltshr/share.py::add_data_objects()` | Only call site that should add a target to a share |

## Related Terms
- [Source Asset](source-asset.md): the read-from counterpart.
- [Safe Upgrade](safe-upgrade.md): preserves target tables.
- [Cross-Share Reuse](cross-share-reuse.md): `reuse: true` mechanism.

## Open Questions
- [ ] Whether MV refresh schedules count as "ownership" for cross-share purposes — currently only managed DB rows count.
