# Cross-Share Reuse

**Canonical name**: Cross-Share Reuse
**Synonyms (use)**: —
**Synonyms (avoid)**: Pipeline Sharing, Job Sharing (overloaded with Databricks's own sharing semantics).
**Domain**: Workflow — Provisioning

## Definition
The mechanism by which a [Pipeline](pipeline.md) or [Job](job.md) created in one Share can be attached to a different Share **without modification**, by declaring `reuse: true`. Used to avoid duplicating long-running compute and to expose the same target to multiple [Recipients](recipient.md).

## Business Rules
- Activated by `reuse: true` on the YAML pipeline/job entry.
- Job reuse: `list_by_source_asset` searches **across ALL shares** (not scoped to current share).
- Tie-break: prefer the row on the current `share_id`; then prefer matching `target_asset`; else ERROR.
- A reused resource is **never modified** — fields like notifications, tags, compute remain as the owning Share defined them.
- On DELETE: the reused resource is **protected**. The current Share's DB row is soft-deleted; the underlying Databricks Pipeline/Job and target table stay alive for the other consumers. The target is **revoked only from THIS share**.
- Cross-type guard: a Job and Pipeline cannot reuse to a shared 3-tier target (full FQN match only; different catalog/schema with same name is fine).

## Lifecycle / States
```
declared (reuse: true) → match candidate via list_by_source_asset
                       → tie-break (current share → target_asset → ERROR)
                       → attach (target added to this share's share_assets)
                       → on DELETE → revoke from this share + soft-delete this row (DBricks resource preserved)
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Job flow | `workflow/orchestrator/job_flow.py` | `reuse` branch, tie-break, protection |
| Pipeline flow | `workflow/orchestrator/pipeline_flow.py` | Mirror pattern |
| UC guard | `workflow/orchestrator/uc_target_guard.py` | Ensures target not dropped while other consumers exist |

## Related Terms
- [Pipeline](pipeline.md), [Job](job.md), [Target Asset](target-asset.md).

## Open Questions
- [ ] Whether reuse should be allowed across **tenants** (currently same-tenant assumption).
