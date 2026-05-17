# Share Pack Status

**Canonical name**: Share Pack Status
**Synonyms (use)**: —
**Synonyms (avoid)**: State, Result
**Domain**: Workflow — Provisioning

## Definition
The lifecycle state of a [Share Pack](share-pack.md). Enum lives in `workflow/enums.py::SharePackStatus`. Values:

- `IN_PROGRESS` — orchestrator is mid-run.
- `COMPLETED` — every Databricks and DB step succeeded.
- `COMPLETED_WITH_WARNINGS` — succeeded but at least one warning was emitted (e.g., Job initial run failed; pipeline cluster→serverless coercion).
- `FAILED` — one or more Databricks steps failed; rollback executed.
- `VALIDATION_FAILED` — upload-time validation failed; no orchestration happened.

## Business Rules
- **Intermediate progress** uses `update_status_in_place()` (no SCD2 version) — only **terminal states** create SCD2 rows.
- A `COMPLETED_WITH_WARNINGS` Job still exists (was not rolled back) — the user is notified by email.
- Status is persisted on `deltashare.share_packs`; per-resource status (recipient/share/pipeline/job) is tracked separately.

## Lifecycle / States
```
(absent) → IN_PROGRESS → COMPLETED
                      → COMPLETED_WITH_WARNINGS
                      → FAILED
        → VALIDATION_FAILED   (no IN_PROGRESS transition)
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Enum | `workflow/enums.py::SharePackStatus` | |
| Status tracker | `workflow/orchestrator/status_tracker.py` | `update()` in-place, `complete()`/`complete_with_warnings()`/`fail()` SCD2 |
| Repository | `workflow/db/repository_share_pack.py` | |

## Related Terms
- [Share Pack](share-pack.md), [Strategy](strategy.md), [Deferred DB Writes](deferred-db-writes.md).

## Open Questions
- [ ] None.
