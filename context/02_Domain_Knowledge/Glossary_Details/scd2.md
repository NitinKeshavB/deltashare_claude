# SCD Type 2

**Canonical name**: SCD Type 2
**Synonyms (use)**: SCD2
**Synonyms (avoid)**: Versioned Row, Soft-Delete (soft-delete is one flag inside SCD2 — not the whole pattern).
**Domain**: Persistence

## Definition
Slowly Changing Dimension Type 2 — the persistence pattern used for every mutable domain entity. Each business entity is identified by a stable `{entity}_id`; each version is a row with its own `id`, plus `effective_from/to`, `is_current`, `version`, `is_deleted`, `created_by`.

Implemented centrally in `workflow/db/scd2.py`; consumed by every `repository_*.py` module.

## Business Rules
- Every SCD2 table has: `id` (UUID, new per version), `{entity}_id` (stable business key), `effective_from`, `effective_to` (sentinel = far future), `is_current`, `version`, `is_deleted`, `created_by`.
- **Change-detection**: no new version is created if the proposed payload is byte-equivalent to the current version.
- **In-place updates** (no new version) are allowed only for intermediate provisioning progress and initial-run status — see [Status Tracker](../../07_Code_Patterns/Database_Patterns/Patterns/D-004-in-place-status-update.md) (D-004).
- Soft-delete sets `is_deleted = true` on a NEW version (not the existing row); previous targets remain visible to cross-share collision checks.

## Lifecycle / States
```
v1 (is_current=true) → v2 created (v1.is_current=false, v1.effective_to=now) → ... → vN
                                                                              → vN is_deleted=true (soft-delete)
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Helpers | `workflow/db/scd2.py` | Centralized SCD2 write helpers |
| Repositories | `workflow/db/repository_*.py` | One per SCD2 table |
| Schema | `workflow/db/schema.sql` | 14 SCD2 tables |
| Status tracker | `workflow/orchestrator/status_tracker.py` | Uses in-place update for intermediate, SCD2 for terminal |

## Related Terms
- [Deferred DB Writes](deferred-db-writes.md), [Share Pack Status](sharepack-status.md).

## Open Questions
- [ ] None.
