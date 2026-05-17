# Strategy

**Canonical name**: Strategy
**Synonyms (use)**: —
**Synonyms (avoid)**: Mode, Operation
**Domain**: Workflow — Provisioning

## Definition
The provisioning intent declared by a [Share Pack](share-pack.md): `NEW`, `UPDATE`, or `DELETE`. Detected by `workflow/validators/strategy_detector.py` from the uploaded pack and used to dispatch to the matching orchestrator entry point.

## Business Rules
- `NEW` → `workflow/orchestrator/provisioning.py` (centralized rollback + deferred DB writes).
- `UPDATE` → `workflow/orchestrator/provisioning_update.py` (same pattern; supports add/remove of assets, schedule changes, notification edits, compute switch, continuous toggle, full refresh, load strategy upgrade).
- `DELETE` → `workflow/orchestrator/provisioning_delete.py` (one-way; no rollback needed; UC target guard active).
- Workspace URL validation happens **before** strategy detection (fail-fast).

## Lifecycle / States
```
declared in YAML → detected (string-validated against enum) → orchestrator dispatch
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Enum | `workflow/enums.py::Strategy` | |
| Detector | `workflow/validators/strategy_detector.py` | |
| Orchestrators | `workflow/orchestrator/provisioning.py`, `provisioning_update.py`, `provisioning_delete.py` | |

## Related Terms
- [Share Pack](share-pack.md), [Share Pack Status](sharepack-status.md), [Deferred DB Writes](deferred-db-writes.md).

## Open Questions
- [ ] None.
