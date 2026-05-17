# Tenant Pack

**Canonical name**: Tenant Pack
**Synonyms (use)**: —
**Synonyms (avoid)**: Onboarding Manifest
**Domain**: Onboarding

## Definition
A YAML configuration for onboarding Tenants, Tenant Regions, and Projects. Tracked separately from Share Packs in `deltashare.tenant_packs`. Uploaded via the dedicated `POST /api/workflow/tenant/upload` endpoint **or** auto-detected via the share-pack upload endpoint when the YAML contains a top-level `tenant` key.

## Business Rules
- Tenant Pack must succeed before a Share Pack referencing the Tenant can be processed.
- Status is tracked: `IN_PROGRESS`, `COMPLETED`, `FAILED`, `VALIDATION_FAILED` (re-uses `SharePackStatus` enum).
- Field-level update rules differ per field (overwrite vs append) — see [Tenant](tenant.md).
- Project `client` is **immutable** after creation; `approver`/`configurator` are append-only.

## Lifecycle / States
```
upload → validate → orchestrate → email summary (warnings + failures only)
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| API | `routes/routes_workflow.py` (`/tenant/upload`, `/tenant/pack/{id}/status`) | |
| Orchestrator | `workflow/orchestrator/tenant_onboarding.py` | |
| Repository | `workflow/db/repository_tenant_pack.py` | |
| Schema | `deltashare.tenant_packs` | |

## Related Terms
- [Tenant](tenant.md), [Tenant Region](tenant-region.md), [Project](project.md).

## Open Questions
- [ ] None.
