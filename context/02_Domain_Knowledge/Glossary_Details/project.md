# Project

**Canonical name**: Project
**Synonyms (use)**: —
**Synonyms (avoid)**: Initiative, Workspace (collides with Databricks).
**Domain**: Onboarding

## Definition
A workstream under a [Tenant](tenant.md). Owns the `client` field (immutable after creation) plus append-only `approver` and `configurator` lists. Auto-created under the Tenant when a Share Pack references it for the first time.

## Business Rules
- `client` is **immutable** after creation.
- `approver`, `configurator`: append-only with `_to_remove` semantics.
- Project name uniqueness is scoped per Tenant.
- A Request (approval workflow) is created in `deltashare.requests` for each Share Pack against the Project.

## Lifecycle / States
```
(absent) → auto-created on first Share Pack
        → approvers/configurators amended ↻
        → request lifecycle tied to share packs ↻
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Repository | `workflow/db/repository_project.py` | |
| Orchestrator | `workflow/orchestrator/tenant_onboarding.py` | |
| API | `routes/routes_tenant.py` (project endpoints) | |
| Schema | `deltashare.projects`, `deltashare.requests` | |

## Related Terms
- [Tenant](tenant.md), [Share Pack](share-pack.md), [Approver Status](approver-status.md).

## Open Questions
- [ ] None.
