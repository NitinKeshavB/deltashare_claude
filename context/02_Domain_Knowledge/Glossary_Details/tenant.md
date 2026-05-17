# Tenant

**Canonical name**: Tenant
**Synonyms (use)**: Business Line
**Synonyms (avoid)**: Org, Customer, Workspace Owner — these collide with Azure/AD/Databricks concepts.
**Domain**: Onboarding

## Definition
A business line that owns one or more [Projects](project.md) and operates in one or more [Tenant Regions](tenant-region.md). Created via a [Tenant Pack](tenant-pack.md) upload. Required to exist before any Share Pack referencing it can be uploaded.

## Business Rules
- `short_name`, `requestor_email`: **overwrite** on update.
- `executive_team`, `configurator_team`, `source_workspace_urls`: **append-only**; remove via `_to_remove` suffixed fields.
- `source_workspace_ids` is auto-extracted from `source_workspace_urls` (not user-managed).
- A Tenant exists exactly once across all regions; per-region binding lives in `tenant_regions`.

## Lifecycle / States
```
(absent) → created via Tenant Pack
        → field updates (overwrite or append) ↻
        → soft-deleted (no destructive delete in this model)
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Repository | `workflow/db/repository_tenant.py` | SCD2 |
| Orchestrator | `workflow/orchestrator/tenant_onboarding.py` | Handles append vs overwrite logic |
| API | `routes/routes_tenant.py`, `routes/routes_workflow.py` (`/api/workflow/tenant/upload`) | |
| Schema | `deltashare.tenants` | |

## Related Terms
- [Tenant Region](tenant-region.md): per-region workspace mapping.
- [Tenant Pack](tenant-pack.md): the YAML that creates/updates.
- [Project](project.md): child under Tenant.

## Open Questions
- [ ] Hard-delete path — currently only soft-delete is supported via SCD2 flag.
