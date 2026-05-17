# Tenant Region

**Canonical name**: Tenant Region
**Synonyms (use)**: Region Binding
**Synonyms (avoid)**: Geo, Location
**Domain**: Onboarding

## Definition
A row that binds a Tenant + Region (`AM`, `EMEA`) to a specific whitelisted Databricks `workspace_url`. Every Share Pack upload validates `metadata.workspace_url` against this binding.

## Business Rules
- Region enum is currently `AM` or `EMEA` only.
- A given Tenant can register multiple regions; each region maps to **one** workspace URL.
- The workspace URL must be HTTPS and match a Databricks domain pattern (`*.azuredatabricks.net`, `*.cloud.databricks.com`, `*.gcp.databricks.com`).
- Share-pack mismatch error explicitly tells the user the whitelisted URL.

## Lifecycle / States
```
(absent) → added via Tenant Pack
        → workspace_url updated (overwrite) ↻
        → removed (currently rare)
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Repository | `workflow/db/repository_tenant.py` (region helpers) | |
| Orchestrator | `workflow/orchestrator/tenant_onboarding.py` | |
| API | `routes/routes_tenant.py`, `routes/routes_workflow.py` | |
| Schema | `deltashare.tenant_regions` | |

## Related Terms
- [Tenant](tenant.md), [Workspace URL](workspace-url.md).

## Open Questions
- [ ] APAC region not yet modelled in the enum.
