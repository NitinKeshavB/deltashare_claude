# Workspace URL

**Canonical name**: Workspace URL
**Synonyms (use)**: —
**Synonyms (avoid)**: Host, Endpoint, Region URL
**Domain**: Infrastructure / Auth

## Definition
The Databricks workspace endpoint a given API request targets. Each Share, Recipient, Pipeline, or Job operation is scoped to exactly one workspace. The URL is resolved per-request — never read from settings (`Settings.dltshr_workspace_url` is deprecated for routing).

Two entry-point conventions:
- **API routes** (`routes_share.py`, `routes_recipient.py`, `routes_pipelines.py`, `routes_jobs.py`, etc.) read the `X-Workspace-URL` header via the `get_workspace_url()` dependency.
- **Workflow upload** (`POST /api/workflow/sharepack/upload_and_validate`) reads `metadata.workspace_url` from the YAML; **no `X-Workspace-URL` header required**.

## Business Rules
- Must be HTTPS.
- Must match a Databricks domain pattern:
  - Azure: `*.azuredatabricks.net`
  - AWS: `*.cloud.databricks.com`
  - GCP: `*.gcp.databricks.com`
- Must be reachable: DNS resolution + HTTP HEAD probe.
- For Share Packs, the URL must equal the whitelisted URL for the Tenant's region (`tenant_regions.workspace_url`). Mismatch → 400 with the whitelisted URL suggested.

## Lifecycle / States
```
declared (header or YAML) → validated (scheme, pattern, reachability)
                         → [share pack] cross-checked against tenant_regions
                         → injected into WorkspaceClient
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Dependency | `dependencies.py::get_workspace_url()` | |
| Workflow validation | `routes/routes_workflow.py`, `workflow/orchestrator/tenant_onboarding.py` | Tenant-region cross-check |
| SDK construction | wherever `WorkspaceClient(host=..., token=...)` is built | |

## Related Terms
- [Tenant Region](tenant-region.md), [Share Pack](share-pack.md).

## Open Questions
- [ ] None.
