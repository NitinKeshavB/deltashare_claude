# B-002: Per-Request Workspace URL Dependency

**State**: stable
**Language**: Python 3.12+
**Layer**: API / FastAPI dependency

## Intent
Resolve the Databricks workspace URL on a per-request basis (not from settings), validate scheme + Databricks domain pattern + DNS/HEAD reachability, and inject it into every API route that touches the Databricks SDK.

## When to use
- All direct API routes that call `WorkspaceClient(host=..., token=...)` — `routes_share.py`, `routes_recipient.py`, `routes_pipelines.py`, `routes_jobs.py`, `routes_schedule.py`, `routes_catalog.py`, `routes_metrics.py`.

## When NOT to use
- **Share Pack upload** (`POST /api/workflow/sharepack/upload_and_validate`) — workspace URL there comes from YAML `metadata.workspace_url` and is cross-checked against `tenant_regions`. No `X-Workspace-URL` header is read.
- Health / OpenAPI / static routes.

## Structure
```
src/dbrx_api/dependencies.py
  └── get_workspace_url(x_workspace_url: str = Header(...)) -> str
        ├── reject if missing / empty
        ├── reject if not HTTPS
        ├── reject if not matching Databricks domain pattern
        │     - Azure: *.azuredatabricks.net
        │     - AWS:   *.cloud.databricks.com
        │     - GCP:   *.gcp.databricks.com
        ├── DNS resolve
        ├── HTTP HEAD probe (reachability)
        └── return validated URL
```

## Key invariants
- [ ] `Settings.dltshr_workspace_url` is **deprecated for routing** — never use it to pick a workspace.
- [ ] Validation runs on EVERY request. No per-process caching.
- [ ] Reachability failure → 400, with the offending URL echoed back.
- [ ] The function name and header (`X-Workspace-URL`) are stable contract — APIM and clients rely on both.

## Example (minimal)
```python
# routes_share.py
from fastapi import APIRouter, Depends, Request
from dbrx_api.dependencies import get_workspace_url

ROUTER_SHARE = APIRouter(tags=["Shares"])

@ROUTER_SHARE.get("/shares")
def list_shares(request: Request, workspace_url: str = Depends(get_workspace_url)):
    token, _ = request.app.state.token_manager.get_auth_token(now())
    w = WorkspaceClient(host=workspace_url, token=token)
    return [s for s in w.shares.list_shares()]
```

## Test strategy
```python
def test_rejects_non_https(client):
    r = client.get("/api/shares", headers={"X-Workspace-URL": "http://x.azuredatabricks.net"})
    assert r.status_code == 400

def test_rejects_unknown_domain(client):
    r = client.get("/api/shares", headers={"X-Workspace-URL": "https://example.com"})
    assert r.status_code == 400
```

## Related patterns
- B-001 FastAPI Application Factory (mounts the routes that depend on this).
- B-003 Token Manager (paired with workspace URL to construct `WorkspaceClient`).
