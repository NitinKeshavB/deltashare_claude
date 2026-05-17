# B-007: Databricks-First Sync with Retry

**State**: stable
**Language**: Python 3.12+
**Layer**: API / Routes

## Intent
For direct (non-workflow) API mutations, perform the Databricks SDK call first; on success, write to the DB. If the DB write fails, retry once. On persistent failure: log at ERROR, set `X-DB-Sync-Status: failed` on the response — but **never** roll back the Databricks change and never raise from the route handler.

This intentionally allows DB drift to surface to the caller. The orchestrator pattern ([B-005](B-005-deferred-db-writes.md)) is unavailable here because there is no surrounding `ensure_*` flow to fail.

## When to use
- All non-workflow API routes that mutate Databricks state: `routes_share.py`, `routes_recipient.py`, `routes_pipelines.py`, `routes_jobs.py`, `routes_schedule.py`.

## When NOT to use
- Read-only routes — no sync needed.
- Workflow upload routes — use [B-005 Deferred DB Writes](B-005-deferred-db-writes.md) instead.

## Structure
```
async def _sync_<resource>_to_db(pool, payload) -> dict:
    for attempt in range(2):   # initial + 1 retry
        try:
            await repo.upsert(pool, payload)
            return {"synced": True, "error": None}
        except Exception as ex:
            last_err = ex
    log.error("sync failed", resource=..., error=str(last_err), exc_info=True)
    return {"synced": False, "error": str(last_err)}

# in the route handler:
@ROUTER_SHARE.post("/shares/{name:path}")
def create_share(name, request, workspace_url=Depends(get_workspace_url)):
    share_info = share_service.create(workspace_url, name)        # Databricks first
    result = await _sync_share_to_db(pool, share_info)             # DB second
    response = JSONResponse({"Message": "...", "Share": share_info})
    if not result["synced"]:
        response.headers["X-DB-Sync-Status"] = "failed"
    return response
```

## Key invariants
- [ ] Databricks call always precedes DB write.
- [ ] Exactly **one** retry (so worst-case = 2 attempts).
- [ ] `X-DB-Sync-Status: failed` is the contract for clients to detect drift.
- [ ] Persistent failure logs at **ERROR**, not WARNING.
- [ ] Never raise from the route on DB sync failure — Databricks change is real and the user must see it succeed.
- [ ] Helpers: `_sync_share_to_db`, `_sync_recipient_to_db`, `_sync_pipeline_to_db`, `_sync_activation_token_to_db`, `_sync_activation_token_expiry_extension_to_db`.

## Example (minimal)
See Structure above — that's representative.

## Test strategy
```python
async def test_sync_returns_failed_header_on_persistent_db_error(monkeypatch, client):
    monkeypatch.setattr("repo.upsert_share", AsyncMock(side_effect=DBError("conn lost")))
    r = client.post("/api/shares/x", headers={"X-Workspace-URL": WS_URL})
    assert r.status_code == 200            # Databricks call succeeded
    assert r.headers.get("X-DB-Sync-Status") == "failed"
```

## Related patterns
- B-002 Per-Request Workspace URL Dependency.
- B-005 Deferred DB Writes (the opposite pattern, used by orchestrators).
