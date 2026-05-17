# B-003: Token Manager (in-memory OAuth caching)

**State**: stable
**Language**: Python 3.12+
**Layer**: Auth

## Intent
Cache Databricks OAuth2 service-principal tokens in-process, thread-safely, with a 5-minute refresh buffer before expiry — so request handlers don't re-hit the OAuth endpoint on every Databricks call.

## When to use
- Anywhere a `WorkspaceClient` is constructed. Always pull the token via `app.state.token_manager`.

## When NOT to use
- Tests that mock `WorkspaceClient` entirely — skip the token round-trip.
- Out-of-process tokens (per-user, per-recipient delegated): the cache is keyed on the service-principal client; **never** store user tokens here.

## Structure
```
src/dbrx_api/dbrx_auth/
  ├── token_gen.py
  │     └── get_auth_token(now: datetime) -> tuple[str, datetime]  # (token, expiry)
  └── token_manager.py
        └── TokenManager
              ├── __init__(settings)         # captures client_id/secret/account_id
              ├── _lock: threading.Lock
              ├── _token: str | None
              ├── _expiry: datetime | None
              └── get_auth_token(now) -> tuple[str, datetime]
                    ├── if cached and now < expiry - 5min → return cached
                    ├── acquire lock, re-check (double-checked locking)
                    └── call get_auth_token() → cache → return
```

## Key invariants
- [ ] Lock around the refresh path; in-flight readers can use the stale token until refresh completes.
- [ ] 5-minute refresh buffer — never let a request fire with a token that expires mid-call.
- [ ] `TokenManager` is attached to `app.state` exactly once by [B-001](B-001-fastapi-application-factory.md) and is process-local.
- [ ] No persistence — process restart re-acquires the token.

## Example (minimal)
```python
from datetime import datetime, timezone

token, _expiry = request.app.state.token_manager.get_auth_token(datetime.now(timezone.utc))
w = WorkspaceClient(host=workspace_url, token=token)
```

## Test strategy
```python
def test_caches_within_buffer(monkeypatch):
    calls = []
    def fake_gen(now):
        calls.append(now)
        return "tok", now + timedelta(minutes=30)
    monkeypatch.setattr("dbrx_api.dbrx_auth.token_manager.get_auth_token", fake_gen)
    tm = TokenManager(Settings(client_id="x", client_secret="y", account_id="z"))
    tm.get_auth_token(datetime(2026, 1, 1, tzinfo=timezone.utc))
    tm.get_auth_token(datetime(2026, 1, 1, 0, 1, tzinfo=timezone.utc))
    assert len(calls) == 1  # second call served from cache
```

## Related patterns
- B-001 FastAPI Application Factory.
- B-002 Per-Request Workspace URL Dependency.
