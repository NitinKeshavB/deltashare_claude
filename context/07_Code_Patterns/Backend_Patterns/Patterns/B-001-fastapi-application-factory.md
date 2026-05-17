# B-001: FastAPI Application Factory

**State**: stable
**Language**: Python 3.12+
**Layer**: API / Application bootstrap

## Intent
Construct a fully-wired FastAPI app from a `Settings` instance — including state-bound singletons (`TokenManager`, optional `DomainDBPool`), router mounting, error handlers, OpenAPI customization, and conditional workflow bootstrap.

## When to use
- Always. Every entrypoint (uvicorn, tests, OpenAPI generator) goes through `create_app()`.

## When NOT to use
- Do **not** instantiate `FastAPI(...)` directly anywhere else. Do **not** read settings outside the factory's `Settings` argument.

## Structure
```
src/dbrx_api/main.py
  └── create_app(settings: Settings | None = None) -> FastAPI
        ├── app.state.settings = settings
        ├── app.state.token_manager = TokenManager(...)
        ├── mount routers (always): health, catalog, recipient, share, pipelines, jobs, schedule, metrics, tenant
        ├── if settings.enable_workflow:
        │     pool = DomainDBPool(settings.domain_db_connection_string)
        │     await pool.initialize()   # runs schema_diff.auto_migrate()
        │     app.state.domain_db_pool = pool
        │     mount workflow router
        │     start queue consumer background task
        ├── exception handlers (Pydantic, DatabricksError, broad)
        └── app.openapi = lambda: custom_openapi_schema(app)  # 3.0.3 conversion
```

## Key invariants
- [ ] Exactly **one** `create_app` call per process.
- [ ] All 9 always-on routers are mounted with `prefix="/api"`.
- [ ] Workflow router and DB pool are gated on `enable_workflow` AND `domain_db_connection_string`.
- [ ] OpenAPI is forced to 3.0.3 for Azure API Management compatibility.
- [ ] Worker process (`python -m dbrx_api.worker`) loads the same `Settings` but **never serves HTTP** — its `dd_service` is `"deltashare-worker"` for log/APM separation.

## Example (minimal)
```python
# api_layer/src/dbrx_api/main.py
from fastapi import FastAPI
from dbrx_api.settings import Settings
from dbrx_api.dbrx_auth.token_manager import TokenManager
# routers...
ROUTERS = [ROUTER_HEALTH, ROUTER_CATALOG, ROUTER_RECIPIENT, ROUTER_SHARE,
           ROUTER_PIPELINES, ROUTER_JOBS, ROUTER_SCHEDULE, ROUTER_METRICS,
           ROUTER_TENANT]

def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    app = FastAPI(title="Delta Share API", version=read_app_version(),
                  docs_url="/", generate_unique_id_function=custom_generate_unique_id)
    app.state.settings = settings
    app.state.token_manager = TokenManager(settings)
    for r in ROUTERS:
        app.include_router(r, prefix="/api")
    if settings.enable_workflow and settings.domain_db_connection_string:
        # ... bootstrap DomainDBPool + workflow router + queue consumer
        ...
    app.add_exception_handler(DatabricksError, handle_databricks_errors)
    app.openapi = lambda: custom_openapi_schema(app)
    return app

app = create_app()
```

## Test strategy
```python
# tests/conftest.py
@pytest.fixture
def app():
    return create_app(Settings(enable_workflow=False))

@pytest.fixture
def client(app):
    return TestClient(app)
```
Always inject a custom `Settings` in tests — never let the factory read env vars.

## Related patterns
- B-002 Per-Request Workspace URL Dependency (uses `app.state.settings`).
- B-003 Token Manager (mounted onto `app.state`).
- B-009 Async Queue Consumer (started conditionally inside the factory).
- B-011 Structured JSON Logging + Request Context (middleware wired up here).
