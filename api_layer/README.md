# DeltaShare API Layer

FastAPI backend service for the DeltaShare Enterprise Application. Enables data engineering teams to share Databricks assets (tables, views, streaming tables, materialized views, and notebooks) with internal and external clients through REST API endpoints.

**Package name:** `deltashare_api`
**Module name:** `dbrx_api` (note the discrepancy - be aware when importing)
**Python version:** 3.12+

> **Key features:** Share CRUD, Recipient management (D2D/D2O), DLT Pipeline provisioning, Databricks Jobs (merge incremental / full refresh), Tenant onboarding, Share pack workflow (NEW/UPDATE/DELETE strategies), Email notifications (SendGrid), SCD Type 2 database with automated schema migrations.

## Quick Start

### Prerequisites

- Python 3.12+
- Azure Service Principal with Databricks access
- Databricks workspace with Delta Sharing enabled

### Installation

```bash
# Install editable package + dev extras — run from repository root (JLLT-EDP-DeltaShare/), not api_layer/
pip install -e ".[dev]"

# Or from api_layer/: make install (uses repo root via run.sh)
cd api_layer
make install

# Create .env under api_layer/ (see Configuration). Run dev server:
make run-dev

# API: http://localhost:8000  ·  Swagger: http://localhost:8000/
```

### Structured logging (no EDP Python SDK)

JSON log lines and `jll-request-id` context are implemented in-repo under `dbrx_api/monitoring/` (`structured_log.py`, `request_id_context.py`). There is **no** dependency on `jllt-edp-api-sdk-python`.

## Project Structure

```
api_layer/
├── src/dbrx_api/
│   ├── main.py                  # FastAPI app creation and configuration
│   ├── settings.py              # Pydantic settings (reads from env vars)
│   ├── dependencies.py          # FastAPI dependencies (workspace URL validation, auth)
│   ├── errors.py                # Global error handlers
│   ├── schemas/
│   │   └── schemas.py           # Request/response models
│   ├── routes/                  # FastAPI route handlers (10 routers)
│   │   ├── routes_health.py     # Health check endpoints
│   │   ├── routes_share.py      # Share management + DB sync
│   │   ├── routes_recipient.py  # Recipient management + D2O activation tokens
│   │   ├── routes_catalog.py    # Unity Catalog endpoints
│   │   ├── routes_pipelines.py  # DLT pipeline management
│   │   ├── routes_jobs.py       # Databricks job management (merge/full refresh)
│   │   ├── routes_schedule.py   # Job schedule management
│   │   ├── routes_metrics.py    # Pipeline metrics endpoints
│   │   ├── routes_tenant.py     # Tenant/Region/Project CRUD (always registered)
│   │   └── routes_workflow.py   # Share pack + tenant onboarding (feature-flagged)
│   ├── dltshr/                  # Delta Sharing business logic
│   │   ├── share.py             # Share operations (Databricks SDK)
│   │   └── recipient.py         # Recipient operations (Databricks SDK)
│   ├── jobs/                    # Jobs and Pipelines management
│   │   ├── dbrx_jobs.py         # Databricks job operations (create, merge, full refresh)
│   │   ├── dbrx_pipelines.py    # DLT pipeline operations
│   │   ├── dbrx_schedule.py     # Job scheduling operations
│   │   └── dbrx_catalog.py      # Unity Catalog operations
│   ├── dbrx_auth/               # Databricks authentication
│   │   ├── token_gen.py         # Token generation
│   │   └── token_manager.py     # Token caching and management
│   ├── monitoring/              # Logging and observability
│   │   ├── logger.py            # Loguru + stdlib JSON stdout
│   │   ├── request_id_context.py  # jll-request-id (contextvars)
│   │   ├── structured_log.py    # StructuredFormatter (Splunk-compatible JSON)
│   │   ├── request_context.py   # Request context middleware
│   │   ├── azure_blob_handler.py    # Azure Blob Storage log handler
│   │   ├── postgresql_handler.py    # PostgreSQL log handler
│   │   ├── splunk.py                # Splunk HEC forwarding
│   │   ├── forwarding.py            # Structured log → Splunk
│   │   └── apm.py                   # Datadog APM (ddtrace)
│   ├── metrics/                 # Metrics collection
│   │   └── dbrx_job_metrics.py  # Job metrics extraction
│   └── workflow/                # Workflow provisioning system
│       ├── enums.py             # Status/type enums (20+ enums)
│       ├── models/              # Pydantic models (share pack, tenant, job, etc.)
│       ├── db/                  # PostgreSQL SCD2 layer (18 tables)
│       │   ├── schema.sql       # Canonical schema definition
│       │   ├── schema_diff.py   # Automated schema diff engine (detects drift, applies ALTER)
│       │   ├── migrations.py    # Incremental migrations + schema.sql execution
│       │   ├── pool.py          # Connection pool with retry logic
│       │   └── repository_*.py  # 17 SCD2 repositories
│       ├── orchestrator/        # Provisioning (NEW, UPDATE, DELETE strategies)
│       │   ├── provisioning.py          # NEW strategy entry point
│       │   ├── provisioning_update.py   # UPDATE strategy orchestrator
│       │   ├── provisioning_delete.py   # DELETE strategy orchestrator
│       │   ├── pipeline_flow.py         # Pipeline provisioning flow
│       │   ├── job_flow.py              # Job provisioning flow (schema discovery, safe upgrade)
│       │   ├── share_flow.py            # Share provisioning flow
│       │   ├── uc_target_guard.py       # UC target cleanup helpers (DELETE strategy)
│       │   ├── removal_verify.py        # Share asset removal preflight verification
│       │   └── ...                      # recipient_flow, db_persist, status_tracker, etc.
│       ├── email/               # SendGrid email notifications
│       │   ├── email_service.py     # Send email + HTML builders
│       │   ├── sharepack_notifier.py # Share pack result emails
│       │   └── d2o_notifier.py      # D2O activation URL emails
│       ├── parsers/             # YAML + Excel share pack parsers
│       ├── queue/               # Azure Storage Queue (async processing)
│       └── validators/          # Strategy detection + validation
├── tests/                       # Test suite
│   ├── unit_tests/              # Unit tests (51 test files)
│   ├── fixtures/                # Reusable test fixtures (10 fixture files)
│   └── conftest.py              # Pytest configuration
├── sharepack_templates/         # Sample YAML templates + authoring guide
├── version.txt                  # Package/API/OpenAPI/`/health` version — keep repo `config.json` `appVersion` in sync manually
├── Makefile                     # Development commands
├── run.sh                       # Task runner script
└── README.md                    # This file
```

## Configuration

### Environment Detection

The app automatically detects where to load configuration from:

| Environment | Detection | Config Source |
|-------------|-----------|---------------|
| **Azure Web App** | `WEBSITE_INSTANCE_ID` exists | App Settings |
| **Local (with .env)** | `.env` file exists | `.env` file |
| **Local (no .env)** | Neither | Shell environment variables |

### Environment Variables

All variables are **lowercase** and **case-insensitive**:

#### Required (Databricks Auth)

| Variable | Description |
|----------|-------------|
| `client_id` | Azure Service Principal Client ID |
| `client_secret` | Azure Service Principal Secret |
| `account_id` | Databricks Account ID |

#### Optional

| Variable | Default | Description |
|----------|---------|-------------|
| `dltshr_workspace_url` | `None` | Reference workspace URL (actual URL comes from `X-Workspace-URL` header) |

#### Azure Blob Logging

| Variable | Default | Description |
|----------|---------|-------------|
| `enable_blob_logging` | `false` | Enable blob logging |
| `azure_storage_account_url` | `None` | Storage account URL |
| `azure_storage_sas_url` | `None` | SAS URL for blob container |
| `azure_storage_logs_container` | `deltashare-logs` | Container name |

#### PostgreSQL Logging

| Variable | Default | Description |
|----------|---------|-------------|
| `enable_postgresql_logging` | `false` | Enable DB logging |
| `postgresql_connection_string` | `None` | Connection string |
| `postgresql_log_table` | `application_logs` | Table name |
| `postgresql_min_log_level` | `WARNING` | Min level: WARNING, ERROR, CRITICAL |

#### Datadog Logging

| Variable | Default | Description |
|----------|---------|-------------|
| `enable_datadog_logging` | `false` | Enable Datadog logging |
| `dd_api_key` | `None` | Datadog API key |

#### Workflow System

| Variable | Default | Description |
|----------|---------|-------------|
| `enable_workflow` | `false` | Enable workflow provisioning system |
| `domain_db_connection_string` | `None` | PostgreSQL connection for workflow domain DB |
| `azure_queue_connection_string` | `None` | Azure Storage Queue connection (optional, for async processing) |
| `azure_queue_name` | `sharepack-processing` | Queue name for share pack provisioning |

#### Email Notifications (SendGrid)

| Variable | Default | Description |
|----------|---------|-------------|
| `enable_notifications` | `false` | Enable email notifications via SendGrid |
| `sendgrid_api_key` | `None` | SendGrid API key |
| `notification_from_email` | `noreply@jll.com` | Sender email (must be verified in SendGrid) |

#### Azure Web App Recommended Settings

| Variable | Value | Description |
|----------|-------|-------------|
| `PYTHONUNBUFFERED` | `1` | Flush stdout immediately (required for Log Stream visibility of background tasks) |

### Local Development (.env file)

Create a `.env` file in `api_layer/`:

```env
# Databricks Authentication (Required)
client_id=your-service-principal-client-id
client_secret=your-service-principal-secret
account_id=your-databricks-account-id

# Blob Logging (Optional)
enable_blob_logging=false
azure_storage_account_url=
azure_storage_logs_container=deltashare-logs

# PostgreSQL Logging (Optional)
enable_postgresql_logging=false
postgresql_connection_string=

# Datadog Logging (Optional)
enable_datadog_logging=false
dd_api_key=

# Workflow System (Optional)
enable_workflow=false
domain_db_connection_string=
#azure_queue_connection_string=

# Email Notifications (Optional)
enable_notifications=false
#sendgrid_api_key=
notification_from_email=noreply@jll.com
```

### Azure Web App Deployment

Set variables in **Configuration > Application settings**. The app auto-detects Azure Web App and reads from App Settings.

## Make Commands

| Command | Description |
|---------|-------------|
| `make install` | Install all dev dependencies |
| `make run-dev` | Start development server (port 8000) |
| `make test` | Run tests with coverage report |
| `make test-quick` | Run tests without slow markers |
| `make lint` | Run all linters (black, isort, autoflake) |
| `make clean` | Remove build artifacts and cache |
| `make build` | Build distribution package |
| `make serve-coverage-report` | Serve HTML coverage report |

### OpenAPI Generation (Azure APIM)

| Command | Description |
|---------|-------------|
| `make generate-openapi` | Generate OpenAPI spec (default: dev) |
| `make generate-openapi-dev` | Generate for development environment |
| `make generate-openapi-uat` | Generate for UAT environment |
| `make generate-openapi-prod` | Generate for production environment |
| `make generate-openapi-all` | Generate for all environments |
| `make generate-api-docs-html` | Generate standalone ReDoc HTML (docs/html/api-docs.html) |

## Testing

### Running Tests

```bash
# All tests with coverage
make test

# Quick tests (skip slow markers)
make test-quick

# Specific test file
bash run.sh run-tests tests/unit_tests/test_routes_share.py

# Specific test function
bash run.sh run-tests tests/unit_tests/test_routes_share.py::test_function_name

# Tests matching pattern
bash run.sh run-tests tests/ -k "test_create"
```

### Test Organization

```
tests/
├── unit_tests/                          # 51 test files
│   ├── test_routes_health.py            # Health endpoint tests
│   ├── test_routes_share.py             # Share routes tests
│   ├── test_routes_recipient.py         # Recipient routes tests
│   ├── test_routes_pipelines.py         # Pipeline routes tests (incl. delete preflight)
│   ├── test_routes_schedule.py          # Schedule routes tests
│   ├── test_routes_catalog.py           # Catalog routes tests
│   ├── test_routes_metrics.py           # Metrics routes tests
│   ├── test_routes_workflow.py          # Workflow routes tests
│   ├── test_routes_jobs_notification_list.py  # Job notification tests
│   ├── test_dbrx_pipelines.py           # Pipeline SDK tests
│   ├── test_dltshr_share.py             # Share business logic tests
│   ├── test_dltshr_recipient.py         # Recipient business logic tests
│   ├── test_token_gen.py                # Token generation tests
│   ├── test_token_manager.py            # Token management tests
│   ├── test_dependencies.py             # Dependencies tests
│   ├── test_errors.py                   # Error handling tests
│   ├── test_logging.py                  # Logging system tests
│   ├── test_data_pipelines.py           # Data pipeline tests
│   ├── test_provisioning_delete.py      # DELETE strategy tests
│   ├── test_uc_target_guard.py          # UC target guard tests
│   ├── test_removal_verify.py           # Removal verification tests
│   ├── test_schema_diff.py              # Schema diff engine tests
│   ├── test_pipeline_continuous.py      # Continuous mode tests
│   ├── test_pipeline_reuse_db_clone.py  # Pipeline reuse tests
│   ├── test_job_flow_cross_share_reuse.py   # Job cross-share reuse tests
│   ├── test_d2o_activation_email.py     # D2O activation email tests
│   ├── test_tenant_onboarding_email_params.py  # Tenant onboarding email tests
│   └── ...                              # + additional test files
├── fixtures/                            # Reusable test fixtures (10 files)
│   ├── app_fixtures.py                  # FastAPI test client
│   ├── databricks_fixtures.py           # Databricks SDK mocks
│   ├── pipeline_fixtures.py             # Pipeline test data
│   ├── schedule_fixtures.py             # Schedule test data
│   ├── business_logic_fixtures.py       # Business logic fixtures
│   ├── azure_fixtures.py                # Azure service mocks
│   ├── logging_fixtures.py              # Logging test fixtures
│   ├── catalog_fixtures.py              # Catalog test data
│   ├── workflow_fixtures.py             # Workflow test data
│   └── example_fixture.py              # Example fixture template
└── conftest.py                          # Pytest configuration
```

## API Endpoints

### Health Checks
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/health` | Basic health check |
| GET | `/health/ready` | Readiness check with dependencies |
| GET | `/health/logging/test` | Test blob storage logging |

### Share Management
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/shares` | List all shares |
| GET | `/shares/{name}` | Get share details |
| POST | `/shares` | Create new share |
| DELETE | `/shares/{name}` | Delete share |
| PUT | `/shares/{name}/dataobject/add` | Add tables/views to share |
| PUT | `/shares/{name}/dataobject/revoke` | Remove tables/views from share |
| PUT | `/shares/{name}/recipients/add` | Add recipients to share |
| PUT | `/shares/{name}/recipients/remove` | Remove recipients from share |

### Recipient Management
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/recipients` | List all recipients |
| GET | `/recipients/{name}` | Get recipient details |
| POST | `/recipients/d2d/{name}` | Create D2D recipient (Databricks-to-Databricks) |
| POST | `/recipients/d2o/{name}` | Create D2O recipient (TOKEN-based) |
| DELETE | `/recipients/{name}` | Delete recipient |
| PUT | `/recipients/{name}/ipaddress/add` | Add IP addresses to allowlist |
| PUT | `/recipients/{name}/ipaddress/revoke` | Remove IP addresses from allowlist |
| POST | `/recipients/{name}/tokens/rotate` | Rotate recipient access token |
| PUT | `/recipients/{name}/description/update` | Update recipient description |
| PUT | `/recipients/{name}/expiration_time/update` | Update token expiration |

### Catalog Management
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/catalogs` | List Unity Catalog catalogs |
| GET | `/catalogs/{name}` | Get catalog details |

### Pipeline Management
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/pipelines` | List all DLT pipelines |
| GET | `/pipelines/{name}` | Get pipeline details |
| GET | `/pipelines/{name}/configuration` | Get pipeline configuration |
| GET | `/pipelines/{name}/libraries` | Get pipeline libraries |
| POST | `/pipelines` | Create new DLT pipeline |
| PATCH | `/pipelines/{name}/continuous` | Update continuous mode |
| POST | `/pipelines/{name}/full-refresh` | Start full refresh |
| POST | `/pipelines/{name}/notifications/add` | Add notification emails |
| POST | `/pipelines/{name}/notifications/remove` | Remove notification emails |
| DELETE | `/pipelines/{name}` | Delete DLT pipeline by name (requires domain DB): revoke target from linked share, strip `share_assets`, delete in Databricks, soft-delete DB row; **409** if not exactly one current row or invalid target — use share pack workflow |

### Schedule Management
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/schedules` | List all schedules (auto-paginated) |
| GET | `/schedules/pipeline/{name}` | List schedules for specific pipeline |
| POST | `/pipelines/{name}/schedules` | Create schedule for pipeline |
| PATCH | `/pipelines/{name}/schedules/{job}/cron` | Update cron expression |
| PATCH | `/pipelines/{name}/schedules/{job}/timezone` | Update timezone |
| DELETE | `/pipelines/{name}/schedules/{job}` | Delete specific schedule |

### Metrics
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/pipelines/{pipeline_id}/metrics` | Get pipeline execution metrics |
| GET | `/pipelines/{name}/job-runs/metrics` | Get job run metrics by name |

### Tenant Management (Always Registered)
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/tenants` | List all tenants |
| GET | `/tenants/{id}` | Get tenant details |
| GET | `/tenants/{id}/regions` | List regions for a tenant |
| GET | `/tenants/{id}/projects` | List projects for a tenant |

### Workflow (Feature-Flagged: `enable_workflow=true`)

> **Note:** The workflow upload endpoint does **not** require `X-Workspace-URL` header.
> The workspace URL is read from the YAML `metadata.workspace_url` and validated against
> the whitelisted URL registered during tenant onboarding.

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/workflow/tenant/upload` | Upload tenant onboarding YAML (async via queue) |
| GET | `/workflow/tenant/pack/{id}/status` | Get tenant pack onboarding status |
| POST | `/workflow/sharepack/upload_and_validate` | Upload share pack YAML/Excel (also auto-detects tenant YAML) |
| GET | `/workflow/sharepack/{id}` | Get share pack status and details |
| GET | `/workflow/health` | Workflow system health check |

### Required Headers

All API requests (except health and workflow upload) must include:
```
X-Workspace-URL: https://<workspace>.azuredatabricks.net
Ocp-Apim-Subscription-Key: <your-subscription-key>
```

## Architecture

### Application Layers

1. **Routes Layer** (`routes/`)
   - FastAPI route handlers with request validation
   - Calls business logic from `dltshr/`, `jobs/`, and `workflow/` modules
   - Uses dependencies for workspace URL validation and subscription key verification

2. **Business Logic Layer** (`dltshr/` and `jobs/`)
   - `dltshr/share.py`: Share operations (create, delete, add/remove data objects, manage recipients)
   - `dltshr/recipient.py`: Recipient operations (create D2D/D2O, manage IPs, rotate tokens)
   - `jobs/dbrx_pipelines.py`: DLT pipeline management
   - `jobs/dbrx_schedule.py`: Job scheduling operations
   - `jobs/dbrx_catalog.py`: Unity Catalog operations
   - Authenticates via `dbrx_auth/token_manager.py` (thread-safe, in-memory caching)

3. **Workflow System** (`workflow/`) - Feature-flagged
   - Tenant onboarding (tenants, regions, projects)
   - Share pack provisioning (YAML + Excel) with **NEW**, **UPDATE**, **DELETE** strategies
   - Databricks Jobs (merge incremental SCD1/SCD2, full refresh)
   - D2O activation token lifecycle tracking + email notifications (SendGrid)
   - SCD Type 2 data model across 18 PostgreSQL tables
   - Automated schema migrations (incremental → schema.sql → schema_diff)
   - UC target cleanup guards (`uc_target_guard.py`) for safe DELETE strategy target table drops
   - Removal preflight verification (`removal_verify.py`) prevents orphaned pipeline/job DB rows
   - Azure Storage Queue for async processing (optional)

4. **Monitoring** (`monitoring/`)
   - Structured JSON logging via `structured_log.py` (Splunk-compatible) + `loguru`
   - `jll-request-id` propagation via `request_id_context.py` (contextvars)
   - Request context middleware (request ID, client IP, user identity)
   - Azure Blob Storage sink for persistent logs
   - PostgreSQL sink for critical logs (WARNING+)
   - Datadog APM via `apm.py` (ddtrace integration)
   - Splunk HEC forwarding via `splunk.py` + `forwarding.py`

### Data Flow

```
┌─────────────┐     ┌──────────────┐     ┌─────────────────┐
│   Routes    │ --> │   Services   │ --> │  Databricks SDK │
│ (FastAPI)   │     │ (dltshr/jobs)│     │                 │
└─────────────┘     └──────────────┘     └─────────────────┘
       │                   │
       v                   v
┌─────────────┐     ┌──────────────┐
│  Schemas    │     │ Token Manager│
│ (Pydantic)  │     │   (Cached)   │
└─────────────┘     └──────────────┘
```

## Code Quality

```bash
# Run all linters
make lint

# Pre-commit hooks (auto-runs on commit)
pre-commit install
pre-commit run --all-files
```

### Style Guide
- **Line length:** 119 characters
- **Formatter:** black
- **Import sorting:** isort (VERTICAL_HANGING_INDENT profile)
- **Unused imports:** autoflake
- **Docstrings:** Google style
- **Type hints:** Required for all public functions

## Troubleshooting

| Issue | Solution |
|-------|----------|
| Import errors | Run `make install` from `api_layer/` |
| `python-multipart` error | Run `pip install -e ".[dev]"` from repo root |
| App hangs on startup | Comment out `azure_queue_connection_string` in `.env` if not connected to Azure |
| Token expired | Delete `databricks_token` from `.env`, restart server |
| 502 Bad Gateway | Verify `X-Workspace-URL` header is correct |
| Permission denied | Check service principal has required Databricks permissions |
| Config not loading | Check `.env` file exists in `api_layer/` directory |
| Pre-commit isort fails | Ensure `.pre-commit-config.yaml` points to `./pyproject.toml` (not `./api_layer/pyproject.toml`) |
| DB connection timeout on Azure | Check PostgreSQL firewall rules allow Web App IPs; `PYTHONUNBUFFERED=1` helps with log visibility |
| Missing background task logs | Set `PYTHONUNBUFFERED=1` in Azure App Settings |
| Emails sent but not received | Check spam folder; verify sender email in SendGrid; check `deltashare.notifications` table for status |
| `column "X" does not exist` on startup | Schema drift — automated migrations handle this; redeploy to get latest `schema_diff.py` |
| Slow startup migrations | Normal on first deploy; subsequent startups skip unchanged migrations |

## Share Pack Provisioning

### Prerequisites
1. **Tenant onboarding** — Upload tenant onboarding YAML first to register tenants, regions, projects
2. **Workspace URL whitelisting** — YAML `metadata.workspace_url` must match URL registered during tenant onboarding for the given region
3. **ServiceNow approval** — `approver_status: approved` required

### Validation Flow
1. Tenant must exist in DB (fails if not onboarded)
2. Region must be registered for the tenant
3. YAML `workspace_url` validated against whitelisted tenant+region URL (rejects with clear error on mismatch)
4. Validation happens before strategy detection (fail-fast)

### Strategies

| Strategy | Purpose | Config |
|----------|---------|--------|
| **NEW** | Create shares, recipients, pipelines from scratch | Full YAML |
| **UPDATE** | Selective updates (add/remove assets, update configs) | Full YAML; only specified sections changed |
| **DELETE** | Remove shares, recipients, pipelines | Name-only: recipient names, share names |

### UPDATE Strategy
- Updates only resources present in YAML; leaves unspecified sections unchanged
- Supports `share_assets_to_add` and `share_assets_to_remove` for incremental changes
- Deletes pipelines for removed assets; verifies pipelines for newly added assets
- Rollback on failure (Databricks only; DB written only after success)

### DELETE Strategy
- Name-only config: `metadata.workspace_url`, `recipient: [names]`, `share: [names or {name, pipelines?: [...]}]`
- Order: pipelines → shares → recipients
- **All pipelines** for each share are always deleted (explicit list does not preserve unlisted pipelines)
- **All jobs** for each share are deleted (with cross-share protection). Schema bulk removal requires `delete_all: true` confirmation
- **UC target guard**: Target UC tables only dropped when no remaining pipeline/job references them (`uc_target_guard.py`)
- **Removal verification**: Preflight check (`removal_verify.py`) prevents orphaned pipeline/job DB rows before revocation
- Discovery: DB records first, then Databricks search by share name

See [Share Assets - Explicit Approach](sharepack_templates/SHARE_ASSETS_EXPLICIT_APPROACH.md) for `share_assets_to_add` / `share_assets_to_remove` usage.

## Database Schema Migrations

The workflow system uses an automated 3-step migration process that runs on every startup:

1. **Incremental migrations** (`migrations.py`) — Renames stale columns, adds missing columns, creates new tables. Runs first to fix column names before schema.sql references them.
2. **schema.sql execution** — Executes per-statement (not as a single transaction). Creates any remaining tables and indexes. `CREATE IF NOT EXISTS` makes it safe to re-run.
3. **Schema diff** (`schema_diff.py`) — Compares expected schema (from `schema.sql`) against actual DB state via `information_schema`. Applies safe ALTER statements for any remaining drift (missing columns, type mismatches, missing indexes).

### Adding a new column
1. Add the column to the table definition in `schema.sql`
2. Deploy — the schema diff engine will detect the missing column and add it automatically

### Renaming a column
1. Update the column name in `schema.sql`
2. Add the rename mapping to `COLUMN_RENAMES` in `schema_diff.py`
3. Deploy — the rename runs before schema.sql, so indexes referencing the new name succeed

### Adding a new table
1. Add the full `CREATE TABLE IF NOT EXISTS` in `schema.sql`
2. Add the table name to `EXPECTED_TABLES` in `pool.py`
3. Deploy — the table is created automatically

## Additional Resources

- [Main Project README](../README.md) - Project overview and quick start
- [CLAUDE.md](../.claude/CLAUDE.md) - Detailed development guidelines
- [API Documentation (Swagger)](http://localhost:8000/) - Interactive API docs (when running locally)
- [Databricks SDK Documentation](https://databricks-sdk-py.readthedocs.io/)
- [FastAPI Documentation](https://fastapi.tiangolo.com/)
- [Confluence](https://jlldigitalproductengineering.atlassian.net/wiki/spaces/DP/pages/20491567149/Enterprise+Delta+Share+Application)
