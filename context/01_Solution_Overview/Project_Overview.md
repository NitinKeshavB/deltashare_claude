# Project Overview

## Domain

Databricks Delta Share API (`deltashare_api` package, `dbrx_api` module) — a Python FastAPI service that lets enterprise data engineering teams share Databricks assets (tables, views, streaming tables, materialized views, notebooks) with recipients both inside and outside the organization, and that automates the surrounding provisioning workflow via YAML/Excel "share packs".

Two recipient modes:
- **D2D (Databricks-to-Databricks)** — recipient runs Databricks; uses `DATABRICKS` auth and a global metastore ID.
- **D2O (Databricks-to-Open)** — recipient does not run Databricks; uses `TOKEN` auth, gets an activation URL + bearer token, with full token lifecycle tracking (create → rotate → extend → email).

The service exposes a REST/OpenAPI surface (mounted under `/api`, Swagger at `/`), plus a queue-driven workflow that orchestrates Databricks SDK calls and persists state in PostgreSQL using SCD Type 2. Email notifications go through SendGrid; logs flow to Azure Blob, PostgreSQL, Splunk HEC, and Datadog APM optionally.

## Architecture Layers

| Layer | Name | Path |
|-------|------|------|
| Data | PostgreSQL (`deltashare` schema, 18 tables) via `asyncpg`; SCD Type 2 repositories; auto-migrating schema | `api_layer/src/dbrx_api/workflow/db/` |
| Domain | Pydantic models + enums for shares, recipients, pipelines, jobs, tenants, projects | `api_layer/src/dbrx_api/workflow/models/`, `workflow/enums.py` |
| Business | Databricks SDK wrappers (Shares, Recipients, Pipelines, Jobs, Catalog) + workflow orchestrator flows | `api_layer/src/dbrx_api/dltshr/`, `jobs/`, `workflow/orchestrator/` |
| API | FastAPI routers (10 routers, all under `/api`) | `api_layer/src/dbrx_api/routes/` |
| Process | `uvicorn app:app` (HTTP API) + `python -m dbrx_api.worker` (Azure Storage Queue consumer) side-by-side via `startup.sh` | `api_layer/startup.sh`, `api_layer/src/dbrx_api/worker.py` |
| UI | None in Phase 1 (REST API + Swagger UI only). Next.js + shadcn/Tailwind planned for Phase 2 (`web/`) | n/a |

## Technology Stack

| Technology | Version / Details |
|------------|-------------------|
| Language | Python 3.12+ |
| Web framework | FastAPI + Pydantic v2 + `pydantic_settings`; Uvicorn server |
| ORM / Data Access | **No ORM** — raw SQL via `asyncpg` against PostgreSQL; repository pattern in `workflow/db/repository_*.py`; SCD Type 2 helpers in `workflow/db/scd2.py`; schema auto-migration in `workflow/db/schema_diff.py` |
| Database | PostgreSQL (Azure-hosted); single `deltashare` schema; 18 tables (14 SCD2 + 4 append-only) |
| Databricks integration | `databricks-sdk` `WorkspaceClient` (Shares, Recipients, DLT Pipelines, Jobs, Unity Catalog, Workspace Bindings) |
| Authentication | Databricks OAuth2 service-principal client credentials; in-memory thread-safe token caching (`TokenManager`); Azure APIM subscription key on inbound side |
| Queueing | Azure Storage Queue — `sharepack-processing`, `sync-triggers`; async consumer in `workflow/queue/queue_consumer.py` |
| Email | SendGrid HTTP API (HTML templates with JLL branding); records persisted to `deltashare.notifications` |
| Config parsing | `PyYAML` + `openpyxl` share-pack parsers in `workflow/parsers/`; format detection + schema expansion in `parser_factory.py` |
| Logging | `loguru` + stdlib JSON via `StructuredFormatter` (Splunk-compatible); optional sinks: Azure Blob, PostgreSQL, Splunk HEC, Datadog APM (`ddtrace`) |
| Frontend framework(s) | None in Phase 1. (Planned Phase 2: Next.js 14 + React 18 + shadcn/ui + Tailwind.) |
| Test tooling | `pytest`, `pytest-asyncio`, `pytest-cov`, `httpx` test client |
| Code quality | `black` + `isort` (VERTICAL_HANGING_INDENT) + `flake8` + `pylint`; 119-char line length; `pre-commit` with no-commit-to-main hook |
| Deployment | Azure Web App; container started by `api_layer/startup.sh`; if either uvicorn or worker exits, both die → Azure restarts |

## Key Subsystems

- `dltshr/`: Share & Recipient business logic (Databricks SDK calls; D2D vs D2O branching; data object ADD/REMOVE/UPDATE; permission grants).
- `jobs/`: Databricks Jobs (`dbrx_jobs.py`), DLT Pipelines (`dbrx_pipelines.py`), Job Schedule (`dbrx_schedule.py`), and Unity Catalog (`dbrx_catalog.py`) SDK wrappers.
- `dbrx_auth/`: OAuth2 token generation (`token_gen.py`) and in-memory token caching (`token_manager.py`).
- `workflow/orchestrator/`: Strategy-based provisioning flows — `provisioning.py` (NEW), `provisioning_update.py` (UPDATE), `provisioning_delete.py` (DELETE); per-resource flows for `recipient_flow`, `share_flow`, `pipeline_flow`, `job_flow`; status tracking, UC target guard, removal verification.
- `workflow/db/`: asyncpg connection pool (`pool.py`), SCD2 helpers, schema bootstrap + auto-migrator, and ~18 repository modules.
- `workflow/email/`: SendGrid service + per-event notifiers (share pack results, D2O activation URL emails).
- `workflow/parsers/`: YAML and Excel share-pack parsers + format-detecting `parser_factory.py` (also performs upload-time schema expansion for jobs).
- `workflow/queue/`: Azure Storage Queue client and async consumer used by the `worker` process.
- `workflow/validators/`: `strategy_detector.py` decides NEW vs UPDATE vs DELETE from the uploaded share pack.
- `monitoring/`: Structured JSON logger, request-id contextvar, request-context middleware, Azure Blob / PostgreSQL / Splunk / Datadog sinks.

## Inter-Project Dependencies

This is a single-service backend; no sibling services live in this repo. External dependencies the service calls into:

- **Databricks REST APIs** via `databricks-sdk` (multiple workspaces — workspace URL comes from `X-Workspace-URL` request header or YAML `metadata.workspace_url`).
- **PostgreSQL** (Azure) — domain DB, optional log sink.
- **Azure Storage** — Blob (logs), Queue (share-pack processing, sync triggers).
- **Azure AD / Microsoft Graph API** — user and group sync (`graph_client_id` / `graph_client_secret`).
- **Azure Key Vault** — secret loading (optional).
- **Azure Cost Management** — project cost tracking.
- **SendGrid HTTP API** — transactional email.
- **Splunk HEC + Datadog** — log/APM forwarding (optional).
- **Azure API Management (APIM)** — front-door subscription-key validation in front of the API.

See `documentation/datamodel.md` for the canonical PostgreSQL schema and `documentation/DOCUMENTATION.md` for endpoint-level docs.
