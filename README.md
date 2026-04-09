# DeltaShare Enterprise Application

Enterprise MVP application enabling data engineering teams to share Databricks assets (tables, views, streaming tables, materialized views, and notebooks) with internal and external clients. Supports automated provisioning via YAML/Excel share packs with DLT pipelines and/or Databricks merge jobs for data sync.

## Overview

DeltaShare provides a REST API for managing Delta Sharing operations on Databricks workspaces. It supports sharing data with clients who may or may not have Databricks in their infrastructure.

## Tech Stack

| Component | Technology |
|-----------|------------|
| **Backend** | Python 3.12+, FastAPI, Pydantic |
| **Databricks** | Delta Sharing API, DLT Pipelines, Jobs API, Unity Catalog |
| **Cloud** | Azure Web App, Azure Service Plan |
| **Authentication** | Azure AD / Entra ID (OAuth2) |
| **Logging** | Azure Blob Storage, PostgreSQL, Datadog |
| **Workflow** | PostgreSQL (SCD2), Azure Storage Queue |

## Project Structure

```
JLLT-EDP-DeltaShare/
├── .claude/                       # Claude AI documentation
├── .cursor/rules/                 # Cursor AI rules
├── .github/workflows/             # CI/CD pipelines
├── api_layer/                     # Backend API (FastAPI)
│   ├── src/dbrx_api/
│   │   ├── routes/                # API route handlers
│   │   │   ├── routes_health.py
│   │   │   ├── routes_share.py
│   │   │   ├── routes_recipient.py
│   │   │   ├── routes_catalog.py
│   │   │   ├── routes_pipelines.py
│   │   │   ├── routes_jobs.py
│   │   │   ├── routes_schedule.py
│   │   │   ├── routes_metrics.py
│   │   │   ├── routes_tenant.py
│   │   │   └── routes_workflow.py
│   │   ├── schemas/               # Pydantic models
│   │   ├── dltshr/                # Delta Sharing SDK
│   │   ├── jobs/                  # Databricks Jobs/Pipelines/Catalogs
│   │   │   ├── dbrx_pipelines.py
│   │   │   ├── dbrx_jobs.py
│   │   │   ├── dbrx_schedule.py
│   │   │   └── dbrx_catalog.py
│   │   ├── dbrx_auth/             # Databricks authentication
│   │   ├── monitoring/            # Logging (Blob, PostgreSQL, Datadog)
│   │   ├── metrics/               # Pipeline metrics collection
│   │   ├── workflow/              # Workflow provisioning system
│   │   │   ├── models/            # Pydantic models (share pack, tenant, job, etc.)
│   │   │   │   ├── share_pack.py  # SharePackConfig, ShareConfig, PipelineConfig
│   │   │   │   └── job.py         # JobConfig, ObjectOverride (Databricks jobs)
│   │   │   ├── db/                # PostgreSQL SCD2 repositories
│   │   │   │   ├── repository_pipeline.py  # DLT pipeline CRUD
│   │   │   │   ├── repository_job.py       # Databricks job CRUD (+ upgrade tracking)
│   │   │   │   └── ...            # 15+ other repositories
│   │   │   ├── orchestrator/      # Provisioning (NEW, UPDATE, DELETE strategies)
│   │   │   │   ├── pipeline_flow.py  # DLT pipeline provisioning
│   │   │   │   ├── job_flow.py       # Job provisioning (schema discovery, safe upgrade)
│   │   │   │   ├── uc_target_guard.py  # UC target cleanup helpers (DELETE strategy)
│   │   │   │   ├── removal_verify.py   # Share asset removal preflight verification
│   │   │   │   └── ...            # recipient_flow, share_flow, db_persist, etc.
│   │   │   ├── parsers/           # YAML + Excel share pack parsers
│   │   │   ├── email/             # SendGrid email notifications
│   │   │   ├── queue/             # Azure Storage Queue client
│   │   │   └── validators/        # Strategy detection + validation
│   │   ├── main.py                # FastAPI app factory
│   │   ├── settings.py            # Configuration
│   │   ├── dependencies.py        # FastAPI dependencies
│   │   └── errors.py              # Exception handlers
│   ├── tests/                     # Test suite (51 test files)
│   ├── Makefile                   # Development commands
│   └── run.sh                     # Task runner
├── pyproject.toml                 # Python project configuration
├── config.json                    # Project configuration
├── apilayer_config.json           # Environment-specific API config
└── databricks_config.json         # Databricks workspace config
```

## Quick Start

```bash
# Navigate to api_layer
cd api_layer

# Install dependencies
make install

# Create .env file with credentials (see api_layer/README.md)

# Run development server
make run-dev

# API available at http://localhost:8000
```

## API Endpoints

**Required Header (for non-workflow routes):** `X-Workspace-URL: https://<workspace>.azuredatabricks.net`

### Health
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/health` | Health check |
| POST | `/health/logging/test` | Test blob storage logging |

### Shares
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/shares` | List all shares |
| GET | `/shares/{name}` | Get share details |
| POST | `/shares/{name}` | Create new share |
| DELETE | `/shares/{name}` | Delete share |
| PUT | `/shares/{name}/dataobject/add` | Add tables/views |
| PUT | `/shares/{name}/dataobject/revoke` | Remove tables/views |
| PUT | `/shares/{name}/recipients/add` | Add recipients to share |
| PUT | `/shares/{name}/recipients/remove` | Remove recipients from share |

### Recipients
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/recipients` | List all recipients |
| GET | `/recipients/{name}` | Get recipient details |
| POST | `/recipients/d2d/{name}` | Create D2D recipient |
| POST | `/recipients/d2o/{name}` | Create D2O (TOKEN) recipient |
| DELETE | `/recipients/{name}` | Delete recipient |
| PUT | `/recipients/{name}/tokens/rotate` | Rotate access token |
| PUT | `/recipients/{name}/ipaddress/add` | Add IP addresses |
| PUT | `/recipients/{name}/ipaddress/revoke` | Remove IP addresses |
| PUT | `/recipients/{name}/description/update` | Update recipient description |
| PUT | `/recipients/{name}/expiration_time/update` | Update token expiration |

### Catalogs
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/catalogs` | List Unity Catalog catalogs |
| GET | `/catalogs/{name}` | Get catalog details |
| POST | `/catalogs/{name}` | Create Unity Catalog |
| GET | `/catalogs/{name}/binding` | Check catalog workspace binding |
| GET | `/catalogs/{name}/workspace-bindings` | Check workspace bindings |

### Pipelines
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/pipelines` | List all DLT pipelines |
| GET | `/pipelines/{name}` | Get pipeline details |
| POST | `/pipelines/{name}` | Create DLT pipeline |
| DELETE | `/pipelines/{name}` | Delete pipeline: domain-DB preflight → revoke target from share → update `share_assets` → delete DLT → soft-delete row; **409** if ambiguous/missing row (use share pack YAML) |
| PUT | `/pipelines/{name}/configuration` | Update pipeline configuration |
| PUT | `/pipelines/{name}/libraries` | Update pipeline libraries |
| PUT | `/pipelines/{name}/notifications/add` | Add notification recipients |
| PUT | `/pipelines/{name}/notifications/remove` | Remove notification recipients |
| PUT | `/pipelines/{name}/continuous` | Update continuous mode |
| POST | `/pipelines/{name}/full-refresh` | Trigger full refresh |

### Schedules
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/schedules` | List all schedules (auto-paginated) |
| GET | `/schedules/pipeline/{name}` | List schedules for pipeline |
| POST | `/pipelines/{name}/schedules` | Create schedule |
| PATCH | `/pipelines/{name}/schedules/{job}/cron` | Update cron expression |
| PATCH | `/pipelines/{name}/schedules/{job}/timezone` | Update timezone |
| PATCH | `/pipelines/{name}/schedules/{job}/pause` | Pause/unpause schedule |
| DELETE | `/pipelines/{name}/schedules/{job}` | Delete schedule |
| DELETE | `/pipelines/{name}/schedules` | Delete all schedules for pipeline |
| PUT | `/pipelines/{name}/schedules/{job}/notifications` | Add schedule notifications |
| DELETE | `/pipelines/{name}/schedules/{job}/notifications` | Remove schedule notifications |

### Jobs
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/jobs` | List non-pipeline jobs (auto-paginated) |
| POST | `/jobs/merge-incremental/{name}` | Create merge incremental job |
| POST | `/jobs/merge-full-refresh/{name}` | Create merge full refresh job |
| PUT | `/jobs/{name}/notifications` | Add job notifications |
| DELETE | `/jobs/{name}/notifications` | Remove job notifications |
| PATCH | `/jobs/{name}/libraries` | Update job python_file path |
| PATCH | `/jobs/{name}/schedule/cron` | Update job cron expression |
| PATCH | `/jobs/{name}/schedule/timezone` | Update job timezone |
| PATCH | `/jobs/{name}/schedule/pause` | Pause/unpause job schedule |

### Metrics
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/pipelines/{name}/metrics` | Get pipeline execution metrics |
| GET | `/pipelines/{name}/job-runs/metrics` | Get job run metrics |

### Tenants (Always Registered)
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/tenants` | List all tenants |
| GET | `/tenants/{id}` | Get tenant details |
| GET | `/tenants/{id}/regions` | List regions for a tenant |
| GET | `/tenants/{id}/projects` | List projects for a tenant |

### Workflow (Feature-Flagged)

> **Note:** The workflow upload endpoint does **not** require `X-Workspace-URL` header.
> The workspace URL is read from the YAML `metadata.workspace_url` field and validated
> against the whitelisted URL registered during tenant onboarding.

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/workflow/tenant/upload` | Upload tenant onboarding YAML (async via queue) |
| GET | `/workflow/tenant/pack/{id}/status` | Get tenant pack onboarding status |
| POST | `/workflow/sharepack/upload_and_validate` | Upload YAML/Excel share pack or tenant onboarding |
| GET | `/workflow/sharepack/{id}` | Get share pack status |
| GET | `/workflow/health` | Workflow system health check |

## Share Pack Provisioning

### Prerequisites

1. **Tenant onboarding** — Upload a tenant onboarding YAML first to register tenants, regions, and projects
2. **Workspace URL whitelisting** — The `workspace_url` in share pack YAML must match the URL registered during tenant onboarding for the given region
3. **ServiceNow approval** — `approver_status: approved` required

### Validation Flow

When a share pack is uploaded:
1. Tenant must exist in DB (fails if not onboarded)
2. Region must be registered for the tenant
3. YAML `workspace_url` must match the whitelisted URL for that tenant+region
4. If mismatch, user is warned to use the whitelisted URL or update tenant onboarding first
5. Strategy detection runs (NEW/UPDATE auto-detected; DELETE skips detection)

### Strategies

| Strategy | Purpose | Config Format |
|----------|---------|---------------|
| **NEW** | Create shares, recipients, pipelines, and/or jobs from scratch | Full YAML with recipients, shares, pipelines/jobs |
| **UPDATE** | Modify existing resources selectively (add/remove assets, update configs) | Full YAML; only specified sections are changed |
| **DELETE** | Remove shares, recipients, and their pipelines/jobs | Name-only config: recipient names, share names |

### Pipelines vs Jobs

A share can use **both** pipelines and jobs — each source asset must be covered by exactly one mechanism.

| Sync Mechanism | Use When | CDF Required | Asset Types |
|---------------|----------|-------------|-------------|
| **DLT Pipeline** | Source supports Change Data Feed | Yes | Tables with CDF enabled |
| **Databricks Job** | Any table, view, or schema | No | Tables, views, schemas (2-tier) |

**Job load strategies:**
- `scd1` — Upsert (overwrite matching rows, requires key_columns + watermark_column)
- `scd2` — Slowly changing dimension with history tracking (requires key_columns + watermark_column)
- `full_refresh` — Drop and reload target on every run (default for schemas, auto-detected when no keys/watermark)

### UPDATE Strategy
- **Selective updates**: Only modifies resources present in the YAML; unspecified sections are left unchanged
- **Explicit share assets**: Use `share_assets_to_add` and `share_assets_to_remove` for safer incremental changes (see [Share Assets - Explicit Approach](api_layer/sharepack_templates/SHARE_ASSETS_EXPLICIT_APPROACH.md))
- **Pipeline/job cleanup**: Automatically deletes pipelines and jobs for removed assets; verifies coverage for newly added assets
- **Job upgrade**: Load strategy changes (full_refresh → scd1/scd2) create versioned jobs (_v2, _v3); target table never dropped during upgrade
- **Rollback on failure**: Databricks changes are rolled back if any step fails (DB is only written after success)

### DELETE Strategy
- **Name-only config**: List recipient names and/or share names; optionally list explicit pipeline names per share
- **Execution order**: Pipelines → Shares → Recipients
- **Pipeline behavior**: All pipelines for each share are always deleted. If explicit pipeline names are listed, those are deleted first; remaining pipelines are then deleted. Listing only some pipeline names does **not** preserve the rest.
- **Job behavior**: All jobs for each share are deleted (with cross-share protection). Schema bulk removal requires `delete_all: true` confirmation.
- **UC target guard**: Target UC tables are only dropped when no remaining pipeline or job references them (`uc_target_guard.py`). Prevents orphaning shared targets across pipelines/jobs.
- **Removal verification**: Preflight check (`removal_verify.py`) ensures share asset removal won't orphan pipeline/job DB rows before revocation proceeds.
- **Discovery**: Uses DB records first; falls back to Databricks search by share name when no DB records exist

## Development

```bash
# Run tests with coverage
make test

# Run linters (black, isort, autoflake)
make lint

# Pre-commit hooks
pre-commit install
pre-commit run --all-files
```

## Environments

| Environment | Purpose | Azure Naming |
|-------------|---------|--------------|
| `dev` | Development | `*-dev-*` |
| `uat` | User acceptance | `*-uat-*` |
| `prd` | Production | `*-prd-*` |

## Documentation

- [API Layer README](api_layer/README.md) - Detailed setup and configuration
- [Share Pack Authoring Guide](api_layer/sharepack_templates/SHARE_PACK_AUTHORING_GUIDE.md) - NEW, UPDATE, DELETE strategies with all options (pipelines + jobs)
- [Share Assets - Explicit Approach](api_layer/sharepack_templates/SHARE_ASSETS_EXPLICIT_APPROACH.md) - Incremental add/remove for share assets
- **Job Templates:**
  - [NEW with Jobs](api_layer/sharepack_templates/sample_new_shares_with_jobs.yaml) - Incremental, full refresh, schema, overrides, cluster, reuse, mixed
  - [UPDATE with Jobs](api_layer/sharepack_templates/sample_update_shares_with_jobs.yaml) - Schedule, notifications, tags, compute switch, load strategy upgrade
  - [DELETE with Jobs](api_layer/sharepack_templates/sample_delete_shares_with_jobs.yaml) - 3-tier, target-based, schema bulk removal
- [Confluence](https://jlldigitalproductengineering.atlassian.net/wiki/spaces/DP/pages/20491567149/Enterprise+Delta+Share+Application)
- [End-to-end journey & near-term roadmap](documentation/docs/END_TO_END_AND_NEXT.md) - Tenant → share pack → APIs; pipeline delete vs workflow; what’s next
- [Confluence Documentation (Markdown)](documentation/docs/confluence/) - Confluence-ready docs (see index; includes link to end-to-end guide)
- [API Docs (Swagger)](http://localhost:8000/) - Local development (requires running server)
- [API Docs (Static HTML)](documentation/docs/html/api-docs.html) - Standalone ReDoc (generate with `make generate-api-docs-html`)
