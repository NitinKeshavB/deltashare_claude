# Delta Share API - Project Architecture

**Labels:** deltashare, api, architecture, databricks, fastapi

---

## High-Level System Architecture

```
Client Applications (Web, Mobile, ETL, Analytics)
                    │
                    │ HTTPS/REST API
                    ▼
        Azure API Management
        (Subscription Key, Rate Limiting, Developer Portal)
                    │
                    ▼
        Delta Share API (FastAPI)
        ┌─────────────────────────────────────────────────────────────┐
        │  Routes Layer (Shares, Recipients, Pipelines, Schedules)     │
        ├─────────────────────────────────────────────────────────────┤
        │  Dependencies Layer (X-Workspace-URL, verify_subscription)   │
        ├─────────────────────────────────────────────────────────────┤
        │  Business Logic Layer (dltshr/share.py, dltshr/recipient.py)   │
        ├─────────────────────────────────────────────────────────────┤
        │  Databricks SDK Layer (jobs/, pipelines, catalog)             │
        ├─────────────────────────────────────────────────────────────┤
        │  Authentication Layer (token_gen.py, token_manager.py)        │
        ├─────────────────────────────────────────────────────────────┤
        │  Monitoring Layer (logger.py, request_context, handlers)    │
        └─────────────────────────────────────────────────────────────┘
                    │
                    ▼
        Databricks Workspaces (Azure, AWS, GCP)
                    │
                    ▼
        Supporting Services (Azure Blob, PostgreSQL, Datadog)
```

---

## Application Layers

| Layer | Components | Responsibility |
|-------|------------|----------------|
| **Routes** | routes_share.py, routes_recipient.py, routes_pipelines.py, routes_schedule.py, routes_workflow.py | API endpoint handlers, request validation |
| **Dependencies** | get_workspace_url, verify_subscription_key | Header validation, workspace URL resolution |
| **Business Logic** | dltshr/share.py, dltshr/recipient.py | Share and recipient CRUD operations |
| **Databricks SDK** | jobs/dbrx_pipelines.py, jobs/dbrx_catalog.py, jobs/dbrx_schedule.py | DLT pipelines, Unity Catalog, job scheduling |
| **Authentication** | dbrx_auth/token_gen.py, token_manager.py | OAuth2 token generation, thread-safe caching |
| **Monitoring** | monitoring/logger.py, request_context.py, handlers | Loguru multi-sink, request tracking |

---

## Component Interaction Flow

```
Request Flow:
  1. Client sends request with X-Workspace-URL and Subscription-Key headers
  2. Azure APIM validates subscription key
  3. FastAPI receives request → dependencies validate X-Workspace-URL
  4. Route handler delegates to dltshr/ or jobs/ module
  5. Business logic uses Databricks SDK (token from TokenManager)
  6. SDK calls Databricks workspace API
  7. Response flows back through layers
  8. RequestContextMiddleware logs request/response
```

---

## Data Flow - Workflow Provisioning

```
Share Pack Upload Flow:
  Upload (YAML/Excel) → Parse & Validate → Azure Queue Message → Orchestrator
                                                                    │
                                                                    ▼
  Provision: Recipients → Shares → Pipelines → Schedules
                                                                    │
                                                                    ▼
  PostgreSQL (SCD2) - Track history and status
```

---

## Security Architecture

### Authentication Flow

```
Client → API Request (Subscription-Key, X-Workspace-URL)
    → Azure APIM (validate subscription key)
    → FastAPI (validate X-Workspace-URL format and reachability)
    → TokenManager (get/cache OAuth2 token for Azure Service Principal)
    → Databricks SDK (authenticated API calls)
```

### Security Components

| Component | Purpose |
|-----------|---------|
| **Azure APIM** | Subscription key validation, rate limiting |
| **X-Workspace-URL** | Per-request workspace targeting, validation (HTTPS, *.azuredatabricks.net) |
| **OAuth2 Client Credentials** | Azure Service Principal → Databricks token |
| **TokenManager** | In-memory caching, 5-minute refresh buffer |

---

## Deployment Architecture

| Environment | Purpose | Azure Naming |
|-------------|---------|--------------|
| **dev** | Development and testing | `*-dev-*` |
| **uat** | User acceptance testing | `*-uat-*` |
| **prd** | Production | `*-prd-*` |

### Infrastructure

- **Hosting:** Azure Web App (Linux)
- **Runtime:** Python 3.12
- **Auto-scaling:** Min/max capacity per environment (apilayer_config.json)
- **Size:** P1V2 (dev), P2V2 (uat/prd)

---

## Architecture Principles

- **API-First Design:** RESTful APIs with OpenAPI documentation
- **Cloud-Native:** Designed for Azure App Service deployment
- **Security by Design:** Multi-layer authentication and authorization
- **Observability:** Comprehensive logging, monitoring, and alerting
- **Scalability:** Horizontal scaling via Azure auto-scale
- **Reliability:** Error handling, graceful degradation

---

## Project Structure

```
api_layer/src/dbrx_api/
├── routes/           # API route handlers (8 route files)
├── schemas/          # Pydantic models (schemas.py, schemas_workflow.py)
├── jobs/             # Databricks Jobs SDK (pipelines, schedule, catalog)
├── dltshr/           # Delta Sharing SDK (share.py, recipient.py)
├── dbrx_auth/        # Token generation & management
├── monitoring/       # Logging (Blob, PostgreSQL, Datadog)
├── metrics/          # Pipeline & job run metrics
├── workflow/         # Share pack provisioning (feature-flagged)
│   ├── db/           # PostgreSQL SCD2 repositories
│   ├── orchestrator/ # Provisioning strategies (NEW, UPDATE, DELETE)
│   ├── parsers/      # YAML + Excel share pack parsers
│   ├── queue/        # Azure Storage Queue client
│   └── validators/   # Strategy detection
├── main.py           # FastAPI app factory
├── settings.py       # Configuration
├── dependencies.py   # FastAPI dependencies
└── errors.py         # Exception handlers
```

---

**Document Version:** 1.0 | **Last Updated:** 2025-02-25
