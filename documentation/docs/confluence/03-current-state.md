# Delta Share API - Current State

**Labels:** deltashare, api, current-state, status

---

## Implemented Features

### API Domains

| Domain | Route File | Endpoints | Status |
|--------|------------|-----------|--------|
| **Health** | routes_health.py | 2 | Complete |
| **Shares** | routes_share.py | 8 | Complete |
| **Recipients** | routes_recipient.py | 10 | Complete |
| **Catalogs** | routes_catalog.py | 3 | Complete |
| **Pipelines** | routes_pipelines.py | 10 | Complete |
| **Schedules** | routes_schedule.py | 7 | Complete |
| **Metrics** | routes_metrics.py | 4 | Complete |
| **Workflow** | routes_workflow.py | 4 | Feature-flagged |

**Total: 48 endpoints across 8 collections**

---

## Implementation Status

| Component | Status | Completion | Notes |
|-----------|--------|-------------|-------|
| Core API Framework | Complete | 100% | FastAPI, routing, dependencies |
| Share Management | Complete | 100% | CRUD operations, data objects |
| Recipient Management | Complete | 100% | D2D, D2O, IP access lists |
| Authentication | Complete | 100% | OAuth2, token management |
| Monitoring & Logging | Complete | 100% | Multi-sink logging, structured logs |
| Workflow System | In Progress | 80% | Bulk operations, async processing |
| Azure Deployment | Complete | 100% | App Service, API Management |
| Documentation | In Progress | 70% | OpenAPI, user guides |

---

## Key Capabilities Delivered

- Full REST API with OpenAPI documentation
- Multi-workspace Databricks integration
- Comprehensive error handling and validation
- Production-ready Azure deployment
- Enterprise-grade monitoring and logging
- Security best practices implementation
- **Pipeline delete by name** (`DELETE /api/pipelines/{name}`): when domain DB is enabled, revokes the pipeline’s target from the linked Delta Share, updates `share_assets`, deletes the DLT in Databricks, and soft-deletes the pipeline row; **409** directs to share pack DELETE if preflight cannot resolve exactly one row

---

## Current Limitations

### Feature Flags

| Feature | Flag | Notes |
|---------|------|-------|
| Workflow | `enable_workflow` | Share pack upload/provisioning requires `enable_workflow=true` |

### Known Constraints

- **Workflow:** Requires PostgreSQL domain database and Azure Storage Queue
- **DELETE pipeline (REST):** Requires domain DB; ambiguous or missing rows must be fixed via share pack DELETE YAML, not this endpoint alone
- **D2D Recipients:** Do not support IP access lists
- **Token Caching:** In-memory only (no distributed cache)

---

## Active Integrations

| Integration | Purpose | Configuration |
|-------------|---------|---------------|
| Azure Blob Storage | Log storage | `enable_blob_logging`, `azure_storage_*` |
| PostgreSQL | Application logs, workflow domain DB | `enable_postgresql_logging`, `domain_db_connection_string` |
| Datadog | APM and monitoring | `enable_datadog_logging`, `dd_api_key` |
| Azure Storage Queue | Share pack async processing | `azure_queue_connection_string`, `azure_queue_name` |

---

## Usage and Reference

- **API Status:** [API Dev Status](https://jlldigitalproductengineering.atlassian.net/wiki/spaces/DP/pages/20587970637/API+Dev+Status)
- **Confluence:** [Enterprise Delta Share Application](https://jlldigitalproductengineering.atlassian.net/wiki/spaces/DP/pages/20491567149/Enterprise+Delta+Share+Application)
- **Repo:** [End-to-end journey and near-term roadmap](../END_TO_END_AND_NEXT.md)

---

**Document Version:** 1.1 | **Last Updated:** 2026-04-09
