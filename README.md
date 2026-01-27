# DeltaShare Enterprise Application

Enterprise MVP application enabling data engineering teams to share Databricks assets (tables, views, streaming tables, materialized views, and notebooks) with internal and external clients.

## Overview

DeltaShare provides a REST API for managing Delta Sharing operations on Databricks workspaces. It supports sharing data with clients who may or may not have Databricks in their infrastructure.

## Tech Stack

| Component | Technology |
|-----------|------------|
| **Backend** | Python 3.12+, FastAPI, Pydantic |
| **Databricks** | Delta Sharing API, DLT Pipelines, Jobs API |
| **Cloud** | Azure Web App, Azure Service Plan |
| **Authentication** | Azure AD / Entra ID (OAuth2) |
| **Logging** | Azure Blob Storage, PostgreSQL |

## Project Structure

```
JLLT-EDP-DeltaShare/
├── .cursor/rules/              # Cursor AI rules
├── .github/workflows/          # CI/CD pipelines
├── api_layer/                  # Backend API (FastAPI)
│   ├── src/dbrx_api/
│   │   ├── routes/             # API route handlers
│   │   │   ├── routes_health.py
│   │   │   ├── routes_pipelines.py
│   │   │   ├── routes_recipient.py
│   │   │   ├── routes_schedule.py
│   │   │   └── routes_share.py
│   │   ├── schemas/            # Pydantic models
│   │   │   └── schemas.py
│   │   ├── jobs/               # Databricks Jobs/Pipelines SDK
│   │   │   ├── dbrx_pipelines.py
│   │   │   └── dbrx_schedule.py
│   │   ├── dltshr/             # Delta Sharing SDK
│   │   │   ├── share.py
│   │   │   └── recipient.py
│   │   ├── dbrx_auth/          # Databricks authentication
│   │   ├── monitoring/         # Logging and observability
│   │   ├── main.py             # FastAPI app factory
│   │   ├── settings.py         # Configuration
│   │   ├── dependencies.py     # FastAPI dependencies
│   │   └── errors.py           # Exception handlers
│   ├── tests/
│   │   ├── unit_tests/         # Unit tests (50+ tests)
│   │   └── fixtures/           # Test fixtures
│   ├── Makefile                # Development commands
│   └── pyproject.toml          # Python config
├── config.json                 # Project configuration
├── apilayer_config.json        # Environment-specific config
└── databricks_config.json      # Databricks workspace config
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

### Health
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/health` | Health check |
| GET | `/health/ready` | Readiness check |

### Shares
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/shares` | List all shares |
| GET | `/shares/{name}` | Get share details |
| POST | `/shares` | Create new share |
| DELETE | `/shares/{name}` | Delete share |
| PUT | `/shares/{name}/dataobject/add` | Add tables/views |
| PUT | `/shares/{name}/dataobject/revoke` | Remove tables/views |

### Recipients
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/recipients` | List all recipients |
| GET | `/recipients/{name}` | Get recipient details |
| POST | `/recipients/d2d/{name}` | Create D2D recipient |
| POST | `/recipients/d2o/{name}` | Create D2O (TOKEN) recipient |
| DELETE | `/recipients/{name}` | Delete recipient |

### Pipelines
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/pipelines` | List all pipelines |
| GET | `/pipelines/{name}` | Get pipeline details |
| POST | `/pipelines/{name}/start` | Start pipeline |
| POST | `/pipelines/{name}/stop` | Stop pipeline |
| POST | `/pipelines/{name}/full-refresh` | Full refresh |

### Schedules
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/schedules` | List all schedules (auto-paginated) |
| GET | `/schedules/pipeline/{name}` | List schedules for pipeline |
| POST | `/pipelines/{name}/schedules` | Create schedule |
| PATCH | `/pipelines/{name}/schedules/{job}/cron` | Update cron |
| PATCH | `/pipelines/{name}/schedules/{job}/timezone` | Update timezone |
| DELETE | `/pipelines/{name}/schedules/{job}` | Delete schedule |

**Required Header:** `X-Workspace-URL: https://<workspace>.azuredatabricks.net`

## Development

```bash
# Run tests with coverage
make test

# Run linters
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
- [Confluence](https://jlldigitalproductengineering.atlassian.net/wiki/spaces/DP/pages/20491567149/Enterprise+Delta+Share+Application)
- [API Docs (Swagger)](http://localhost:8000/) - Local development
