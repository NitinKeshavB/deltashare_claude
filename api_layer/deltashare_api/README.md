# DeltaShare API

FastAPI backend service for Databricks Delta Sharing operations. Enables data engineering teams to share Databricks assets (tables, views, schemas) with internal and external clients via REST API.

## Requirements

- Python 3.12+
- Make (cmake)
- Git

## Quick Start

```bash
# Clone and navigate
cd api_layer/deltashare_api

# Install dev dependencies
make install

# Create .env file (see Environment Variables section)
cp .env.example .env

# Run development server
make run-dev

# API available at http://localhost:8000
# Swagger docs at http://localhost:8000/docs
```

## Project Structure

```
deltashare_api/
├── src/dbrx_api/           # Main application code
│   ├── main.py             # FastAPI app factory
│   ├── routes_*.py         # API route handlers
│   ├── schemas.py          # Pydantic request/response models
│   ├── settings.py         # Configuration management
│   ├── dependencies.py     # FastAPI dependencies
│   ├── errors.py           # Exception handlers
│   ├── dltshr/             # Delta Sharing business logic
│   │   ├── share.py        # Share operations
│   │   └── recipient.py    # Recipient operations
│   ├── dbrx_auth/          # Databricks authentication
│   │   ├── token_gen.py    # OAuth token generation
│   │   └── token_manager.py# Cached token management
│   ├── keyvault/           # Azure Key Vault client
│   └── monitoring/         # Logging and observability
├── tests/
│   ├── unit_tests/         # Unit tests
│   ├── integration_tests/  # Integration tests
│   └── fixtures/           # Test fixtures
├── pyproject.toml          # Project configuration
├── Makefile                # Development commands
└── .env                    # Environment variables (not committed)
```

## Make Commands

| Command | Description |
|---------|-------------|
| `make install` | Install all dev dependencies |
| `make run-dev` | Start development server (port 8000) |
| `make test` | Run tests with coverage report |
| `make test-quick` | Run tests without coverage |
| `make lint` | Run all linters (black, isort, flake8, pylint, mypy) |
| `make clean` | Remove build artifacts and cache |
| `make build` | Build distribution package |
| `make serve-coverage-report` | Serve HTML coverage report |

## Testing

```bash
# Run all tests with coverage
make test

# Run specific test file
pytest tests/unit_tests/test_routes_share.py -v

# Run tests matching pattern
pytest -k "test_create" -v

# Run with print output
pytest -s
```

**Current Coverage:** 79%+

## Environment Variables

Create a `.env` file in the project root:

```env
# Databricks Authentication (Required)
CLIENT_ID=<azure-service-principal-client-id>
CLIENT_SECRET=<azure-service-principal-secret>
ACCOUNT_ID=<databricks-account-id>

# Optional - Token Caching
DATABRICKS_TOKEN=<cached-token>
TOKEN_EXPIRES_AT_UTC=<expiry-iso-format>

# Azure Key Vault (Production)
AZURE_KEY_VAULT_URL=https://<vault-name>.vault.azure.net/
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
| PUT | `/shares/{name}/dataobject/add` | Add tables/views to share |
| PUT | `/shares/{name}/dataobject/revoke` | Remove tables/views |
| POST | `/shares/{name}/recipients/{recipient}` | Add recipient to share |
| DELETE | `/shares/{name}/recipients/{recipient}` | Remove recipient |

### Recipients
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/recipients` | List all recipients |
| GET | `/recipients/{name}` | Get recipient details |
| POST | `/recipients/d2d/{name}` | Create D2D recipient |
| POST | `/recipients/d2o/{name}` | Create D2O (TOKEN) recipient |
| DELETE | `/recipients/{name}` | Delete recipient |
| POST | `/recipients/{name}/rotate` | Rotate recipient token |
| PUT | `/recipients/{name}/ip/add` | Add IP addresses |
| PUT | `/recipients/{name}/ip/revoke` | Remove IP addresses |

**Required Header:** `X-Workspace-URL: https://<workspace>.azuredatabricks.net`

## Code Quality

```bash
# Run all linters
make lint

# Individual tools
black src/                    # Format code
isort src/                    # Sort imports
flake8 src/                   # Lint code
pylint src/                   # Static analysis
mypy src/                     # Type checking

# Pre-commit hooks (auto-runs on commit)
pre-commit install
pre-commit run --all-files
```

### Style Guide
- **Line length:** 119 characters
- **Imports:** Single line, alphabetically sorted
- **Docstrings:** Google style
- **Type hints:** Required for all public functions

## Architecture

```
┌─────────────┐     ┌──────────────┐     ┌─────────────────┐
│   Routes    │ ──▶ │   Services   │ ──▶ │  Databricks SDK │
│ (FastAPI)   │     │ (dltshr/*.py)│     │                 │
└─────────────┘     └──────────────┘     └─────────────────┘
       │                   │
       ▼                   ▼
┌─────────────┐     ┌──────────────┐
│  Schemas    │     │ Token Manager│
│ (Pydantic)  │     │   (Cached)   │
└─────────────┘     └──────────────┘
```

**Key Patterns:**
- Layered architecture (Routes → Services → SDK)
- Dependency injection via FastAPI `Depends()`
- Centralized token caching (thread-safe)
- Comprehensive error handling with proper HTTP status codes

## Troubleshooting

| Issue | Solution |
|-------|----------|
| Import errors | Run `make install` to install dependencies |
| Token expired | Delete `DATABRICKS_TOKEN` from .env, restart server |
| 502 Bad Gateway | Verify `X-Workspace-URL` header is correct |
| Permission denied | Check service principal has required Databricks permissions |

## Links

- [API Docs (Swagger)](http://localhost:8000/docs) - Local development
- [Confluence Documentation](https://jlldigitalproductengineering.atlassian.net/wiki/spaces/DP/pages/20491567149/Enterprise+Delta+Share+Application)
- [GitHub Repository](https://github.com/JLLT-Apps/JLLT-EDP-DeltaShare)
