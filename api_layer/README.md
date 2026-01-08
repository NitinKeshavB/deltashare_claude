# DeltaShare API

FastAPI backend service for Databricks Delta Sharing operations. Enables data engineering teams to share Databricks assets (tables, views, schemas) with internal and external clients via REST API.

## Requirements

- Python 3.12+
- Make (cmake)
- Git

## Quick Start

```bash
# Navigate to api_layer
cd api_layer

# Install dev dependencies
make install

# Create .env file (see Configuration section)
# Edit with your credentials

# Run development server
make run-dev

# API available at http://localhost:8000
# Swagger docs at http://localhost:8000/
```

## Project Structure

```
api_layer/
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
│   └── monitoring/         # Logging and observability
├── tests/
│   ├── unit_tests/         # Unit tests
│   ├── integration_tests/  # Integration tests
│   └── fixtures/           # Test fixtures
├── app.py                  # WSGI entry point (Azure)
├── startup.sh              # Azure startup script
├── requirements.txt        # Production dependencies
├── Makefile                # Development commands
└── .env                    # Environment variables (not committed)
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
| `dltshr_workspace_url` | `None` | Reference workspace URL |
| `databricks_token` | `None` | Cached OAuth token (auto-managed) |
| `token_expires_at_utc` | `None` | Token expiry (auto-managed) |

#### Azure Blob Logging (Optional)

| Variable | Default | Description |
|----------|---------|-------------|
| `enable_blob_logging` | `false` | Enable blob logging |
| `azure_storage_account_url` | `None` | Storage account URL |
| `azure_storage_logs_container` | `deltashare-logs` | Container name |

#### PostgreSQL Logging (Optional)

| Variable | Default | Description |
|----------|---------|-------------|
| `enable_postgresql_logging` | `false` | Enable DB logging |
| `postgresql_connection_string` | `None` | Connection string |
| `postgresql_log_table` | `application_logs` | Table name |
| `postgresql_min_log_level` | `WARNING` | Min level: WARNING, ERROR, CRITICAL |

### Local Development (.env file)

Create a `.env` file in `api_layer/`:

```env
# Databricks Authentication (Required)
client_id=your-service-principal-client-id
client_secret=your-service-principal-secret
account_id=your-databricks-account-id

# Optional
dltshr_workspace_url=https://adb-xxx.azuredatabricks.net

# Blob Logging (Optional)
enable_blob_logging=false
azure_storage_account_url=
azure_storage_logs_container=deltashare-logs

# PostgreSQL Logging (Optional)
enable_postgresql_logging=false
postgresql_connection_string=
postgresql_log_table=application_logs
postgresql_min_log_level=WARNING
```

### Azure Web App Deployment

Set these in **Configuration > Application settings**:

```
client_id = <your-client-id>
client_secret = <your-secret>
account_id = <your-account-id>
```

The app will automatically detect Azure Web App and read from App Settings.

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
| Token expired | Delete `databricks_token` from .env, restart server |
| 502 Bad Gateway | Verify `X-Workspace-URL` header is correct |
| Permission denied | Check service principal has required Databricks permissions |
| Config not loading | Check `.env` file exists in `api_layer/` directory |

## Links

- [API Docs (Swagger)](http://localhost:8000/) - Local development
- [Confluence Documentation](https://jlldigitalproductengineering.atlassian.net/wiki/spaces/DP/pages/20491567149/Enterprise+Delta+Share+Application)
- [GitHub Repository](https://github.com/JLLT-Apps/JLLT-EDP-DeltaShare)
