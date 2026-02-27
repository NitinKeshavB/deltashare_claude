# Delta Share API - Logging and Observability

**Labels:** deltashare, api, logging, monitoring, observability

---

## Logging Strategy

### Architecture

```
Loguru Logger
    ├── Console (stdout) - Always enabled, DEBUG
    ├── Azure Blob Storage - Optional, DEBUG
    ├── PostgreSQL - Optional, WARNING+
    └── Datadog - Optional, DEBUG
```

### Log Sinks

| Sink | Enable Setting | Min Level | Use Case |
|------|----------------|-----------|----------|
| Console | Always enabled | DEBUG | Development, container logs |
| Azure Blob | `enable_blob_logging=true` | DEBUG | Persistent log storage |
| PostgreSQL | `enable_postgresql_logging=true` | WARNING+ | Critical logs, audit |
| Datadog | `enable_datadog_logging=true` | DEBUG | APM, monitoring, dashboards |

---

## Log Levels

| Level | When Used |
|-------|-----------|
| DEBUG | Detailed diagnostic information |
| INFO | General operational messages |
| WARNING | Validation errors, recoverable issues |
| ERROR | Exceptions, Databricks errors, connection failures |

### Enabling Debug Logging

```env
# In .env or Azure App Settings
LOG_LEVEL=DEBUG
```

---

## Request Context Middleware

Captures per-request:

| Field | Description |
|-------|-------------|
| Request ID | UUID for request tracing |
| Client IP | Client IP address |
| User identity | From headers |
| User Agent | Client user agent |
| Request path | URL path |
| Request body | JSON-safe body (for logging) |
| Response status code | HTTP status |
| Duration | Request duration |

---

## Monitoring

### Datadog Integration

| Setting | Description |
|--------|-------------|
| dd_api_key | Datadog API key |
| dd_service | Service name (e.g., deltashare-api) |
| dd_env | Environment (optional, auto-detected) |

### Health Check Endpoints

| Endpoint | Purpose |
|----------|---------|
| `GET /api/health` | Basic health (status, version, timestamp) |
| `POST /api/health/logging/test` | Test logging connectivity (Blob, PostgreSQL, Datadog) |
| `GET /api/workflow/health` | Workflow system health (if enabled) |

### Health Check Examples

```bash
# Basic health check
curl https://api-dev.jll.com/udp/dltshr/api/health

# Test logging connectivity
curl -X POST https://api-dev.jll.com/udp/dltshr/api/health/logging/test \
  -H "X-Workspace-URL: https://adb-xxx.azuredatabricks.net" \
  -H "Ocp-Apim-Subscription-Key: your-key"

# Workflow health (if enabled)
curl https://api-dev.jll.com/udp/dltshr/api/workflow/health \
  -H "X-Workspace-URL: https://adb-xxx.azuredatabricks.net" \
  -H "Ocp-Apim-Subscription-Key: your-key"
```

---

## Error Handling and Logging

| Error Type | HTTP Status | Logged As |
|------------|-------------|-----------|
| Pydantic validation | 422 | WARNING with validation_errors |
| Databricks Unauthenticated | 401 | ERROR |
| Databricks PermissionDenied | 403 | ERROR |
| Databricks NotFound | 404 | ERROR |
| Databricks BadRequest | 400 | ERROR |
| DatabricksError (generic) | 502 | ERROR |
| Connection error | 503 | ERROR |
| Unhandled exception | 500 | ERROR with exc_info |

### Logged Context

- http_status, status_code
- http_method, url_path
- error_type, error_message
- request_body (JSON)
- response_body (JSON)

---

## Audit Trail

- **PostgreSQL handler:** Logs to `application_logs` table (when enabled)
- **Workflow:** SCD Type 2 in domain database tracks all changes
- **audit_trail table:** Append-only event log for workflow changes

---

## Troubleshooting

### Common Issues

| Issue | Cause | Solution |
|-------|-------|----------|
| No logs in Blob | enable_blob_logging=false | Set to true, verify SAS URL |
| No logs in PostgreSQL | enable_postgresql_logging=false | Set to true, verify connection string |
| Datadog not receiving | dd_api_key missing/invalid | Verify API key, dd_service |
| High log volume | LOG_LEVEL=DEBUG in production | Use INFO or WARNING in production |

### Debug Checklist

1. Verify `LOG_LEVEL` environment variable
2. Check Azure Blob SAS URL validity
3. Verify PostgreSQL connection string
4. Confirm Datadog API key and service name
5. Use `POST /api/health/logging/test` to validate sinks

---

## Alerting

| Configuration | Location |
|---------------|----------|
| Alert emails | apilayer_config.json `alerting.emails` |
| Datadog alerts | Configured in Datadog dashboard |

---

**Document Version:** 1.0 | **Last Updated:** 2025-02-25
