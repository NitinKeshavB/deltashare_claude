# Logging Guidelines

## What should we log

- **Authentication, Authorization, and Access:** successful and failed authentication and authorizations, system access, data access, and application access
- **Changes:** changes to systems or applications, changes to data (creation and destruction), and application installation changes
- **Availability:** startup and shutdown of systems and applications, faults and errors that affect application availability
- **Resources:** exhausted resources, exceeded capacities, and connectivity issues
- **Threats:** invalid inputs and security issues known to affect the application

## Best practices

- Categorize by severity: debug, info, warning, error, critical
- Emit structured key-value JSON that is easy to parse and search

## Key fields

### Application tracing

- `timestamp`: event time (UTC)
- `thread`: thread name
- `severity`: log level
- `logger`: logger name
- `method`: method name
- `jll-request-id`: request correlation ID
- `message`: log message body
- `Stacktrace` (optional): error/exception trace

### Requests

- `timestamp`: event time (UTC)
- `host`: host of the service
- `url`: full request URL
- `request`: request line (for example `GET /api/v1/health`)
- `http_status`: HTTP status code
- `jll-request-id`: correlation ID for the request
- `elapsed_time`: round trip time in milliseconds
- `app_id`: application ID
- `app_name`: application name
- `client_info`: client/user agent information

## Canonical field names

Application traces and request logs use the canonical schema (e.g. `jll-request-id`, `Stacktrace`, `elapsed_time`).

## Implementation in this repository (`dbrx_api.monitoring.structured_log`)

- **Application traces** on stdout / Splunk: the **canonical application fields** above are emitted first (in that order). Any other structured attributes (for example `client_ip`, `request_path`, `error` from middleware or `logger.info(..., key=value)`) are emitted as **additional top-level keys** after the canonical block (sorted alphabetically) so Splunk can extract fields without a nested `details` object. The **`method`** field is the Loguru call-site function name (not the stdlib bridge).
- **Request logs** (one line per HTTP request from `RequestContextMiddleware`) use **only** the canonical request fields; they are emitted with `request_log_schema_only=True` so they are not mixed with application-trace fields.

### Per-class loggers (EDP SDK pattern)

Use `get_class_logger(__name__, "ClassName")` as a **class attribute** named `logger` so the JSON `logger` field is `module.path.ClassName` (filterable in Splunk / APM). The adapter accepts keyword arguments like Loguru (`self.logger.info("msg", key=value)`) and merges request context from middleware when available.

```python
from dbrx_api.monitoring.structured_log import get_class_logger

class TokenManager:
    logger = get_class_logger(__name__, "TokenManager")

    def get_token(self):
        self.logger.debug("Reusing cached token", expires_in_seconds=120)
```

For Pydantic models, use a `typing.ClassVar` (see `PipelineConfig._cls_logger` in `workflow/models/share_pack.py`).

For **module-level** functions (routes, orchestrator functions), use `logger = get_module_logger(__name__)` so the JSON `logger` field is the module path while keeping Loguru-style keyword arguments.
