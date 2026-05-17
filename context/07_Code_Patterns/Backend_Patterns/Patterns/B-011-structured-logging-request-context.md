# B-011: Structured JSON Logging + Request Context

**State**: stable
**Language**: Python 3.12+
**Layer**: Monitoring

## Intent
Emit Splunk-compatible JSON to stdout for every log line, with `jll-request-id` carried through async code via `contextvars`, plus optional fan-out to Azure Blob Storage, PostgreSQL (`WARNING+`), Splunk HEC, and Datadog APM.

## When to use
- Always. Loguru is the standard logger; stdlib `logging` is bridged to it via the formatter.

## When NOT to use
- Use `print()` only in scripts under `scripts/` that are not part of the runtime.

## Structure
```
src/dbrx_api/monitoring/
  ├── logger.py                # loguru + stdlib JSON stdout setup
  ├── structured_log.py        # StructuredFormatter (Splunk-compatible JSON)
  ├── request_id_context.py    # jll-request-id contextvar
  ├── request_context.py       # FastAPI middleware: capture request_id, client_ip, user, ua, path
  ├── azure_blob_handler.py    # optional sink
  ├── postgresql_handler.py    # optional sink (WARNING+ only)
  ├── splunk.py                # Splunk HEC client
  ├── forwarding.py            # bridges structured log → splunk
  └── apm.py                   # Datadog APM (ddtrace) bootstrap
```

## Key invariants
- [ ] Every JSON log line has: `timestamp`, `level`, `logger`, `message`, `jll_request_id`, `dd_service`, plus structured extras.
- [ ] `dd_service` defaults to `deltashare-api` (API) or `deltashare-worker` (worker).
- [ ] `jll-request-id` is set by the request-context middleware; if missing, generate a UUID.
- [ ] Optional sinks are **all gated by env flags**: `enable_blob_logging`, `enable_postgresql_logging`, `enable_datadog_apm`, `splunk_hec_token`.
- [ ] PostgreSQL sink only takes `WARNING+` (configurable via `postgresql_min_log_level`).
- [ ] Splunk `source` defaults to `{dd_service}-{ENVIRONMENT}`.

## Example (minimal)
```python
from loguru import logger
from dbrx_api.monitoring.request_id_context import current_request_id

logger.bind(jll_request_id=current_request_id()).info(
    "share created", share_name=name, workspace_url=workspace_url
)
```

## Test strategy
- Capture loguru sink into a list; invoke a route; assert the JSON line contains `jll_request_id` and the expected extras.
- Sink tests: stub Azure Blob / asyncpg / Splunk HEC; assert payloads land in each sink.

## Related patterns
- B-001 FastAPI Application Factory (wires middleware here).
