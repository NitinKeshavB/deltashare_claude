# Datadog Logging Integration

## Overview

This project integrates Datadog for **logging only** (no tracing/APM). Logs are automatically sent to Datadog via HTTP API when enabled.

## Configuration

### Environment Variables

**Required:**
```bash
DD_API_KEY=your-datadog-api-key
DD_SERVICE=deltashare-api
ENABLE_DATADOG_LOGGING=true
```

**Optional:**
```bash
DD_ENV=dev                    # Environment (dev/uat/prod) - or use ENVIRONMENT
DD_SITE=us3.datadoghq.com     # Datadog site (default: us3.datadoghq.com)
```

### Local Development

Add these to `api_layer/.env`:
```bash
DD_API_KEY=your-api-key
DD_SERVICE=deltashare-api-local  # Use different name for local testing
ENABLE_DATADOG_LOGGING=true
DD_ENV=dev
```

### Production (Azure App Service)

Add these as App Settings in Azure Portal:
- `DD_API_KEY`
- `DD_SERVICE`
- `ENABLE_DATADOG_LOGGING=true`
- `DD_ENV` (optional)
- `DD_SITE` (optional, defaults to `us3.datadoghq.com`)

## How It Works

1. **Loguru Logger** receives application logs
2. **DatadogLogHandler** formats logs as JSON with Datadog metadata
3. **HTTP API** sends logs to `https://http-intake.logs.{DD_SITE}/v1/input/{DD_API_KEY}`
4. **Async Delivery** uses `aiohttp` for non-blocking sends
5. **Retry Logic** automatically retries on failures (up to 3 times)

## Usage

Logs are automatically sent to Datadog when enabled. No code changes needed:

```python
from loguru import logger

# All these logs go to Datadog automatically
logger.info("Application started")
logger.warning("Low memory", memory_usage=85)
logger.error("Failed to connect", host="example.com")
```

## Verification

1. **Check Terminal**: Look for initialization messages:
   ```
   Datadog logger initialized service=deltashare-api env=dev site=us3.datadoghq.com
   Datadog logging enabled service=deltashare-api env=dev site=us3.datadoghq.com
   ```

2. **Check Datadog UI**:
   - Go to Datadog → **Logs**
   - Filter by: `service:{your-service-name}`
   - Logs should appear within seconds

## Dependencies

Only one dependency is needed:
```txt
aiohttp>=3.9.0,<4.0.0
```

No Datadog SDK or tracing libraries required.

## Implementation Details

- **Handler**: `api_layer/src/dbrx_api/monitoring/datadog_handler.py`
- **Settings**: `api_layer/src/dbrx_api/settings.py`
- **Logger Integration**: `api_layer/src/dbrx_api/monitoring/logger.py`
- **App Configuration**: `api_layer/src/dbrx_api/main.py`

Logs are sent as structured JSON with Datadog metadata (service, environment, timestamp, status, message, logger info, error details if present).
