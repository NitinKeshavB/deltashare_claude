# Delta Share API - Postman Collections

Postman collections for the Databricks Delta Share API. These collections cover all 10 API domains and provide ready-to-use requests for testing and exploring the API.

## Collections

| Collection | Requests | Description |
|------------|----------|-------------|
| **Health_API** | 2 | Health check and readiness probes |
| **Catalog_API** | 5 | Unity Catalog operations (create, get, list catalogs, workspace bindings) |
| **Recipients_API** | 10 | Recipient CRUD, token rotation, expiration updates, IP access lists |
| **Shares_API** | 8 | Share CRUD, data object management, recipient permissions |
| **Pipelines_API** | 10 | DLT pipeline CRUD, notifications, continuous mode, full refresh |
| **Jobs_API** | 9 | Databricks job management (merge incremental, full refresh) |
| **Schedule_API** | 10 | Job scheduling (CRON, timezone, pause/unpause, notifications) |
| **Metrics_API** | 2 | Pipeline execution metrics |
| **Tenant_API** | 14 | Tenant, region, and project CRUD for onboarding |
| **Workflow_API** | 5 | Share pack and tenant pack upload, validation, and status |

**Total: 75 requests across 10 collections**

## Setup

### 1. Import Collections

1. Open Postman and click **Import** (or press Ctrl+O / Cmd+O).
2. Drag and drop all `.postman_collection.json` files from this directory, or use **Choose Files** to select them.
3. All 10 collections will appear in your sidebar.

### 2. Configure Collection Variables

Each collection uses the following variables. Set them at the collection level or in a Postman environment:

| Variable | Description | Example |
|----------|-------------|---------|
| `base_url` | Base URL of the Delta Share API | `http://localhost:8000` or `https://your-apim-gateway.azure-api.net` |
| `workspace_url` | Databricks workspace URL (sent as `X-Workspace-URL` header) | `https://adb-1234567890.azuredatabricks.net` |
| `subscription_key` | Azure API Management subscription key (sent as `Ocp-Apim-Subscription-Key` header) | `your-apim-subscription-key` |

**To set variables:**

1. Click the collection name in the sidebar.
2. Go to the **Variables** tab.
3. Fill in the **Current value** for each variable.
4. Click **Save**.

Alternatively, create a Postman **Environment** with these variables to switch between local, dev, UAT, and production configurations.

### 3. Authentication Notes

- **Local development**: The `subscription_key` is not enforced. Set `base_url` to `http://localhost:8000`.
- **Azure-deployed API**: Both `subscription_key` and a valid `workspace_url` are required for all non-health endpoints.
- **Workflow endpoints**: The `workspace_url` header is not needed -- the workspace URL comes from the YAML metadata in the uploaded share pack.

## Quick Start

1. **Start with Health_API** -- run the health check to confirm the API is reachable.
2. **Try Catalog_API** -- list catalogs to verify Databricks workspace connectivity.
3. **Explore Recipients_API and Shares_API** -- these are the core Delta Sharing operations.
4. **Use Workflow_API** for end-to-end share pack provisioning (requires the workflow feature flag to be enabled).
