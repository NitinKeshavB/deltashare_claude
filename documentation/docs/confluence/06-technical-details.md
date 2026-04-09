# Delta Share API - Technical Details

**Labels:** deltashare, api, technical, openapi, postman

---

## API Base Configuration

| Setting | Value |
|---------|-------|
| **Base Path** | `/api` |
| **Required Header** | `X-Workspace-URL: https://<workspace>.azuredatabricks.net` |
| **Auth Header** | `Ocp-Apim-Subscription-Key` or `Subscription-Key` |
| **Content-Type** | `application/json` |

---

## API Contracts

### AddDataObjectsRequest

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| tables | List[str] | No | Full names: catalog.schema.table |
| views | List[str] | No | Full names: catalog.schema.view |
| schemas | List[str] | No | Two-part: catalog.schema_name |

**Example:**
```json
{
  "tables": ["catalog.schema.table1", "catalog.schema.table2"],
  "views": ["catalog.schema.view1"],
  "schemas": ["catalog.schema"]
}
```

### CreatePipelineRequest

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| target_catalog_name | string | Yes | Target catalog |
| target_schema_name | string | Yes | Target schema |
| configuration | object | Yes | Pipeline config (see below) |
| notifications_list | List[str] | No | Emails or AD groups |
| tags | Dict[str, str] | No | Pipeline tags |
| serverless | bool | No | Use serverless (default: false) |

**Pipeline Configuration Keys:**

| Key | Required | Description |
|-----|----------|-------------|
| pipelines.source_table | Yes | catalog.schema.table format |
| pipelines.keys | Yes | Primary key column(s), comma-separated |
| pipelines.target_table | Yes | Target table name |
| pipelines.scd_type | Yes | "1" or "2" |
| pipelines.sequence_by | No | Auto: _commit_version |
| pipelines.delete_expr | No | Auto: _change_type = 'delete' |

### CreateCatalogRequest

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| comment | string | No | Catalog description |
| external_location | string | No | External location name |

**Example:**
```json
{
  "comment": "My Delta Share catalog",
  "external_location": "my_external_location"
}
```

### CreateScheduleRequest

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| cron_expression | string | Yes | Quartz cron (6 fields) |
| time_zone | string | Yes | e.g., America/New_York |

**Quartz Cron Format:**
```
second minute hour day-of-month month day-of-week
0 0 12 * * ?    = Daily at noon
0 */15 * * * ?  = Every 15 minutes
0 30 9 ? * MON-FRI = Weekdays at 9:30 AM
```

---

## API Definition

- **OpenAPI Spec:** Generate via `make generate-openapi` (output: `api_layer/apim_openapi/openapi.json`)
- **OpenAPI Version:** 3.0.3 (Azure APIM compatible)
- **Swagger UI:** `https://api-dev.jll.com/udp/dltshr/` (when dev server running)
- **ReDoc:** `https://api-dev.jll.com/udp/dltshr/redoc`
- **OpenAPI JSON:** `https://api-dev.jll.com/udp/dltshr/openapi.json`

---

## API Status Codes

| Code | Meaning | Typical Cause |
|------|---------|---------------|
| 200 | OK | Successful GET, PUT, PATCH |
| 201 | Created | Successful POST (resource created) |
| 204 | No Content | Successful DELETE or empty result |
| 400 | Bad Request | Invalid parameters, malformed request |
| 401 | Unauthorized | Invalid subscription key, Databricks auth failed |
| 403 | Forbidden | Access denied to Databricks resource |
| 404 | Not Found | Share, recipient, or resource not found |
| 409 | Conflict | Resource already exists; or **`DELETE /api/pipelines/{name}`** preflight failed (no/ambiguous DB row, missing `share_id`, non–3-tier `target_table`) — use share pack DELETE workflow |
| 422 | Unprocessable Entity | Pydantic validation error |
| 500 | Internal Server Error | Unhandled exception |
| 502 | Bad Gateway | Databricks service error |
| 503 | Service Unavailable | Connection to Databricks failed |

### Troubleshooting by Status

| Status | Action |
|--------|--------|
| 401 | Verify `X-Workspace-URL` and `Subscription-Key` headers |
| 400 Invalid workspace URL | Use format: `https://adb-xxx.azuredatabricks.net` |
| 502 Workspace unreachable | Check workspace URL is accessible, DNS resolution |
| 403 | Verify service principal has Databricks permissions |
| 404 | Check resource name spelling, case sensitivity |
| 409 (pipeline delete) | Fix data in PostgreSQL or use `POST /api/workflow/sharepack/upload_and_validate` (DELETE strategy); see [END_TO_END_AND_NEXT.md](../END_TO_END_AND_NEXT.md) |

---

### DELETE `/api/pipelines/{name}`

Requires **`domain_db_connection_string`** (domain pool available). Order: preflight → revoke target from Delta Share → update share `share_assets` → delete pipeline in Databricks → soft-delete `deltashare.pipelines` row.

| HTTP | Meaning |
|------|---------|
| **204** | Success |
| **400** | Revoke/classify step returned an error (e.g. share or object mismatch) |
| **409** | Preflight failed: no DB, zero/multiple current rows for name, missing `share_id`, or `target_table` not `catalog.schema.object` |
| **500** | Share `share_assets` persistence failed after a successful revoke (Databricks and share state may be inconsistent until repaired) |
| **502/503** | Databricks SDK / connectivity errors (as for other routes) |

**Headers:** On partial failure after Databricks delete, **`X-DB-Sync-Status: failed`** may be set when the pipeline row soft-delete fails.

---

## API Usage Examples

### cURL - List Shares

```bash
curl -H "X-Workspace-URL: https://adb-xxx.azuredatabricks.net" \
     -H "Ocp-Apim-Subscription-Key: your-key" \
     https://api-dev.jll.com/udp/dltshr/api/shares
```

### cURL - Create D2O Recipient

```bash
curl -X POST \
     -H "X-Workspace-URL: https://adb-xxx.azuredatabricks.net" \
     -H "Ocp-Apim-Subscription-Key: your-key" \
     "https://api-dev.jll.com/udp/dltshr/api/recipients/d2o/partner?description=Partner%20recipient"
```

### cURL - Create Pipeline

```bash
curl -X POST \
     -H "X-Workspace-URL: https://adb-xxx.azuredatabricks.net" \
     -H "Ocp-Apim-Subscription-Key: your-key" \
     -H "Content-Type: application/json" \
     -d '{"target_catalog_name":"dltshr_dev","target_schema_name":"silver","configuration":{"pipelines.source_table":"dltshr_dev.bronze.source","pipelines.keys":"id","pipelines.target_table":"target","pipelines.scd_type":"1"},"serverless":true}' \
     https://api-dev.jll.com/udp/dltshr/api/pipelines/my_pipeline
```

### Python - Using requests

```python
import requests

base_url = "https://api-dev.jll.com/udp/dltshr"
headers = {
    "X-Workspace-URL": "https://adb-xxx.azuredatabricks.net",
    "Ocp-Apim-Subscription-Key": "your-key",
    "Content-Type": "application/json"
}

# List shares
response = requests.get(f"{base_url}/api/shares", headers=headers)
shares = response.json()

# Create share
response = requests.post(
    f"{base_url}/api/shares/my_share",
    params={"description": "Test share"},
    headers=headers
)
```

---

## Share Pack Definition

### YAML Structure

```yaml
metadata:
  version: "1.0"
  workspace_url: "https://adb-xxx.azuredatabricks.net"
  strategy: "NEW"  # NEW, UPDATE, or DELETE
  business_line: "Data Engineering"
  delta_share_region: "AM"  # AM or EMEA
  contact_email: "team@example.com"
  requestor: "user@example.com"
  approver: "manager@example.com"

recipient:
  - name: "partner_company"
    type: "D2D"
    data_recipient_global_metastore_id: "azure:eastus:uuid"
    description: "Partner company recipient"

  - name: "external_client"
    type: "D2O"
    description: "External client"
    ip_addresses:
      - "192.168.1.0/24"

share:
  - name: "analytics_share"
    description: "Shared analytics data"
    share_assets_to_add:
      - catalog.schema.sales_table
      - catalog.schema.customer_view
    recipients_to_add:
      - partner_company
      - external_client

pipeline:
  - name: "sales_pipeline"
    source_table: "catalog.bronze.raw_sales"
    keys: ["sale_id", "timestamp"]
    target_catalog: "catalog"
    target_schema: "silver"
    target_table: "processed_sales"
    scd_type: "2"
    notifications:
      - "team@example.com"
```

### Explicit Share Assets (UPDATE strategy)

```yaml
shares:
  - name: my_share
    share_assets_to_add:
      - catalog.schema.new_table
    share_assets_to_remove:
      - catalog.schema.old_table
    recipients_to_add:
      - new_recipient
    recipients_to_remove:
      - old_recipient
```

---

## Postman Collection

### Import Instructions

1. Open Postman
2. Click **Import**
3. Select JSON files from `api_layer/postman_collection/`
4. Configure collection variables

### Collection Variables

| Variable | Description |
|----------|-------------|
| base_url | `https://api-dev.jll.com/udp/dltshr` |
| workspace_url | `https://adb-xxxx.azuredatabricks.net` |
| subscription_key | API subscription key |

### Available Collections

| Collection | Endpoints |
|------------|-----------|
| Health_API | 2 |
| Shares_API | 8 |
| Recipients_API | 10 |
| Catalog_API | 3 |
| Pipelines_API | 10 |
| Schedule_API | 7 |
| Metrics_API | 4 |
| Workflow_API | 4 |

**Total: 48 endpoints**

---

## Database Models (Workflow)

### SCD Type 2 Pattern

| Field | Description |
|-------|-------------|
| record_id | Surrogate key (UUID) |
| {entity}_id | Business key |
| effective_from | Version start |
| effective_to | Version end |
| is_current | Latest version flag |
| is_deleted | Soft delete flag |
| version | Sequential version |

### Tables (16 total)

**SCD2 Mutable (11):** tenants, tenant_regions, projects, requests, share_packs, recipients, shares, pipelines, users, ad_groups, databricks_objects

**Append-Only (5):** job_metrics, project_costs, sync_jobs, notifications, audit_trail

---

## Databricks Patterns

### DLT Pipeline Configuration

- **Source table:** Must exist, CDF enabled (auto-enabled if needed)
- **Keys:** Must exist as columns in source table
- **Target:** Catalog and schema created if needed

### Delta Sharing API Usage

- Shares: `w_client.shares.list_shares()`, `create_share()`, etc.
- Recipients: `w_client.recipients.list()`, `create_recipient_d2d()`, etc.
- Data objects: `add_data_object_to_share()`, `revoke_data_object_from_share()`

---

## API Base URLs

| Environment | URL |
|-------------|-----|
| Development | `https://api-dev.jll.com/udp/dltshr` |
| UAT | `https://api-uat.jll.com/udp/dltshr` |
| Production | `https://api.jll.com/udp/dltshr` |

---

**Document Version:** 1.1 | **Last Updated:** 2026-04-09
