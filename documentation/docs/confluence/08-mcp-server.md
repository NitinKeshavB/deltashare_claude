# Delta Share API - MCP Server

**Labels:** deltashare, mcp, ai-integration, tools, cursor, agents

---

## Overview

The MCP (Model Context Protocol) Server exposes the Delta Share FastAPI endpoints as **structured tools** that AI agents (Cursor, Claude, custom chatbots) can invoke directly. Instead of agents constructing raw HTTP requests, the MCP server presents each API capability as a typed, documented tool with validated inputs and outputs.

### Design Principles

| Principle | Description |
|-----------|-------------|
| **Thin adapter** | No business logic in the MCP layer; it delegates 1:1 to the existing FastAPI endpoints |
| **OpenAPI-driven** | Tool definitions generated from the OpenAPI 3.0 spec, keeping MCP tools in sync with API changes |
| **Auth passthrough** | `Ocp-Apim-Subscription-Key` and `X-Workspace-URL` passed as tool context, not per-call |
| **Read-safe by default** | GET tools are auto-approved; mutating tools (POST/PUT/DELETE) require confirmation |

---

## Architecture

```
AI Agent / Chatbot / Cursor
        │
        │  MCP Protocol (stdio or SSE)
        ▼
┌─────────────────────────────┐
│       MCP Server            │
│                             │
│  Tool Context:              │
│   - subscription_key        │
│   - workspace_url           │
│                             │
│  Tools:                     │
│   list_shares()             │
│   get_share()               │
│   create_share()            │
│   create_recipient()        │
│   add_recipients_to_share() │
│   get_pipeline()            │
│   create_dlt_pipeline_serverless()│
│   list_schedules()          │
│   upload_share_pack()       │
│   get_share_pack_status()   │
│   ...                       │
└────────────┬────────────────┘
             │  HTTPS / JSON
             ▼
┌─────────────────────────────┐
│  Delta Share FastAPI API    │
│  (existing production API)  │
└────────────┬────────────────┘
             │
             ▼
     Databricks Workspaces
```

---

## Tool Inventory

### Discovery & Read Tools (GET)

These tools are safe to call without confirmation. They read existing state.

| Tool Name | API Endpoint | Description |
|-----------|-------------|-------------|
| `list_shares` | `GET /api/shares` | List all shares, optional prefix filter |
| `get_share` | `GET /api/shares/{share_name}` | Get share details including data objects |
| `list_recipients` | `GET /api/recipients` | List all recipients |
| `get_recipient` | `GET /api/recipients/{recipient_name}` | Get recipient details (auth type, IPs) |
| `list_pipelines` | `GET /api/pipelines` | List all DLT pipelines |
| `get_pipeline` | `GET /api/pipelines/{pipeline_name}` | Get pipeline config and state |
| `list_schedules` | `GET /api/schedules` | List all scheduled jobs |
| `list_schedules_for_pipeline` | `GET /api/schedules/pipeline/{pipeline_name}` | Schedules for a specific pipeline |
| `get_pipeline_metrics` | `GET /api/pipelines/{pipeline_name}/metrics` | Pipeline run history and timing |
| `get_job_run_metrics` | `GET /api/pipelines/{pipeline_name}/job-runs/metrics` | Scheduled job run history |
| `get_share_pack_status` | `GET /api/workflow/sharepack/{id}` | Check share pack provisioning status |
| `list_catalogs` | `GET /api/catalogs` | List Unity Catalogs |
| `get_catalog` | `GET /api/catalogs/{catalog_name}` | Check if catalog exists |
| `health_check` | `GET /api/health` | API health and dependency status |
| `workflow_health` | `GET /api/workflow/health` | Workflow DB and queue health |

### Mutating Tools (POST/PUT/DELETE) - Require Confirmation

| Tool Name | API Endpoint | Description |
|-----------|-------------|-------------|
| `create_share` | `POST /api/shares/{share_name}` | Create a new Delta Sharing share |
| `delete_share` | `DELETE /api/shares/{share_name}` | Delete a share (destructive) |
| `add_data_objects_to_share` | `PUT /api/shares/{share_name}/dataobject/add` | Add tables/views/schemas to share |
| `revoke_data_objects_from_share` | `PUT /api/shares/{share_name}/dataobject/revoke` | Remove data objects from share |
| `add_recipient_to_share` | `PUT /api/shares/{share_name}/recipients/add` | Grant recipient access to share |
| `remove_recipient_from_share` | `PUT /api/shares/{share_name}/recipients/remove` | Revoke recipient access |
| `create_recipient_d2o` | `POST /api/recipients/d2o/{name}` | Create TOKEN-based recipient |
| `create_recipient_d2d` | `POST /api/recipients/d2d/{name}` | Create DATABRICKS-based recipient |
| `delete_recipient` | `DELETE /api/recipients/{name}` | Delete a recipient (destructive) |
| `rotate_recipient_token` | `PUT /api/recipients/{name}/tokens/rotate` | Rotate D2O bearer token |
| `add_recipient_ips` | `PUT /api/recipients/{name}/ipaddress/add` | Add IPs to D2O access list |
| `revoke_recipient_ips` | `PUT /api/recipients/{name}/ipaddress/revoke` | Remove IPs from access list |
| `create_dlt_pipeline_serverless` | `POST /api/pipelines/{name}` | Create serverless DLT pipeline |
| `create_dlt_pipeline_cluster` | `POST /api/pipelines/{name}` | Create DLT pipeline with cluster |
| `delete_pipeline` | `DELETE /api/pipelines/{name}` | Delete pipeline (destructive) |
| `update_pipeline_config` | `PUT /api/pipelines/{name}/configuration` | Update keys/target_table |
| `update_pipeline_continuous` | `PUT /api/pipelines/{name}/continuous` | Toggle continuous mode |
| `trigger_full_refresh` | `POST /api/pipelines/{name}/full-refresh` | Trigger full data reprocessing |
| `create_schedule` | `POST /api/pipelines/{name}/schedules` | Create cron schedule for pipeline |
| `update_schedule_cron` | `PATCH /api/pipelines/{name}/schedules/{job}/cron` | Change cron expression |
| `delete_schedule` | `DELETE /api/pipelines/{name}/schedules/{job}` | Delete a schedule |
| `create_catalog` | `POST /api/catalogs/{name}` | Create Unity Catalog |
| `upload_share_pack` | `POST /api/workflow/sharepack/upload_and_validate` | Upload YAML/Excel for bulk provisioning |

---

## Tool Context (Session-Level Configuration)

When an MCP client connects, it provides auth context once. All tool calls inherit these values.

```json
{
  "subscription_key": "your-apim-subscription-key",
  "workspace_url": "https://adb-123456789.azuredatabricks.net"
}
```

These map to the HTTP headers the FastAPI API requires:

| Context Field | HTTP Header |
|--------------|-------------|
| `subscription_key` | `Ocp-Apim-Subscription-Key` |
| `workspace_url` | `X-Workspace-URL` |

The MCP server injects these headers into every outbound API call. The AI agent never sees or manages raw headers.

---

## Tool Schema Examples

### list_shares

```json
{
  "name": "list_shares",
  "description": "List all Delta Sharing shares in the workspace. Optionally filter by name prefix.",
  "inputSchema": {
    "type": "object",
    "properties": {
      "prefix": {
        "type": "string",
        "description": "Filter shares whose name starts with this prefix"
      },
      "page_size": {
        "type": "integer",
        "description": "Maximum number of shares to return"
      }
    },
    "required": []
  }
}
```

### create_dlt_pipeline_serverless

```json
{
  "name": "create_dlt_pipeline_serverless",
  "description": "Create a new DLT pipeline for SCD1 or SCD2 data replication.",
  "inputSchema": {
    "type": "object",
    "properties": {
      "pipeline_name": {
        "type": "string",
        "description": "Name for the new pipeline (alphanumeric, hyphens, underscores)"
      },
      "target_catalog_name": {
        "type": "string",
        "description": "Target Unity Catalog name"
      },
      "target_schema_name": {
        "type": "string",
        "description": "Target schema within the catalog"
      },
      "source_table": {
        "type": "string",
        "description": "Fully qualified source table (catalog.schema.table)"
      },
      "target_table": {
        "type": "string",
        "description": "Target table name"
      },
      "keys": {
        "type": "string",
        "description": "Primary key column(s), comma-separated"
      },
      "scd_type": {
        "type": "string",
        "enum": ["1", "2"],
        "description": "SCD type: 1 (overwrite) or 2 (history tracking)"
      },
      "serverless": {
        "type": "boolean",
        "description": "Use serverless compute (default: true)"
      },
      "notifications": {
        "type": "array",
        "items": { "type": "string" },
        "description": "Email addresses for pipeline failure notifications"
      }
    },
    "required": ["pipeline_name", "target_catalog_name", "target_schema_name", "source_table", "target_table", "keys", "scd_type"]
  }
}
```

### upload_share_pack

```json
{
  "name": "upload_share_pack",
  "description": "Upload a YAML or Excel share pack configuration for bulk provisioning of shares, recipients, and pipelines. Returns a share_pack_id for status tracking.",
  "inputSchema": {
    "type": "object",
    "properties": {
      "file_content": {
        "type": "string",
        "description": "Base64-encoded YAML or Excel file content"
      },
      "filename": {
        "type": "string",
        "description": "Original filename (e.g., sharepack.yaml, config.xlsx)"
      }
    },
    "required": ["file_content", "filename"]
  }
}
```

---

## Share Pack Authoring via MCP

The most powerful MCP capability is helping users **author share pack YAML from natural language**. Instead of manually writing 50+ lines of YAML with exact field names and validation rules, the agent collects intent conversationally and generates a valid config.

### How It Works

```
User: "I need to share our sales data with Acme Corp"

Agent:
  1. Calls list_shares → checks what already exists
  2. Calls list_catalogs → discovers available catalogs
  3. Asks clarifying questions (recipient type? which tables? need a pipeline?)
  4. Calls draft_share_pack tool → generates valid YAML
  5. Shows YAML to user for review
  6. Calls upload_share_pack tool → submits for provisioning
  7. Calls get_share_pack_status tool → monitors completion
```

### MCP Tools for Share Pack Authoring

#### `draft_share_pack` (MCP-only, does not call API)

This tool runs entirely inside the MCP server. It takes structured intent and produces valid YAML that conforms to the `SharePackConfig` Pydantic model.

```json
{
  "name": "draft_share_pack",
  "description": "Generate a valid share pack YAML from structured parameters. Returns YAML text for review before upload.",
  "inputSchema": {
    "type": "object",
    "properties": {
      "strategy": {
        "type": "string",
        "enum": ["NEW", "UPDATE", "DELETE"],
        "description": "NEW = create resources, UPDATE = modify existing, DELETE = remove"
      },
      "requestor": {
        "type": "string",
        "description": "Email of the person requesting (e.g., user@company.com)"
      },
      "business_line": {
        "type": "string",
        "description": "Department or team name (maps to tenant)"
      },
      "project_name": {
        "type": "string",
        "description": "Project name for tracking"
      },
      "workspace_url": {
        "type": "string",
        "description": "Databricks workspace URL (https://adb-xxx.azuredatabricks.net)"
      },
      "servicenow_ticket": {
        "type": "string",
        "description": "ServiceNow incident or request number (e.g., INC0012345)"
      },
      "region": {
        "type": "string",
        "enum": ["AM", "EMEA"],
        "description": "Delta share region"
      },
      "recipients": {
        "type": "array",
        "description": "Recipients to create or reference",
        "items": {
          "type": "object",
          "properties": {
            "name": { "type": "string", "description": "Unique recipient name" },
            "type": { "type": "string", "enum": ["D2D", "D2O"] },
            "description": { "type": "string" },
            "metastore_id": { "type": "string", "description": "Required for D2D (cloud:region:uuid)" },
            "ip_addresses": {
              "type": "array", "items": { "type": "string" },
              "description": "IP/CIDR allow list for D2O recipients"
            },
            "token_expiry_days": { "type": "integer", "description": "Token expiry in days (D2O only, default: 90)" }
          },
          "required": ["name", "type"]
        }
      },
      "shares": {
        "type": "array",
        "description": "Shares to create with their assets and pipelines",
        "items": {
          "type": "object",
          "properties": {
            "name": { "type": "string", "description": "Share name" },
            "description": { "type": "string" },
            "assets": {
              "type": "array", "items": { "type": "string" },
              "description": "Tables/views to share (catalog.schema.table format)"
            },
            "recipients": {
              "type": "array", "items": { "type": "string" },
              "description": "Recipient names to grant access"
            },
            "target_catalog": { "type": "string", "description": "Target catalog for pipelines" },
            "target_schema": { "type": "string", "description": "Target schema for pipelines" },
            "pipelines": {
              "type": "array",
              "items": {
                "type": "object",
                "properties": {
                  "name_prefix": { "type": "string" },
                  "source_asset": { "type": "string", "description": "Which share asset to replicate" },
                  "target_table": { "type": "string" },
                  "scd_type": { "type": "string", "enum": ["1", "2", "full_refresh"] },
                  "key_columns": { "type": "string", "description": "Comma-separated PKs (required for SCD2)" },
                  "schedule_cron": { "type": "string", "description": "Quartz cron (e.g., 0 0 2 * * ?)" },
                  "schedule_timezone": { "type": "string", "description": "Default: UTC" },
                  "notifications": { "type": "array", "items": { "type": "string" } },
                  "serverless": { "type": "boolean" }
                },
                "required": ["name_prefix", "source_asset", "scd_type"]
              }
            }
          },
          "required": ["name"]
        }
      }
    },
    "required": ["strategy", "requestor", "business_line", "workspace_url", "servicenow_ticket", "region"]
  }
}
```

#### `validate_share_pack` (MCP-only, does not call API)

Validates YAML content against the `SharePackConfig` Pydantic model locally before upload.

```json
{
  "name": "validate_share_pack",
  "description": "Validate share pack YAML against the schema without uploading. Returns validation errors or 'valid'.",
  "inputSchema": {
    "type": "object",
    "properties": {
      "yaml_content": {
        "type": "string",
        "description": "Raw YAML content to validate"
      }
    },
    "required": ["yaml_content"]
  }
}
```

### Share Pack YAML Schema Reference

The YAML structure has three top-level sections: `metadata`, `recipient`, and `share`. At least one of `recipient` or `share` must be present.

#### Metadata (required)

```yaml
metadata:
  # --- Required fields ---
  requestor: "user@company.com"           # Who is requesting
  contact_email: "user@company.com"       # Contact for questions
  business_line: "Department Name"        # Maps to tenant
  delta_share_region: "AM"                # AM or EMEA
  workspace_url: "https://adb-xxx.azuredatabricks.net"
  servicenow: "INC0012345"               # ServiceNow ticket
  configurator: "team@company.com"        # AD group or comma-separated emails
  approver: "manager@company.com"         # Approval authority
  executive_team: "exec@company.com"      # Executive oversight

  # --- Optional fields ---
  strategy: "NEW"                         # NEW (default), UPDATE, or DELETE
  project_name: "Q1 Sales Sharing"
  description: "Share sales data with analytics partners"
  version: "1.0"
  approver_status: "approved"             # approved | declined | pending | request_more_info
  client: "Acme Corp"
```

#### Recipients

```yaml
recipient:
  # D2O recipient (external, token-based)
  - name: "acme_corp_recipient"
    type: "D2O"
    comment: "Acme Corp analytics team"
    recipient_ips_to_add:                 # IP allow list (CIDR or single IP)
      - "203.0.113.0/24"
      - "198.51.100.50"
    token_expiry: 90                      # Days until token expires (0 = Databricks default 120d)
    token_rotation: false

  # D2D recipient (internal, Databricks-to-Databricks)
  - name: "internal_analytics"
    type: "D2D"
    comment: "Internal analytics workspace"
    recipient_databricks_org: "azure:eastus:a1b2c3d4-e5f6-7890-abcd-ef1234567890"
```

**D2D vs D2O rules:**
- D2D **requires** `recipient_databricks_org`, **cannot** have `recipient_ips`
- D2O **cannot** have `recipient_databricks_org`, **optionally** has IP lists

**IP management approaches (UPDATE strategy):**

| Approach | Fields | Behavior |
|----------|--------|----------|
| Declarative | `recipient_ips: [...]` | Replaces entire IP list |
| Explicit add | `recipient_ips_to_add: [...]` | Appends to existing list |
| Explicit remove | `recipient_ips_to_remove: [...]` | Removes from existing list |

#### Shares

```yaml
share:
  - name: "sales_analytics_share"
    comment: "Sales data for external partners"

    # --- Asset management (pick ONE approach) ---
    # Declarative: sets the complete desired state
    share_assets:
      - "main_catalog.sales.daily_transactions"
      - "main_catalog.sales.customer_orders"
      - "main_catalog.sales.revenue_summary"

    # OR Explicit: add/remove incrementally (UPDATE strategy)
    # share_assets_to_add:
    #   - "main_catalog.sales.new_table"
    # share_assets_to_remove:
    #   - "main_catalog.sales.deprecated_table"

    # --- Recipient management (pick ONE approach) ---
    recipients:
      - "acme_corp_recipient"
      - "internal_analytics"

    # OR Explicit:
    # recipients_to_add:
    #   - "new_partner"
    # recipients_to_remove:
    #   - "old_partner"

    # --- Pipeline target config (required if pipelines defined) ---
    delta_share:
      ext_catalog_name: "analytics_prod"
      ext_schema_name: "shared_sales"

    # --- Pipelines (optional, nested under share) ---
    pipelines:
      - name_prefix: "sales_daily_sync"
        source_asset: "main_catalog.sales.daily_transactions"
        target_asset: "prod_daily_transactions"
        scd_type: "2"                       # 1 = overwrite, 2 = history, full_refresh
        key_columns: "sale_id,sale_date"    # Required for SCD2
        serverless: true
        notification:
          - "team@company.com"
        tags:
          environment: "production"
        schedule:
          cron: "0 0 2 * * ?"              # Daily at 2 AM (Quartz format)
          timezone: "America/New_York"
```

#### DELETE Strategy (Minimal Format)

DELETE uses a simplified name-only format:

```yaml
metadata:
  strategy: DELETE
  requestor: "user@company.com"
  workspace_url: "https://adb-xxx.azuredatabricks.net"
  servicenow: "INC0099999"
  # ... other required metadata fields

recipient:
  - "acme_corp_recipient"                  # Just names, no config needed
  - "old_partner_recipient"

share:
  - name: "sales_analytics_share"          # All pipelines auto-deleted
  - name: "deprecated_share"
```

**Execution order for DELETE:** pipelines -> shares -> recipients (reverse of creation).

### Validation Rules the Agent Must Enforce

When the agent builds YAML via `draft_share_pack`, it must respect these rules:

| Rule | Enforcement |
|------|------------|
| At least one `recipient` or `share` must be present | Top-level check |
| Recipient names must be unique | Across entire config |
| Share names must be unique | Across entire config |
| D2D recipients require `recipient_databricks_org` | Format: `cloud:region:uuid` |
| D2O recipients cannot have `recipient_databricks_org` | Mutually exclusive with type |
| `recipient_ips_to_add` and `recipient_ips_to_remove` cannot overlap | No IP in both lists |
| Do not combine `recipients` with `recipients_to_remove` on the same share | Use `recipients_to_add` + `recipients_to_remove` instead |
| Cannot mix declarative `share_assets` with explicit `share_assets_to_remove` | Pick one approach |
| `key_columns` required when `scd_type` = "2" | Pipeline validation |
| `workspace_url` must be HTTPS Databricks URL | `*.azuredatabricks.net`, `*.cloud.databricks.com`, `*.gcp.databricks.com` |
| `delta_share_region` must be "AM" or "EMEA" | Case-insensitive |
| `servicenow` ticket cannot be empty | Required for audit |
| Cron must be valid Quartz format (6-7 fields) | `sec min hour dom month dow [year]` |

### Strategy Auto-Detection

When the agent is unsure whether to use NEW or UPDATE, the MCP server can help:

1. Agent calls `list_shares` and `list_recipients` to check what exists
2. If any resources in the config already exist in the workspace -> recommend **UPDATE**
3. If none exist -> recommend **NEW**
4. The upload endpoint also auto-detects and corrects strategy, but getting it right up front avoids warnings

### Conversational Flow Example

```
User: "I need to share our customer orders table with Acme Corp.
       They don't have Databricks. We also need a daily pipeline."

Agent thinks:
  - External partner without Databricks → D2O recipient
  - Needs a share with the table
  - Needs a pipeline with a schedule

Agent: "I'll set this up. A few questions:
  1. What's your ServiceNow ticket number?
  2. Which workspace? (I see adb-123 and adb-456 available)
  3. Do you need IP restrictions for Acme's access?
  4. What are the primary key columns for the orders table?"

User: "INC0055555, use adb-123, restrict to 10.0.1.0/24,
       and the keys are order_id and customer_id"

Agent calls draft_share_pack → generates:

  metadata:
    strategy: NEW
    requestor: user@jll.com
    business_line: "Data Platform Engineering"
    workspace_url: "https://adb-123.azuredatabricks.net"
    servicenow: "INC0055555"
    ...

  recipient:
    - name: acme_corp_recipient
      type: D2O
      comment: "Acme Corp - external partner"
      recipient_ips_to_add:
        - "10.0.1.0/24"
      token_expiry: 90

  share:
    - name: customer_orders_share
      comment: "Customer orders for Acme Corp"
      share_assets:
        - main_catalog.sales.customer_orders
      recipients:
        - acme_corp_recipient
      delta_share:
        ext_catalog_name: sharing_prod
        ext_schema_name: acme_data
      pipelines:
        - name_prefix: orders_daily_sync
          source_asset: main_catalog.sales.customer_orders
          target_asset: customer_orders
          scd_type: "2"
          key_columns: "order_id,customer_id"
          serverless: true
          schedule:
            cron: "0 0 2 * * ?"
            timezone: "UTC"
          notification:
            - user@jll.com

Agent: "Here's the share pack config. Want me to submit it?"
User: "Yes"
Agent calls upload_share_pack → returns share_pack_id
Agent calls get_share_pack_status → polls until COMPLETED
Agent: "Done! Share 'customer_orders_share' is live. Acme's token
        and activation URL are ready in Databricks."
```

### MCP Resources for Templates

The MCP server can expose share pack templates as **MCP resources** so agents can retrieve them on demand:

| Resource URI | Description |
|-------------|-------------|
| `sharepack://templates/new` | Full NEW strategy YAML template |
| `sharepack://templates/update` | UPDATE strategy YAML with add/remove examples |
| `sharepack://templates/delete` | Minimal DELETE strategy YAML |
| `sharepack://schema` | JSON Schema for SharePackConfig validation |

```python
@server.list_resources()
async def list_resources():
    return [
        Resource(
            uri="sharepack://templates/new",
            name="Share Pack Template - NEW",
            description="YAML template for creating shares, recipients, and pipelines from scratch",
            mimeType="text/yaml",
        ),
        # ...
    ]
```

---

## Implementation Approach

### Option A: OpenAPI-Driven (Recommended)

Auto-generate MCP tools from the existing OpenAPI spec. Tools stay in sync with API changes automatically.

```
openapi.json  ──►  openapi-to-mcp generator  ──►  MCP tool definitions
```

**Pros:** Zero drift between API and tools, no manual tool authoring.
**Cons:** Tool descriptions may need manual enrichment for better agent UX.

### Option B: Hand-Authored Tools

Manually define each MCP tool with curated descriptions, examples, and parameter grouping optimized for agent consumption.

**Pros:** Better agent ergonomics, can merge multi-step flows into single tools.
**Cons:** Requires manual updates when API changes.

### Recommended: Hybrid

1. **Generate** base tool definitions from OpenAPI
2. **Overlay** curated descriptions and examples for high-use tools
3. **Exclude** internal/admin-only endpoints from the tool surface

---

## Implementation Plan

### Phase 1: Core Read Tools

| Step | Deliverable |
|------|-------------|
| 1 | Create `mcp_server/` directory with Python MCP SDK (`mcp` package) |
| 2 | Implement `DeltaShareMCPServer` class with stdio transport |
| 3 | Add tool context handling (subscription_key, workspace_url) |
| 4 | Implement 15 read-only tools (list/get operations) |
| 5 | Test with Cursor / Claude Desktop |

### Phase 2: Mutating Tools

| Step | Deliverable |
|------|-------------|
| 6 | Add create/update/delete tools with confirmation annotations |
| 7 | Implement `upload_share_pack` with file encoding handling |
| 8 | Add error mapping (HTTP status → MCP error responses) |

### Phase 3: Agent Enhancements

| Step | Deliverable |
|------|-------------|
| 9 | Add `resources` for share pack YAML templates |
| 10 | Add `prompts` for common workflows (e.g., "provision a new share") |
| 11 | SSE transport for web-based chatbot integration |

---

## Server Skeleton

```python
"""Delta Share MCP Server - Exposes Delta Share API as MCP tools."""

from mcp.server import Server
from mcp.server.stdio import stdio_server
from mcp.types import Tool, TextContent
import httpx
import json

# Tool context (set once per session)
CONTEXT = {
    "base_url": "",
    "subscription_key": "",
    "workspace_url": "",
}

server = Server("deltashare-mcp")


def _headers() -> dict:
    """Build HTTP headers from tool context."""
    return {
        "Ocp-Apim-Subscription-Key": CONTEXT["subscription_key"],
        "X-Workspace-URL": CONTEXT["workspace_url"],
        "Content-Type": "application/json",
    }


async def _api_get(path: str, params: dict = None) -> dict:
    """GET request to Delta Share API."""
    async with httpx.AsyncClient() as client:
        resp = await client.get(
            f"{CONTEXT['base_url']}{path}",
            headers=_headers(),
            params=params,
        )
        resp.raise_for_status()
        return resp.json()


async def _api_post(path: str, json_body: dict = None, params: dict = None) -> dict:
    """POST request to Delta Share API."""
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            f"{CONTEXT['base_url']}{path}",
            headers=_headers(),
            json=json_body,
            params=params,
        )
        resp.raise_for_status()
        return resp.json()


# ---------------------------------------------------------------------------
# Tool definitions
# ---------------------------------------------------------------------------

@server.list_tools()
async def list_tools() -> list[Tool]:
    return [
        Tool(
            name="list_shares",
            description="List all Delta Sharing shares in the workspace",
            inputSchema={
                "type": "object",
                "properties": {
                    "prefix": {"type": "string", "description": "Filter by name prefix"},
                },
            },
        ),
        Tool(
            name="get_share",
            description="Get details of a specific share including its data objects and recipients",
            inputSchema={
                "type": "object",
                "properties": {
                    "share_name": {"type": "string", "description": "Name of the share"},
                },
                "required": ["share_name"],
            },
        ),
        Tool(
            name="list_pipelines",
            description="List all DLT pipelines in the workspace",
            inputSchema={
                "type": "object",
                "properties": {
                    "search_string": {"type": "string", "description": "Filter by name"},
                },
            },
        ),
        Tool(
            name="get_pipeline_metrics",
            description="Get run metrics for a pipeline (status, duration, errors)",
            inputSchema={
                "type": "object",
                "properties": {
                    "pipeline_name": {"type": "string"},
                    "start_timestamp": {"type": "string", "description": "ISO timestamp filter"},
                },
                "required": ["pipeline_name"],
            },
        ),
        Tool(
            name="list_schedules",
            description="List all scheduled jobs across pipelines",
            inputSchema={"type": "object", "properties": {}},
        ),
        Tool(
            name="get_share_pack_status",
            description="Check provisioning status of a share pack",
            inputSchema={
                "type": "object",
                "properties": {
                    "share_pack_id": {"type": "string", "description": "UUID from upload"},
                },
                "required": ["share_pack_id"],
            },
        ),
        # ... additional tools
    ]


# ---------------------------------------------------------------------------
# Tool handlers
# ---------------------------------------------------------------------------

@server.call_tool()
async def call_tool(name: str, arguments: dict) -> list[TextContent]:
    match name:
        case "list_shares":
            params = {}
            if arguments.get("prefix"):
                params["prefix"] = arguments["prefix"]
            result = await _api_get("/api/shares", params)

        case "get_share":
            result = await _api_get(f"/api/shares/{arguments['share_name']}")

        case "list_pipelines":
            params = {}
            if arguments.get("search_string"):
                params["search_string"] = arguments["search_string"]
            result = await _api_get("/api/pipelines", params)

        case "get_pipeline_metrics":
            params = {}
            if arguments.get("start_timestamp"):
                params["start_timestamp"] = arguments["start_timestamp"]
            result = await _api_get(
                f"/api/pipelines/{arguments['pipeline_name']}/metrics", params
            )

        case "list_schedules":
            result = await _api_get("/api/schedules")

        case "get_share_pack_status":
            result = await _api_get(
                f"/api/workflow/sharepack/{arguments['share_pack_id']}"
            )

        case _:
            return [TextContent(type="text", text=f"Unknown tool: {name}")]

    return [TextContent(type="text", text=json.dumps(result, indent=2))]


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

async def main():
    async with stdio_server() as (read, write):
        await server.run(read, write, server.create_initialization_options())


if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
```

---

## Configuration

### Cursor / Claude Desktop (`mcp_settings.json`)

```json
{
  "mcpServers": {
    "deltashare": {
      "command": "python",
      "args": ["-m", "mcp_server.server"],
      "cwd": "/path/to/JLLT-EDP-DeltaShare",
      "env": {
        "DELTASHARE_BASE_URL": "https://api-dev.jll.com/udp/dltshr",
        "DELTASHARE_SUBSCRIPTION_KEY": "your-key",
        "DELTASHARE_WORKSPACE_URL": "https://adb-123.azuredatabricks.net"
      }
    }
  }
}
```

### Environment Variables

| Variable | Description | Example |
|----------|-------------|---------|
| `DELTASHARE_BASE_URL` | API base URL (no trailing slash) | `https://api-dev.jll.com/udp/dltshr` |
| `DELTASHARE_SUBSCRIPTION_KEY` | Azure APIM subscription key | `abc123...` |
| `DELTASHARE_WORKSPACE_URL` | Default Databricks workspace URL | `https://adb-123.azuredatabricks.net` |

---

## Agent Interaction Patterns

The diagram shows three consumer types. Here's how each uses the MCP server:

### Chatbot (Conversational)

```
User: "What shares exist?"
  → Chatbot calls list_shares tool
  → Returns formatted share list

User: "Is my share pack done?"
  → Chatbot calls get_share_pack_status tool
  → Reports status: COMPLETED / IN_PROGRESS / FAILED

User: "Add partner_company to analytics_share"
  → Chatbot calls add_recipient_to_share tool (with confirmation)
  → Reports success
```

### Agent (Multi-Step Orchestration)

```
Goal: "Provision a new data pipeline for sales data"

Agent plan:
  1. list_catalogs → check if target catalog exists
  2. create_catalog → if needed
  3. create_dlt_pipeline_serverless → with SCD2 config (or create_dlt_pipeline_cluster if serverless=false)
  4. create_schedule → daily at 6 AM
  5. get_pipeline_metrics → verify first run status
```

### Error Recovery

```
User pastes: "got 404 when creating share"
  → Agent calls get_share to check if share exists
  → Suggests: share name may be wrong, or try create_share instead
```

---

## Error Mapping

MCP tools translate HTTP errors into structured tool responses:

| HTTP Status | MCP Behavior |
|-------------|-------------|
| 200-202 | Return result as JSON text content |
| 400 | Return error with "Invalid request: {detail}" |
| 401 | Return error with "Authentication failed - check subscription key" |
| 403 | Return error with "Permission denied: {detail}" |
| 404 | Return error with "Not found: {detail}" |
| 409 | Return error with "Conflict: {detail}" |
| 500+ | Return error with "Server error: {detail}" |

---

## Security Considerations

| Concern | Mitigation |
|---------|-----------|
| **Credential exposure** | Subscription key passed via env vars, never in tool arguments |
| **Destructive operations** | DELETE and POST tools annotated with `destructiveHint: true` for agent confirmation |
| **Workspace isolation** | Workspace URL locked per session; agents cannot switch workspaces mid-conversation |
| **Rate limiting** | MCP server inherits APIM rate limits; agents see 429 as tool errors |
| **Audit trail** | All MCP tool calls flow through APIM logging and FastAPI request_context middleware |

---

## Dependencies

| Package | Version | Purpose |
|---------|---------|---------|
| `mcp` | >=1.0 | MCP Python SDK (Anthropic) |
| `httpx` | >=0.27 | Async HTTP client for API calls |
| `pydantic` | >=2.0 | Tool input validation |

---

## Relationship to Existing API

The MCP server is a **pure consumer** of the existing FastAPI API. It adds no new business logic.

```
                  ┌──────────────────────┐
                  │   MCP Server         │  ◄─── NEW (thin adapter)
                  │   (tools layer)      │
                  └──────────┬───────────┘
                             │ HTTP calls
                             ▼
┌────────────────────────────────────────────┐
│   Delta Share FastAPI API                  │  ◄─── EXISTING (unchanged)
│   Health, Catalogs, Shares, Recipients,    │
│   Pipelines, Schedules, Metrics, Workflow  │
└────────────────────────────────────────────┘
```

No changes required to the existing API layer. The MCP server can be developed and deployed independently.

---

**Document Version:** 1.0 | **Last Updated:** 2026-02-26
