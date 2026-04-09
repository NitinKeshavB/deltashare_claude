# Delta Share API - Process Flow

**Labels:** deltashare, api, process-flow, workflow

---

## Share Lifecycle

```
Create Share → Add Data Objects → Add Recipients → [Optional: Revoke/Remove] → Delete Share
```

| Step | Endpoint | Description |
|------|----------|-------------|
| 1. Create | `POST /api/shares/{share_name}` | Create new share with description |
| 2. Add Objects | `PUT /api/shares/{name}/dataobject/add` | Add tables, views, schemas |
| 3. Add Recipients | `PUT /api/shares/{name}/recipients/add` | Grant recipient access |
| 4. Revoke Objects | `PUT /api/shares/{name}/dataobject/revoke` | Remove data objects |
| 5. Remove Recipients | `PUT /api/shares/{name}/recipients/remove` | Revoke recipient access |
| 6. Delete | `DELETE /api/shares/{name}` | Delete share |

---

## Recipient Flows

### D2D (Databricks-to-Databricks) Creation

```
POST /api/recipients/d2d/{name}
  → Requires: recipient_identifier (cloud:region:uuid)
  → Auth: DATABRICKS
  → No IP access lists
```

### D2O (Databricks-to-Open) Creation

```
POST /api/recipients/d2o/{name}
  → Returns: activation URL, bearer token
  → Auth: TOKEN
  → Optional: IP allowlist
```

### D2O Management Flows

| Operation | Endpoint | Notes |
|-----------|----------|-------|
| Rotate Token | `PUT /recipients/{name}/tokens/rotate` | Expire old token immediately, generate new (never-expiring) token |
| Add IP | `PUT /recipients/{name}/ipaddress/add` | Add IPs or CIDR blocks |
| Revoke IP | `PUT /recipients/{name}/ipaddress/revoke` | Remove from allow list |
| Update Expiration | `PUT /recipients/{name}/expiration_time/update` | Set token expiration (days from now) |

### D2O Token Expiration (Share Pack)

Token lifecycle is controlled via YAML/Excel fields: `token_expiry`, `token_expiry_unit`, `token_rotation`.

**Two Databricks APIs:**
- **`rotate_token(expire_in_seconds)`**: Sets grace period on current token, generates new never-expiring token. Max 2 active tokens.
- **`update_expiration_time(days)`**: Extends/shortens current token life. No new token. Requires >= 1 day.

**NEW creation** (no existing token to rotate from):

| `token_rotation` | `token_expiry` | SDK Call | Result |
|-------------------|----------------|----------|--------|
| `true` | `> 0` (e.g. 30) | `update_expiration_time(30d)` | Token expires in 30 days; `rotation=true` stored for future |
| `true` | `0` or omitted | None | Token never expires; `rotation=true` stored for future |
| `false` | `> 0` | `update_expiration_time(days=N)` | Token set to N days |
| `false` | `0` | None | Token never expires |
| omitted | omitted | None | Token never expires (Databricks default) |

**UPDATE** (existing recipient with active token):

| `token_rotation` | `token_expiry` | SDK Call | Result |
|-------------------|----------------|----------|--------|
| `true` | `> 0` (e.g. 30) | `rotate_token(expire_in_seconds=30d)` | Old stays active 30 days (grace), new never expires |
| `true` | `0` or omitted | `rotate_token(expire_in_seconds=0)` | Old expires now, new never expires |
| `false` | `> 0` | `update_expiration_time(days=N)` | Current token set to N days |
| `false` | `0` | `rotate_token(expire_in_seconds=0)` | Old expires immediately, new never expires (implicit rotation) |
| omitted | omitted | None | Carry forward existing values |

Token operations are deferred to the final step of provisioning (after recipients, shares, pipelines, and schedules) for rollback safety. Individual token failures are logged as warnings and do not halt provisioning.

---

## Workflow Provisioning Strategies

### NEW Strategy

- Create shares, recipients, and pipelines from scratch
- Full YAML with recipients, shares, pipelines
- All resources created in order: Recipients → Shares → Pipelines → Schedules → D2O Token Operations

### UPDATE Strategy

- Modify existing resources selectively
- Only specified sections are changed; unspecified sections left unchanged
- **Explicit approach (recommended):** Use `share_assets_to_add` and `share_assets_to_remove`
- Pipeline cleanup: Deletes pipelines for removed assets; verifies pipelines for newly added assets
- Rollback on failure: Databricks changes rolled back if any step fails

### DELETE Strategy

- Name-only config: List recipient names and/or share names
- Execution order: Pipelines → Shares → Recipients
- Pipeline behavior: All pipelines for each share are deleted
- If explicit pipeline names listed: Those deleted first; remaining pipelines then deleted

---

## DLT Pipeline Delete: Workflow vs REST API

| Path | When to use | Flow |
|------|-------------|------|
| **Share pack DELETE** | Removing shares/recipients and their pipelines in bulk with orchestration, UC target guard, and notifications | Upload DELETE YAML → queue → `provision_sharepack_delete` (pipelines → shares → recipients) |
| **`DELETE /api/pipelines/{name}`** | Exactly one current `deltashare.pipelines` row for that Databricks name, with `share_id` and a 3-tier `target_table`; you want revoke-from-share + `share_assets` update + Databricks delete in one call | Preflight (PostgreSQL) → revoke target from linked share → strip FQN from `share_assets` (SCD2) → delete DLT → soft-delete pipeline row |

**409 on REST delete:** Domain DB missing, ambiguous row (0 or multiple), missing `share_id`, or invalid `target_table`. Response body points to **`POST /api/workflow/sharepack/upload_and_validate`** with DELETE strategy.

Provisioning is assumed to prevent duplicate pipelines/jobs on the same UC target; the REST delete endpoint does not scan all consumers by target.

---

## Share Assets - Explicit vs Declarative

### Explicit Approach (Recommended)

```yaml
share_assets_to_add:
  - catalog.schema.new_table
share_assets_to_remove:
  - catalog.schema.old_table
```

- Safer: Only modifies what you specify
- Desired state: `(current | add) - remove`

### Declarative Approach

```yaml
share_assets:
  - catalog.schema.table1
  - catalog.schema.table2
```

- Replaces ALL assets with exact list
- Risk: Forgetting an asset removes it

---

## Error Handling Flow

| Error Type | HTTP Status | Handler |
|------------|-------------|---------|
| Pydantic validation | 422 | handle_pydantic_validation_errors |
| Unauthenticated (Databricks) | 401 | handle_databricks_errors |
| PermissionDenied | 403 | handle_databricks_errors |
| NotFound | 404 | handle_databricks_errors |
| BadRequest | 400 | handle_databricks_errors |
| DatabricksError (generic) | 502 | handle_databricks_errors |
| Connection error | 503 | handle_databricks_connection_error |
| Unhandled exception | 500 | handle_broad_exceptions |

---

## Workflow Upload Flow

```
1. POST /api/workflow/sharepack/upload_and_validate
   → Upload YAML or Excel file
   → Validate and detect strategy (NEW/UPDATE/DELETE)
   → Parse share pack configuration

2. Queue message to Azure Storage Queue
   → Async processing

3. Orchestrator consumes message
   → Provisions in order: Recipients → Shares → Pipelines → Schedules → D2O Token Ops
   → Writes to PostgreSQL (SCD2) on success only

4. GET /api/workflow/sharepack/{id}
   → Check provisioning status
```

---

**Document Version:** 1.2 | **Last Updated:** 2026-04-09
