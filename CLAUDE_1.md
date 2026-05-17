# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is a Python FastAPI application for the Databricks Delta Share API. The project enables data engineering teams to share Databricks assets (tables, views, streaming tables, materialized views, and notebooks) with clients both internal and external to the enterprise through REST API endpoints. It also includes a **workflow system** for automated share pack provisioning via YAML/Excel configurations and an **email notification system** for provisioning events and D2O activation URLs.

**Package name:** `deltashare_api`
**Module name:** `dbrx_api` (note the discrepancy - be aware when importing)
**Python version:** 3.12+

### Core Domain Concepts

- **Share**: A named collection of Databricks data objects (tables, views, schemas) that can be shared with recipients
- **Recipient**: An entity (internal or external) that receives access to shared data
  - **D2D (Databricks-to-Databricks)**: Recipients with Databricks infrastructure using DATABRICKS authentication
  - **D2O (Databricks-to-Open)**: Recipients without Databricks using TOKEN authentication
- **Data Objects**: Tables, views, streaming tables, materialized views that can be added to shares
- **Share Pack**: A YAML/Excel configuration file defining recipients, shares, pipelines, and/or jobs to provision as a unit
- **Tenant Pack**: A YAML configuration file for onboarding tenants, regions, and projects (tracked separately from share packs)
- **Pipeline**: A Databricks DLT pipeline associated with a share for data synchronization
- **Activation Token**: D2O recipient token lifecycle tracking (creation, rotation, expiry extension, email notification)

## Development Commands

### Setup
```bash
# Install dev dependencies (run from api_layer/)
make install

# Clean build artifacts and caches
make clean
```

### Testing
```bash
# Run all tests (from api_layer/)
make test

# Run quick tests (excludes slow tests)
make test-quick

# Run a specific test file
bash run.sh run-tests tests/test_specific.py

# Run a specific test function
bash run.sh run-tests tests/test_file.py::test_function_name

# Serve test coverage report
make serve-coverage-report
```

### Code Quality
```bash
# Run linting and formatting (black, isort, autoflake)
make lint

# CI version (skips no-commit-to-branch check)
make lint-ci
```

### Running the API
```bash
# Run development server with auto-reload
make run-dev

# Or directly via Python
python -m src.dbrx_api.main
```

### Building and Publishing
```bash
# Build wheel and sdist
make build

# Test wheel locally
make test-wheel-locally

# Publish to test PyPI
make publish-test

# Publish to production PyPI
make publish-prod
```

### OpenAPI Generation
```bash
# Generate OpenAPI spec
make generate-openapi

# Environment-specific generation
make generate-openapi-dev
make generate-openapi-uat
make generate-openapi-prod
make generate-openapi-all

# Generate HTML API docs
make generate-api-docs-html
```

## Architecture

### Core Structure
```
src/dbrx_api/
├── main.py                  # FastAPI app creation and configuration
├── worker.py                # Standalone queue consumer process (python -m dbrx_api.worker)
├── version_info.py          # read_app_version() — reads api_layer/version.txt
├── settings.py              # Pydantic settings (reads from env vars)
├── errors.py                # Global error handlers
├── dependencies.py          # FastAPI dependencies (workspace URL validation, auth)
├── schemas/
│   ├── schemas.py           # Core request/response models
│   └── schemas_workflow.py  # Workflow-specific models
├── routes/
│   ├── routes_health.py     # Health check endpoints
│   ├── routes_share.py      # Share CRUD + DB sync + data object management
│   ├── routes_recipient.py  # Recipient CRUD + DB sync + activation token tracking + D2O email
│   ├── routes_catalog.py    # Unity Catalog: create/get/list catalogs, catalog/workspace binding checks
│   ├── routes_pipelines.py  # DLT pipeline CRUD + notifications + continuous mode + full refresh
│   ├── routes_jobs.py       # Databricks job management + merge incremental/full refresh
│   ├── routes_schedule.py   # Job scheduling: CRUD + cron/timezone updates + notifications
│   ├── routes_metrics.py    # Pipeline metrics endpoints
│   ├── routes_workflow.py   # Share pack + tenant onboarding upload/status endpoints (feature-flagged)
│   └── routes_tenant.py     # Tenant/Region/Project CRUD endpoints (always registered)
├── dbrx_auth/
│   ├── token_gen.py         # Databricks authentication token generation
│   └── token_manager.py     # Token caching and management (in-memory, thread-safe)
├── dltshr/
│   ├── share.py             # Share business logic (Databricks SDK calls)
│   └── recipient.py         # Recipient business logic (Databricks SDK calls)
├── jobs/
│   ├── dbrx_jobs.py         # Databricks job operations (create, merge incremental, full refresh)
│   ├── dbrx_pipelines.py    # DLT pipeline operations (create, update, notifications, continuous mode)
│   ├── dbrx_schedule.py     # Job scheduling operations (create, update cron/timezone, notifications)
│   └── dbrx_catalog.py      # Unity Catalog operations (create catalog, bindings, schemas, tables)
├── metrics/
│   └── pipeline_metrics.py  # Pipeline metrics collection and tracking
├── monitoring/
│   ├── logger.py                # Loguru + stdlib JSON stdout
│   ├── structured_log.py       # StructuredFormatter (Splunk-compatible JSON)
│   ├── request_id_context.py   # jll-request-id (contextvars)
│   ├── request_context.py      # Request context middleware for logging
│   ├── azure_blob_handler.py   # Azure Blob Storage log handler
│   ├── postgresql_handler.py   # PostgreSQL log handler
│   ├── splunk.py               # Splunk HEC forwarding
│   ├── forwarding.py           # Structured log → Splunk bridge
│   └── apm.py                  # Datadog APM (ddtrace)
└── workflow/
    ├── enums.py             # Workflow enum definitions (20+ enums)
    ├── pipeline_continuous.py  # Continuous-mode intent detection + cluster→serverless coercion helpers
    ├── models/              # Pydantic models for workflow domain
    │   ├── share_pack.py    # Share pack configuration model (core) + JobConfig forward ref
    │   ├── job.py           # JobConfig + ObjectOverride models (Databricks jobs)
    │   ├── tenant.py, project.py, recipient.py, share.py, pipeline.py
    │   ├── request.py, sync_entities.py, metrics.py
    ├── db/                  # PostgreSQL database layer (SCD Type 2)
    │   ├── pool.py          # Connection pool management (asyncpg) — invokes schema_diff.auto_migrate() on initialize
    │   ├── schema.sql       # Database schema (18 deltashare tables: 14 SCD2 + 4 append-only)
    │   ├── migrations.py    # Schema bootstrap (raw schema.sql execution; auto_migrate handles the diff)
    │   ├── schema_diff.py   # Automated schema diff/migration engine (ADDs, RENAMEs, DROPs; runs every startup)
    │   ├── scd2.py          # SCD Type 2 implementation
    │   ├── pipeline_notification_recovery.py  # Recover notification emails from DB when Databricks spec is empty
    │   ├── pipeline_notification_structured.py  # Structured on_success/on_failure/on_start dict ↔ DLT spec converters
    │   ├── repository_base.py           # Base repository class
    │   ├── repository_tenant.py         # Tenant CRUD
    │   ├── repository_tenant_pack.py    # Tenant pack tracking
    │   ├── repository_project.py        # Project CRUD
    │   ├── repository_user.py           # Azure AD user sync
    │   ├── repository_ad_group.py       # Azure AD group sync
    │   ├── repository_databricks_object.py  # Databricks object catalog
    │   ├── repository_share_pack.py     # Share pack tracking
    │   ├── repository_request.py        # Approval workflow requests
    │   ├── repository_recipient.py      # Recipient DB operations
    │   ├── repository_activation_token.py   # D2O token lifecycle tracking
    │   ├── repository_share.py          # Share DB operations
    │   ├── repository_pipeline.py       # Pipeline DB operations
    │   ├── repository_job.py            # Job DB operations (SCD2 + upgrade tracking)
    │   ├── repository_metrics.py        # Job metrics
    │   ├── repository_notification.py   # Email notification tracking
    │   └── repository_sync_job.py       # Sync job tracking
    ├── orchestrator/        # Provisioning orchestration
    │   ├── provisioning.py          # NEW strategy entry point
    │   ├── provisioning_update.py   # UPDATE strategy orchestrator
    │   ├── provisioning_delete.py   # DELETE strategy orchestrator
    │   ├── provisioning_full.py     # Full refresh logic
    │   ├── provisioning_stub.py     # Stub testing
    │   ├── recipient_flow.py        # Recipient provisioning flow (D2D/D2O + activation tokens)
    │   ├── share_flow.py            # Share provisioning flow
    │   ├── pipeline_flow.py         # Pipeline provisioning flow (schedule recovery, notifications)
    │   ├── job_flow.py              # Job provisioning flow (schema discovery, safe upgrade, cross-share)
    │   ├── db_persist.py            # Deferred database persistence
    │   ├── pipeline_cleanup.py      # Pipeline cleanup operations
    │   ├── status_tracker.py        # Provisioning status tracking
    │   ├── tenant_onboarding.py     # Tenant onboarding orchestration logic
    │   ├── update_handler.py        # Update handling
    │   ├── uc_target_guard.py       # UC target cleanup helpers (DELETE strategy safe-drop)
    │   └── removal_verify.py        # Share asset removal preflight verification
    ├── email/               # Email notification system (SendGrid)
    │   ├── email_service.py         # SendGrid email service (HTML templates, send logic)
    │   ├── sharepack_notifier.py    # Share pack provisioning result emails
    │   └── d2o_notifier.py          # D2O activation URL emails to configurators
    ├── parsers/             # Share pack format parsers
    │   ├── excel_parser.py  # Excel share pack parsing (optional Jobs sheet)
    │   ├── yaml_parser.py   # YAML share pack parsing
    │   └── parser_factory.py # Format detection, parser selection, schema expansion at upload (jobs)
    ├── queue/               # Azure Storage Queue integration
    │   ├── queue_client.py  # Queue client for share pack processing
    │   └── queue_consumer.py # Async queue consumer
    └── validators/
        └── strategy_detector.py # Strategy detection (NEW/UPDATE/DELETE)
```

### Application Layers

1. **Routes Layer** (`routes/`)
   - FastAPI route handlers organized by domain
   - 10 routers: health, share, recipient, catalog, pipelines, jobs, schedule, metrics, tenant (always registered), workflow (feature-flagged)
   - 9 routers registered unconditionally with `/api` prefix; workflow router registered conditionally
   - Uses dependencies for workspace URL validation and subscription key verification

2. **Business Logic Layer** (`dltshr/` and `jobs/`)
   - `dltshr/share.py`: Share operations (create, delete, add/remove data objects, manage recipients)
   - `dltshr/recipient.py`: Recipient operations (create D2D/D2O recipients, manage IPs, rotate tokens, update expiration)
   - `jobs/dbrx_jobs.py`: Job management (create, run, cancel, merge incremental, full refresh, notifications, cron/timezone updates)
   - `jobs/dbrx_pipelines.py`: DLT pipeline management (create, update, delete, notifications add/remove, continuous mode toggle, full refresh)
   - `jobs/dbrx_schedule.py`: Job scheduling (create, update cron/timezone, pause/unpause, notifications add/remove, recovery)
   - `jobs/dbrx_catalog.py`: Unity Catalog operations (create catalog with workspace/account bindings, list catalogs, check catalog/workspace bindings)
   - Uses Databricks SDK (`databricks.sdk.WorkspaceClient`)
   - Authenticates via `TokenManager` (in-memory, thread-safe caching)

3. **Workflow System** (`workflow/`) - Feature-flagged via `enable_workflow` setting
   - **Tenant Onboarding**: Dedicated endpoint (`/api/workflow/tenant/upload`) and also auto-detected via `/api/workflow/sharepack/upload_and_validate`
   - **Tenant Pack Tracking**: Tenant onboarding uploads tracked in `deltashare.tenant_packs` with status, error message, counts
   - Share pack provisioning with strategy-based orchestration (NEW, UPDATE, DELETE)
   - Deferred DB writes pattern: Databricks operations first, DB persistence only after all succeed
   - Centralized rollback management with `rollback_list` and `db_entries` passed to flows
   - Queue-based async processing via Azure Storage Queue
   - SCD Type 2 database pattern with change detection (no version created if data unchanged)
   - YAML and Excel share pack format support
   - **Auto-resolve pipelines**: `share_assets_to_add` without pipeline section auto-resolves from DB
   - **Source asset validation**: Pre-flight check that source assets exist in Databricks
   - **Tag migration**: Tags migrate between schedule and pipeline on mode switches
   - **Notification migration**: Notifications migrate between schedule and pipeline on mode switches
   - **Cross-share Databricks verification**: Re-reads pipeline from Databricks after DB sync to detect drift
   - **D2O Activation Token Tracking**: Full token lifecycle (create, rotate, extend expiry) tracked in `recipient_activation_tokens` table
   - **Email Notifications**: SendGrid-based emails for provisioning results and D2O activation URLs
   - **Databricks Jobs**: Merge incremental (SCD1/SCD2) and full refresh jobs for tables, views, and schemas
     - Jobs and pipelines can coexist on the same share (mutually exclusive per asset)
     - 2-tier source_assets (schemas) auto-discover all objects, creating one job per object
     - Schema-expanded jobs: `{prefix}_{schema}_{object_name}` naming convention
     - Safe upgrade: load strategy changes create new versioned job (_v2, _v3), old deleted last
     - Target tables NEVER dropped during upgrades (compliance rule)
     - Cross-share job reuse mirrors pipeline reuse pattern
     - Schema removal requires `delete_all: true` confirmation
     - Initial run failures → COMPLETED_WITH_WARNINGS (job stays, user notified)
     - `deltashare.jobs` table with full SCD2 history + upgrade tracking columns
     - **Upload-time schema expansion**: `parser_factory.expand_schema_jobs_at_upload()` expands 2-tier job sources for validation and overlap checks (falls back to provisioning-time expansion if SDK/workspace unavailable)

4. **Email Notification System** (`workflow/email/`)
   - **SendGrid-based**: Uses SendGrid API for email delivery (gated by `enable_notifications` + `sendgrid_api_key`)
   - Three email types:
     1. **Tenant onboarding** — warnings/failures only
     2. **Share pack provisioning** — warnings/failures, sent to requestor + configurators
     3. **D2O activation URL** — sent to configurators on token create/rotate/extend
   - HTML email templates with JLL branding (inline CSS)
   - Email records persisted to `deltashare.notifications` table
   - Activation URL email tracking: `email_sent` + `emailed_at` on `recipient_activation_tokens`

5. **Configuration**
   - `Settings` class uses `pydantic_settings` to load from environment variables
   - Settings are attached to FastAPI app state: `request.app.state.settings`
   - **IMPORTANT**: `dltshr_workspace_url` in Settings is deprecated - workflow endpoint uses YAML `metadata.workspace_url`; other API routes use `X-Workspace-URL` header

6. **Monitoring & Logging**
   - Structured JSON logging via `structured_log.py` (Splunk-compatible `StructuredFormatter`) + `loguru`
   - `request_id_context.py`: `jll-request-id` propagation using contextvars
   - Request context middleware captures: request ID, client IP, user identity, user agent, request path
   - Optional Azure Blob Storage sink for persistent logs
   - Optional PostgreSQL sink for critical logs (WARNING and above)
   - Optional Datadog APM via `apm.py` (ddtrace integration; gated by `enable_datadog_apm`)
   - Splunk HEC forwarding via `splunk.py` + `forwarding.py` (gated by `splunk_hec_token`; source defaults to `{dd_service}-{ENVIRONMENT}`)

7. **Process Model** (Azure Web App via `startup.sh`)
   - Two processes run side-by-side: `uvicorn app:app` (HTTP API) and `python -m dbrx_api.worker` (queue consumer)
   - `worker.py` uses `dd_service="deltashare-worker"` for log/APM separation; never serves HTTP
   - If either process exits, `startup.sh` kills the other via `wait -n` and exits non-zero — Azure restarts the container, preventing silent queue starvation
   - Both processes load identical `Settings` and share the same `domain_db_connection_string`

### Key Patterns

- **Per-Request Workspace URLs**: Each API request includes `X-Workspace-URL` header specifying the Databricks workspace. The dependency `get_workspace_url()` validates:
  - URL is HTTPS
  - Matches valid Databricks patterns (Azure: `*.azuredatabricks.net`, AWS: `*.cloud.databricks.com`, GCP: `*.gcp.databricks.com`)
  - Workspace is reachable (DNS resolution + HTTP HEAD request)

- **Authentication Layers**:
  1. Azure API Management validates `Ocp-Apim-Subscription-Key` header
  2. FastAPI dependency `verify_subscription_key()` ensures header is present (defense in depth)
  3. Databricks workspace authentication via OAuth2 tokens (service principal credentials)

- **Token Management** (via `TokenManager`):
  - In-memory, thread-safe token caching via `app.state.token_manager`
  - OAuth tokens obtained via `get_auth_token(datetime.now(timezone.utc))[0]`
  - Tokens cached with 5-minute refresh buffer before expiry

- **Tenant Onboarding** (prerequisite for share packs):
  - Dedicated endpoint: `POST /api/workflow/tenant/upload` (also auto-detected via share pack upload endpoint when YAML has `tenant` key)
  - Creates/updates tenants, tenant_regions (AM/EMEA -> workspace_url), and projects
  - Field-level update rules: `short_name`/`requestor_email` overwrite, `executive_team`/`configurator_team`/`source_workspace_urls` append-only with `_to_remove` support
  - Project `client` is immutable after creation; `approver`/`configurator` are append-only
  - `source_workspace_ids` auto-extracted from `source_workspace_urls`
  - Tenant pack status tracked: `GET /api/workflow/tenant/pack/{tenant_pack_id}/status`
  - Orchestration logic in `workflow/orchestrator/tenant_onboarding.py`

- **Share Pack Upload** (requires tenant to be onboarded):
   - **No `X-Workspace-URL` header required** — workspace URL comes from YAML `metadata.workspace_url`
   - Tenant must exist in DB (fails with clear error if not)
   - `workspace_url` in YAML must match the whitelisted URL registered for the tenant's region during onboarding (fails with descriptive error on mismatch, advising user to use the whitelisted URL)
   - Workspace URL validation happens **before** strategy detection (fail-fast)
   - Project auto-created under tenant if doesn't exist
   - Request record created in `deltashare.requests` for approval tracking
   - Only 8 metadata fields required: `requestor`, `tenant` (alias for `business_line`), `project_name`, `strategy`, `delta_share_region`, `workspace_url`, `approver_status`, `servicenow`
   - Optional fields (`configurator`, `approver`, `executive_team`, `contact_email`, `client`, `description`) auto-populated from tenant/project DB

- **Share Pack Provisioning** (three entry points, all handle rollback consistently):
  - **API/APIM routes** (`routes_share.py`, `routes_recipient.py`, `routes_pipelines.py`) - Databricks-first, then DB sync with retry + `X-DB-Sync-Status` header
  - **Share pack NEW** (`provisioning.py`) - Centralized rollback, deferred DB writes
  - **Share pack UPDATE** (`provisioning_update.py`) - Same pattern
  - **Share pack DELETE** (`provisioning_delete.py`) - One-way, no rollback needed

- **Deferred DB Writes Pattern**:
  - `ensure_recipients`, `ensure_shares`, `ensure_pipelines`, `ensure_jobs` do Databricks-only operations
  - They accept mutable `rollback_list` and `db_entries` lists owned by the orchestrator
  - On failure, orchestrator has full visibility into what was created and handles ALL rollback
  - DB persistence (`db_persist.py`) happens only after ALL Databricks steps succeed
  - `persist_jobs_to_db()` handles upgrade tracking (old job inactivation + new job creation + old Databricks job deletion)

- **Flexible Share Pack Composition**: Share packs can include any combination of:
  1. Recipients only
  2. Shares only
  3. Pipelines only (nested within shares)
  4. Jobs only (nested within shares)
  5. Both pipelines AND jobs in same share (mutually exclusive per asset)
  6. All together
  - Both `provisioning.py` and `provisioning_update.py` use `has_recipients`/`has_shares`/`has_jobs` guards

- **Pipeline Behavior**:
  - **Default notification types**: `[failure, success]` when `notification_type` not specified
  - **Tag migration**: Tags move between schedule<->pipeline on mode switches (continuous<->scheduled)
  - **Notification migration**: Notifications move between schedule<->pipeline on mode switches
  - **Continuous mode**: Created as serverless first -> refresh -> flip to continuous -> delete schedule
  - **Cluster→serverless coercion for continuous**: `workflow/pipeline_continuous.py` detects continuous intent (`pipeline_effective_continuous`) and emits `completion_warning_cluster_to_serverless_continuous` when an existing cluster-compute pipeline is auto-migrated to serverless to satisfy continuous mode (DLT continuous requires serverless)
  - **Rollback captures `continuous` flag**: Mode switches are fully reversible on pre-refresh failure
  - **Append-only**: notifications, tags merge with existing (never replace); use `_to_remove` for removals
  - **Cross-share sync**: Pipeline field updates propagate to all sibling DB records + Databricks re-read verification
  - **Schedule recovery**: Pipeline flow recovers schedule state on failure (via `dbrx_schedule.py`)
  - **Schedule removal**: `schedule: {action: remove}` → sets `schedule_type = "PAUSED"` in DB (not "NONE")
  - **Polling**: 60-second interval, 3600-second (60 min) timeout (aligned with jobs)
  - **Revoke uses correct object type**: `_classify_assets_for_revoke()` reads actual share to determine TABLE vs VIEW before revoking — prevents silent failures when asset type doesn't match
  - **API pipeline delete** (`routes_pipelines.py`): Preflight validation via `_preflight_pipeline_delete_domain_checks()` — requires domain DB (409 if not configured), single active DB row with non-null `share_id`, 3-tier `target_table` FQN, single-share constraint, no cross-consumer (pipeline or job) writing to same target. Revokes target from share, updates `share_assets` via `remove_share_asset_fqn_case_insensitive()`, then deletes pipeline in Databricks + soft-deletes DB row.
  - **UPDATE: pipeline deletion for removed assets** (`delete_pipelines_for_removed_assets` in `pipeline_flow.py`): After `ensure_shares` collects `removed_assets_per_share`, Step 5.5 deletes DLT pipelines whose source or target was removed. **Phase 0** matches resolved/explicit 3-tier targets (`removed_target_assets` ∪ `target_assets_to_remove`) to DB `target_table`. **Phase 1** matches `removed_assets` to `source_table` (with fallback to `target_table`). When several pipelines share one source, Phase 1 **narrows** candidates to rows whose `target_table` is in the same resolved target set as Phase 0 (when non-empty) and **excludes** `pipeline_id`s already deleted in Phase 0 before running ambiguity checks—avoiding false “multiple pipelines” failures on stale in-memory listing. Optional **`yaml_pipelines`** (from the share’s `pipelines:` list) derives expected target FQNs for further disambiguation; `provisioning_update.py` and `provisioning.py` pass it together with `ext_catalog_name` / `ext_schema_name`.

- **Job Behavior** (Databricks Jobs — merge incremental / full refresh):
  - **Load strategies**: `scd1` (upsert), `scd2` (history tracking), `full_refresh` (drop+reload)
  - **Auto-detection**: No load_strategy + no key_columns/watermark → `full_refresh`; key_columns + watermark → `scd1`
  - **Schema discovery**: 2-tier source_asset → auto-discover all objects, one job per object (full_refresh default)
  - **Schema + pipeline coexistence**: Schema jobs auto-skip objects already covered by a pipeline in the same share (at upload time via `parser_factory` and at provisioning time via `_prepare_job_specs`)
  - **object_overrides**: Per-object incremental config within schema-level jobs (specific objects get scd1/scd2, rest full_refresh)
  - **Job naming**: `{job_name_prefix}_{schema}_{object_name}` (e.g., `orders_sync_sales_orders`)
  - **Target naming**: `{ext_catalog}.{ext_schema}.{prefix}_{object}` (no prefix → same name as source)
  - **Target collision preflight**: Checks both active AND soft-deleted DB records (previously-managed tables reused, not blocked). Cross-share target ownership validated: error if a different share's job/pipeline already writes to the same full 3-tier FQN target **and** this share does not already have a matching managed job row; if **this** share already has the row, UPDATE preflight does not fail solely because another share also has one. Error message suggests `reuse: true` or different `target_asset`.
  - **Cross-type target validation**: A job and pipeline cannot write to the same full 3-tier FQN target. Checked in both `validate_job_target_collisions` (Step A2 YAML + Step B DB) and `validate_pipeline_source_uniqueness` (Check 3b). Full FQN match only — different catalog/schema with same table name is allowed.
  - **Safe upgrade** (load strategy change): New versioned job (_v2, _v3) created → runs → verified → old job deleted LAST. Target table NEVER dropped during upgrades (compliance rule)
  - **Compute switching** (serverless↔cluster): In-place `jobs.update()`, no new job created
  - **Notifications/tags**: APPEND-ONLY (same as pipelines). `notification_to_add`, `notification_to_remove`, `tags`, `tags_to_remove`
  - **Carry-forward**: Unspecified fields in UPDATE YAML are carried forward from existing config (never wiped)
  - **Initial run**: Every new job runs immediately. FAILED → COMPLETED_WITH_WARNINGS (job stays, user notified). Status update uses in-place DB UPDATE (no SCD2 version for PENDING→COMPLETED).
  - **Polling**: 60-second interval, 3600-second (60 min) timeout. No DB writes during polling.
  - **Schema removal**: `share_assets_to_remove` with 2-tier → requires `delete_all: true` confirmation
  - **Ambiguity**: Same source with multiple targets → disambiguate using YAML `target_asset` if provided, otherwise ERROR with `target_assets_to_remove` suggestion
  - **Cross-share reuse**: `reuse: true` → attach existing job from any share (`list_by_source_asset` not scoped to current share when not reusing); tie-break prefers row on current `share_id`, then matching `target_asset`, else ERROR. No modifications, protected on delete
  - **Immutable on UPDATE**: `source_asset` and `target_asset` cannot be changed
  - **Removal cleanup**: No cross-share → delete target table + revoke from share + delete job + soft-delete DB. Cross-share → revoke from THIS share only + soft-delete this share's DB record (target table and Databricks job stay for other shares)
  - **UPDATE: job deletion for removed assets** (`delete_jobs_for_removed_assets` in `job_flow.py`): Same two-phase idea as pipelines—**Phase 0** by resolved/explicit `target_assets`, **Phase 1** by `removed_assets` / `source_asset`. Phase 1 narrows to `target_assets` when present, drops rows already handled in Phase 0 (`processed_job_ids`), and optionally narrows using **`yaml_jobs`** + delta_share catalog/schema/prefix (derived targets like provisioning). **`provisioning_update.py`** passes share `jobs` and delta_share fields; failures propagate (no broad swallow). Schema-level removals still require `delete_all: true` where applicable.
  - **DB table**: `deltashare.jobs` with SCD2 + compliance columns (initial_run_status, upgrade tracking, source_schema lineage)

- **Share Asset Governance** (compliance):
  - **Source assets NEVER attached to shares** — only target assets (produced by pipeline refresh or job run) belong in the Databricks share
  - **Deferral guard** extracts BOTH pipeline AND job `source_asset` entries (including 2-tier schema sources and their 3-tier members via prefix matching)
  - **Case-insensitive matching** for `_removed_targets_by_share` and all scrub/filter operations
  - **Databricks re-read before persist**: `_refresh_share_assets_from_databricks()` re-reads actual share state before each `persist_shares_to_db` call (Step 7 and Step 6d) to prevent stale intermediate state from dropping assets
  - **Revoke failure surfaced**: Matching-path revoke failures logged at ERROR level (not swallowed); DB re-read always runs to reflect actual state

- **UC Target Guard** (`uc_target_guard.py`):
  - Ensures UC target objects (3-tier FQN) are only removed when no remaining pipeline or job row still represents an active consumer
  - `UcTargetDeleteRunContext` — mutable per-run dataclass tracking `deleted_databricks_pipeline_ids` and `deleted_databricks_job_ids` (resources already removed in the current DELETE pack run)
  - `should_delete_uc_target_in_databricks()` — queries both pipeline and job repositories for consumers of a target FQN (case-insensitive), excluding resources already deleted in the same run
  - `delete_uc_target_table_if_allowed()` — drops the UC table from Databricks only when `should_delete_uc_target_in_databricks()` returns True; logs warnings on SDK errors but does not raise
  - Prevents orphaning UC tables when multiple pipelines/jobs reference the same 3-tier target

- **Removal Verification** (`removal_verify.py`):
  - Preflight check that share asset removal won't orphan pipeline/job DB rows
  - Simulates Phase 0 + Phase 1 matching logic from `delete_pipelines_for_removed_assets` / `delete_jobs_for_removed_assets` without executing any Databricks operations
  - Called from `share_flow.py` before revocation proceeds
  - Raises `ValueError` if any at-risk pipeline/job row would not be matched (orphan risk)

- **Recipient Activation Token Lifecycle** (D2O recipients):
  - Token created on D2O recipient provisioning -> tracked in `recipient_activation_tokens` table
  - Token rotation via `PUT /api/recipients/{name}/rotate-tokens` -> new version created, old token marked ROTATED
  - Token expiry extension via `PUT /api/recipients/{name}/expiration-time` -> updates `token_expires_on`
  - Activation URL emailed to configurators (when `enable_notifications` is true)
  - **One email per recipient**: `_emailed_recipients` set prevents duplicate emails
  - **Activation URL from DB**: Email reads activation URL and token expiry from persisted DB record (not in-memory `token_entry`)
  - **Case-insensitive D2O check**: `str(_recipient_type).upper() == "D2O"`
  - **Per-recipient configurator emails**: Matched by `recipient_name`, with fallback to first available
  - **Token expiry display**: 9999-12-31 sentinel → "Never expires"; real dates formatted as "Month DD, YYYY at HH:MM UTC"
  - Email tracking: `email_sent`, `emailed_at` fields on activation token record
  - DB sync helpers: `_sync_activation_token_to_db()`, `_sync_activation_token_expiry_extension_to_db()`

- **Status Tracking** (SCD2 optimization):
  - **Intermediate step progress**: `StatusTracker.update()` uses in-place UPDATE (no SCD2 version) via `update_status_in_place()`
  - **Terminal states only**: `complete()`, `complete_with_warnings()`, `fail()` create SCD2 versions
  - **Job initial run status**: Updated in-place via `update_initial_run_status_in_place()` (no SCD2 version for PENDING→COMPLETED)
  - Reduces ~30 SCD2 versions per run to ~2-3

- **DB Sync Reliability** (API routes):
  - `_sync_share_to_db()`, `_sync_recipient_to_db()`, `_sync_pipeline_to_db()`, `_sync_activation_token_to_db()` retry once on failure
  - Return `{"synced": bool, "error": str}` status dict
  - Set `X-DB-Sync-Status: failed` response header when sync fails after retry
  - Log at ERROR level on final failure (not WARNING)

- **Schema Auto-Migration** (`workflow/db/schema_diff.py`):
  - `DomainDBPool.initialize()` runs `auto_migrate(pool)` on every startup
  - Compares expected schema (parsed from `schema.sql`) to live `information_schema` and applies safe ALTERs only — never drops tables
  - Known column renames in `COLUMN_RENAMES` (e.g. `tenants.business_line_name → tenant_name`); explicit drops in `COLUMNS_TO_DROP` (legacy columns only); `NULLABLE_OVERRIDES` relaxes NOT NULL on API-created rows
  - New columns added via `ALTER TABLE ... ADD COLUMN`; constraint drift on existing columns is logged, not enforced

- **Pipeline Notification Structured Dicts** (`workflow/db/pipeline_notification_structured.py`):
  - DB column `pipelines.notification_list` stores `{on_success: [...], on_failure: [...], on_start: [...]}`
  - DLT spec API only supports `on-update-success`, `on-update-failure`, `on-update-fatal-failure`, `on-flow-failure` (no start alert) — `on_start` lives on the schedule job instead
  - Converters: `structured_dict_to_pipeline_notifications`, `pipeline_notifications_from_get_spec`, `notification_list_for_pipeline_db`, `merge_notification_add/remove`, `union_notification_structured`
  - `recover_notification_emails_from_db()` (`pipeline_notification_recovery.py`) reads current row, then SCD2 history, as fallback when Databricks returns no notifications

- **Feature Flags**:
  - Workflow system gated by `enable_workflow` + `domain_db_connection_string`
  - Email notifications gated by `enable_notifications` + `sendgrid_api_key`

- **Router Registration**: 9 routers registered unconditionally in `main.py` (health, catalog, recipient, share, pipelines, jobs, schedule, metrics, tenant), workflow router conditionally. All with `/api` prefix.

- **Error Handling**:
  - Global middleware catches broad exceptions -> 500 Internal Server Error
  - Pydantic validation errors -> 422 Unprocessable Entity
  - Databricks SDK errors mapped to appropriate HTTP status codes:
    - `Unauthenticated` -> 401
    - `PermissionDenied` -> 403
    - `NotFound` -> 404
    - `BadRequest` -> 400
    - Other `DatabricksError` -> 502 Bad Gateway
  - Service layer returns `ShareInfo | str` or `RecipientInfo | str` - string indicates error

- **OpenAPI Customization**:
  - Custom `operationId` generator creates prettier function names for generated SDKs
  - Schema converted from OpenAPI 3.1.0 to 3.0.3 for Azure API Management compatibility

- **Response Field Naming**: Use PascalCase for API response fields (`Message`, `Share`, `Recipient`), snake_case for request bodies and internal fields

### Database Schema (18 tables)

Counts match [`workflow/db/schema.sql`](api_layer/src/dbrx_api/workflow/db/schema.sql).

**SCD Type 2 mutable entities (14 tables):**
1. `deltashare.tenants` — Business lines
2. `deltashare.tenant_regions` — Maps tenant + region -> workspace URL
3. `deltashare.tenant_packs` — Tenant onboarding upload tracking
4. `deltashare.projects` — Projects under tenants
5. `deltashare.users` — Azure AD user sync
6. `deltashare.ad_groups` — Azure AD group sync
7. `deltashare.databricks_objects` — Databricks workspace object catalog
8. `deltashare.share_packs` — Share pack config and status tracking
9. `deltashare.requests` — Approval workflow requests
10. `deltashare.recipients` — Provisioned recipients
11. `deltashare.recipient_activation_tokens` — D2O token lifecycle tracking
12. `deltashare.shares` — Provisioned shares
13. `deltashare.pipelines` — Provisioned DLT pipelines
14. `deltashare.jobs` — Provisioned Databricks jobs (merge incremental / full refresh) with compliance columns: `source_schema` (lineage), `initial_run_status/at/error`, `previous_job_name/databricks_job_id/load_strategy`, `upgrade_reason`

**Append-only event tables (4 tables):**
15. `deltashare.job_metrics` — Pipeline execution metrics
16. `deltashare.project_costs` — Azure/Databricks cost tracking
17. `deltashare.sync_jobs` — Sync job execution tracking
18. `deltashare.notifications` — Outbound email notification log

### Dependencies

- **Core**: `fastapi`, `pydantic`, `pydantic_settings`, `dotenv`, `typing-extensions`, `loguru`
- **Optional groups**:
  - `[dbrx]`: `databricks-sdk` (required for actual functionality)
  - `[api]`: `uvicorn` (required to run the server)
  - `[azure]`: `azure-storage-blob`, `azure-identity`, `azure-keyvault-secrets`, `asyncpg`
  - `[workflow]`: `PyYAML`, `openpyxl`, `azure-storage-queue`, `asyncpg`, `httpx`, `sendgrid`
  - `[datadog]`: `aiohttp`
  - `[test]`: `pytest`, `pytest-cov`, `httpx`, `pytest-asyncio`, `uvicorn`
  - `[release]`: `build`, `twine`
  - `[static-code-qa]`: linting/formatting tools
  - `[dev]`: All optional dependencies combined

## Code Quality Configuration

- **Line length**: 119 characters (black, flake8, isort)
- **Formatter**: black
- **Import sorting**: isort with VERTICAL_HANGING_INDENT profile
- **Linter**: pylint, flake8
- **Test coverage**: Minimum 0% (configured but not enforced)
- **Pre-commit hooks**: Includes trailing whitespace, end-of-file-fixer, merge conflict detection, large file checks, and more

## Databricks SDK Usage Patterns

### WorkspaceClient Creation
```python
from databricks.sdk import WorkspaceClient
from dbrx_api.dbrx_auth.token_gen import get_auth_token
from datetime import datetime, timezone

session_token = get_auth_token(datetime.now(timezone.utc))[0]
w_client = WorkspaceClient(host=dltshr_workspace_url, token=session_token)
```

### Available SDK Operations
- **Shares**: `w_client.shares.create()`, `get()`, `list_shares()`, `update()`, `delete()`, `share_permissions()`, `update_permissions()`
- **Recipients**: `w_client.recipients.create()`, `get()`, `list()`, `update()`, `delete()`, `rotate_token()`
- **Pipelines**: `w_client.pipelines.create()`, `get()`, `update()`, `delete()`, `start_update()`, `stop()`
- **Jobs**: `w_client.jobs.create()`, `get()`, `list()`, `run_now()`, `cancel_run()`, `delete()`
- **Catalogs**: `w_client.catalogs.create()`, `list()`, workspace bindings operations

### Data Object Management
Use `SharedDataObject` and `SharedDataObjectUpdate` with action types:
- `SharedDataObjectUpdateAction.ADD` - Add objects to share
- `SharedDataObjectUpdateAction.REMOVE` - Remove objects from share
- `SharedDataObjectUpdateAction.UPDATE` - Update object properties

Object types: `TABLE`, `VIEW`, `SCHEMA` (from `SharedDataObjectDataObjectType`)

### Recipient Type Differences
- **D2D recipients**: Use `AuthenticationType.DATABRICKS`, require `data_recipient_global_metastore_id` (format: `cloud:region:uuid`), do NOT support IP access lists
- **D2O recipients**: Use `AuthenticationType.TOKEN`, return activation URL and tokens, support `IpAccessList` with `allowed_ip_addresses`

## Important Notes

- **Package vs Module Name**: The package is named `deltashare_api` but the module is `dbrx_api` - be aware of this mismatch when importing
- **API Documentation**: The API docs are served at the root URL (`/`) with a custom Swagger UI including a download button for the OpenAPI spec
- **Version Management**: Package, OpenAPI, and `/api/health` `version` use `api_layer/version.txt` via `read_app_version()` / FastAPI `app.version`. Keep repo `config.json` `appVersion` aligned manually with `version.txt` for non-Python tooling; fallback `0.0.1` if the file is missing or empty
- **Git Workflow**: Pre-commit hook prevents direct commits to `main` branch (skipped in CI with `SKIP=no-commit-to-branch`)
- **Workspace URL Pattern**: API routes (share, recipient, etc.) use `X-Workspace-URL` header; workflow upload endpoint reads `workspace_url` from YAML metadata and validates against tenant onboarding (no header needed)
- **Working Directory**: Run `make` commands from `api_layer/` directory (pyproject.toml is in root)
- **Templates**: All in `api_layer/sharepack_templates/`:
  - YAML templates (one comprehensive file per strategy):
    - `sample_sharepack_new.yaml` — NEW strategy (all scenarios: D2D/D2O recipients, shares, pipelines SCD1/SCD2/continuous/reuse, jobs incremental/full_refresh/schema/reuse)
    - `sample_sharepack_update.yaml` — UPDATE strategy (all scenarios: explicit add/remove, schedule changes, notification management, compute switch, continuous toggle, full_refresh, load strategy upgrade)
    - `sample_sharepack_delete.yaml` — DELETE strategy (all scenarios: full deletion, selective removal, schema bulk with delete_all, cross-share protection)
  - Excel templates (mirror YAML structure with sheets: Metadata, Recipients, Shares, Pipelines, Jobs):
    - `sample_sharepack_new.xlsx` — NEW strategy
    - `sample_sharepack_update.xlsx` — UPDATE strategy
    - `sample_sharepack_delete.xlsx` — DELETE strategy
  - Guides:
    - `SHARE_PACK_AUTHORING_GUIDE.md` — Authoring guide
    - `SHARE_ASSETS_EXPLICIT_APPROACH.md` — Explicit share assets documentation
    - `README.md` — Templates overview
  - Validators and tools:
    - `validate_yaml.py` — YAML share pack validator
    - `validate_excel.py` — Excel share pack validator
    - `generate_excel_templates.py` — Excel template generator script
- **Postman Collections**: All in `api_layer/postman_collection/` (10 collections, 75 requests total):
  - `Health_API.postman_collection.json` (2 requests)
  - `Catalog_API.postman_collection.json` (5 requests)
  - `Recipients_API.postman_collection.json` (10 requests)
  - `Shares_API.postman_collection.json` (8 requests)
  - `Pipelines_API.postman_collection.json` (10 requests)
  - `Jobs_API.postman_collection.json` (9 requests)
  - `Schedule_API.postman_collection.json` (10 requests)
  - `Metrics_API.postman_collection.json` (2 requests)
  - `Tenant_API.postman_collection.json` (14 requests)
  - `Workflow_API.postman_collection.json` (5 requests)

## Configuration Loading

The app automatically detects where to load configuration from:

| Environment | Detection | Config Source |
|-------------|-----------|---------------|
| **Azure Web App** | `WEBSITE_INSTANCE_ID` exists | App Settings |
| **Local (with .env)** | `.env` file exists | `.env` file |
| **Local (no .env)** | Neither | Shell environment variables |

### Required Environment Variables (lowercase, case-insensitive)

```env
# Databricks Authentication (Required)
client_id=<azure-service-principal-client-id>
client_secret=<azure-service-principal-secret>
account_id=<databricks-account-id>
```

### Optional Environment Variables

```env
# Workspace (optional - actual URL comes from X-Workspace-URL header)
dltshr_workspace_url=https://adb-xxx.azuredatabricks.net

# Azure Blob Logging
enable_blob_logging=false
azure_storage_account_url=https://<account>.blob.core.windows.net
azure_storage_connection_string=<connection-string>
azure_storage_sas_url=<sas-url>
azure_storage_logs_container=logging

# PostgreSQL Logging
enable_postgresql_logging=false
postgresql_connection_string=<connection-string>
postgresql_log_table=application_logs
postgresql_min_log_level=WARNING

# Datadog APM (ddtrace)
enable_datadog_apm=false
dd_api_key=<datadog-api-key>
dd_service=deltashare-api

# Splunk HEC log forwarding (off when splunk_hec_token is unset)
splunk_hec_token=<splunk-hec-token>
splunk_host=https://http-inputs-jll.splunkcloud.com
# splunk_source defaults to {dd_service}-{ENVIRONMENT} when unset
splunk_source=
splunk_sourcetype=edp-api-sdk
splunk_ssl_verify=false

# Workflow System (feature-flagged)
enable_workflow=false
domain_db_connection_string=<postgresql-connection-string>

# Azure Storage Queue (for workflow processing)
azure_queue_connection_string=<connection-string>
azure_queue_name=sharepack-processing
sync_queue_name=sync-triggers

# Azure AD / Graph API
azure_tenant_id=<tenant-id>
graph_client_id=<client-id>
graph_client_secret=<client-secret>

# Email Notifications (SendGrid)
sendgrid_api_key=<sendgrid-api-key>
enable_notifications=false
notification_from_email=deltashare-noreply@jll.com

# SMTP (legacy, may still be referenced)
smtp_host=<smtp-server>
smtp_port=587
smtp_username=<username>
smtp_password=<password>

# Azure Cost Management
azure_subscription_id=<subscription-id>
```

### Azure Web App Deployment

Set variables in **Configuration > Application settings**. The app auto-detects Azure and reads from App Settings instead of .env file.

## Workflow Enums Reference

Key enums in `workflow/enums.py` (all are `str, Enum`):

| Enum | Values | Usage |
|------|--------|-------|
| `Strategy` | NEW, UPDATE, DELETE | Share pack provisioning strategy |
| `SharePackStatus` | IN_PROGRESS, COMPLETED, FAILED, VALIDATION_FAILED | Share pack status |
| `RecipientType` | D2D, D2O | Recipient authentication type |
| `SCDType` | 1, 2, full_refresh | Pipeline SCD type |
| `ScheduleType` | CRON, CONTINUOUS, PAUSED, DELETED, NO_SCHEDULE | Pipeline schedule mode (DB-side states cover paused/deleted/missing schedules) |
| `Region` | AM, EMEA | Geographic regions |
| `ApproverStatus` | approved, declined, request_more_info, pending | Approval decisions |
| `SyncType` | AD_USERS, AD_GROUPS, DATABRICKS_OBJECTS, JOB_METRICS, PROJECT_COSTS | Background sync types |
| `JobType` | MERGE_INCREMENTAL, FULL_REFRESH | Databricks job sync type |
| `LoadStrategy` | scd1, scd2, full_refresh | Data load strategy for jobs |
| `NotificationType` | PROVISION_SUCCESS, PROVISION_FAILURE, VALIDATION_FAILURE, SYNC_FAILURE, PIPELINE_FAILURE, APPROVAL_REQUIRED | Email event types |
