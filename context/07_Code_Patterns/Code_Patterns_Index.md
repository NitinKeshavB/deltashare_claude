# Code Patterns Index

**Usage**: AI agents read this index before writing any code (CLAUDE.md P0 #3).
Skills require this file at `context/07_Code_Patterns/Code_Patterns_Index.md`.

**Pattern ID convention**
- `F-XXX` — Frontend pattern (Phase 2; see note below)
- `B-XXX` — Backend pattern (Python / FastAPI / orchestrator)
- `D-XXX` — Database / Data pattern (asyncpg / SCD2 / schema)

**State legend**: `stable` = production-proven · `experimental` = in use but evolving · `deprecated` = do **not** use in new code.

---

## Frontend Patterns (F-XXX)

| ID | Name | Description | State | File |
|----|------|-------------|-------|------|
| — | (none registered) | Phase 1 is REST-API-only. F-XXX patterns will be registered when the planned Next.js + shadcn UI under `web/` lands (Phase 2). | — | — |

---

## Backend Patterns (B-XXX)

| ID | Name | Description | State | File |
|----|------|-------------|-------|------|
| B-001 | FastAPI Application Factory | `create_app(settings)` builds app, attaches `Settings` + `TokenManager` to `app.state`, mounts 10 routers under `/api`, wires error handlers, forces OpenAPI 3.0.3. | stable | [B-001](Backend_Patterns/Patterns/B-001-fastapi-application-factory.md) |
| B-002 | Per-Request Workspace URL Dependency | `get_workspace_url()` FastAPI dependency validates `X-Workspace-URL` (HTTPS, Databricks domain pattern, DNS+HEAD reachability) on every API route. | stable | [B-002](Backend_Patterns/Patterns/B-002-per-request-workspace-url.md) |
| B-003 | Token Manager (in-memory OAuth caching) | Thread-safe `TokenManager` on `app.state`; `get_auth_token(now)` returns cached OAuth2 token, refreshes 5 min before expiry. | stable | [B-003](Backend_Patterns/Patterns/B-003-token-manager.md) |
| B-004 | Workflow Strategy Orchestrator | Three entry points — `provisioning.py` (NEW), `provisioning_update.py` (UPDATE), `provisioning_delete.py` (DELETE) — driven by `validators/strategy_detector.py`. | stable | [B-004](Backend_Patterns/Patterns/B-004-workflow-strategy-orchestrator.md) |
| B-005 | Deferred DB Writes | `ensure_recipients/shares/pipelines/jobs` do Databricks-only work first; DB persistence runs in `db_persist.py` only after every Databricks step succeeds. | stable | [B-005](Backend_Patterns/Patterns/B-005-deferred-db-writes.md) |
| B-006 | Centralized Rollback | Mutable `rollback_list` + `db_entries` lists flow through every `ensure_*` flow; orchestrator owns rollback when any step fails. | stable | [B-006](Backend_Patterns/Patterns/B-006-centralized-rollback.md) |
| B-007 | Databricks-First Sync with Retry | Direct API routes (`routes_share.py`, `routes_recipient.py`, `routes_pipelines.py`) perform Databricks op first, then `_sync_*_to_db` with one retry, then `X-DB-Sync-Status: failed` response header on persistent failure. | stable | [B-007](Backend_Patterns/Patterns/B-007-databricks-first-sync.md) |
| B-008 | Share Pack Parser Factory | Format detection (YAML vs Excel) + delegation in `workflow/parsers/parser_factory.py`; performs upload-time schema expansion for 2-tier job sources. | stable | [B-008](Backend_Patterns/Patterns/B-008-sharepack-parser-factory.md) |
| B-009 | Async Queue Consumer | `python -m dbrx_api.worker` runs `workflow/queue/queue_consumer.py` as a long-lived asyncio loop pulling from Azure Storage Queue. | stable | [B-009](Backend_Patterns/Patterns/B-009-async-queue-consumer.md) |
| B-010 | SendGrid Email Notification Service | `email_service.py` sends HTML templated emails; `sharepack_notifier.py` and `d2o_notifier.py` are the per-event entry points; records persist to `deltashare.notifications`. | stable | [B-010](Backend_Patterns/Patterns/B-010-sendgrid-email-service.md) |
| B-011 | Structured JSON Logging + Request Context | `loguru` + `StructuredFormatter` (Splunk-compatible); `jll-request-id` carried via contextvars; optional Azure Blob / PostgreSQL / Splunk HEC / Datadog APM sinks. | stable | [B-011](Backend_Patterns/Patterns/B-011-structured-logging-request-context.md) |
| B-012 | Two-Phase Asset Removal | Pipeline/Job deletion flows match removed assets in Phase 0 (resolved/explicit targets) then Phase 1 (sources, with target-set narrowing), excluding already-deleted IDs. | stable | [B-012](Backend_Patterns/Patterns/B-012-two-phase-asset-removal.md) |

---

## Database / Data Patterns (D-XXX)

| ID | Name | Description | State | File |
|----|------|-------------|-------|------|
| D-001 | SCD Type 2 Repository | Every mutable domain row carries `id`, `{entity}_id`, `effective_from/to`, `is_current`, `version`, `is_deleted`, `created_by`; new versions written via `workflow/db/scd2.py` helpers; change detection avoids no-op versions. | stable | [D-001](Database_Patterns/Patterns/D-001-scd2-repository.md) |
| D-002 | Repository Pattern over asyncpg | One `repository_*.py` module per domain table; inherits `RepositoryBase`; no ORM, raw parameterised SQL only. | stable | [D-002](Database_Patterns/Patterns/D-002-repository-asyncpg.md) |
| D-003 | Schema Auto-Migration on Startup | `DomainDBPool.initialize()` calls `schema_diff.auto_migrate(pool)`; safe ALTERs only (ADD COLUMN, RENAME via `COLUMN_RENAMES`, drop via `COLUMNS_TO_DROP`); never drops tables. | stable | [D-003](Database_Patterns/Patterns/D-003-schema-auto-migration.md) |
| D-004 | In-Place Status Update | Intermediate provisioning progress uses `update_status_in_place()` (no SCD2 version); only terminal states (`complete`, `complete_with_warnings`, `fail`) create SCD2 rows. Cuts ~30 versions per run to ~2-3. | stable | [D-004](Database_Patterns/Patterns/D-004-in-place-status-update.md) |
| D-005 | UC Target Guard / Cross-Share Ownership | `uc_target_guard.py` only drops UC tables when no remaining pipeline or job consumes the target FQN (excluding resources deleted in the same DELETE pack run). | stable | [D-005](Database_Patterns/Patterns/D-005-uc-target-guard.md) |

---

## Adding a new pattern

1. Pick the next available ID in the relevant series (F/B/D-XXX) — never renumber existing rows.
2. Add a one-line row above with `state=stable` (or `experimental`).
3. Copy `Backend_Patterns/Patterns/_TEMPLATE_B-XXX.md` (or the corresponding F / D template) to the right folder, rename to `{ID}-{kebab-name}.md`, and fill it in.
4. Wire the pattern into `context/07_Code_Patterns/Cross_Reference_Map.md` if it governs a domain term.
5. Deprecating a pattern: change `state=deprecated`, add a "Use {New-ID} instead" note in the detail file's header — never delete the row (audit trail).
