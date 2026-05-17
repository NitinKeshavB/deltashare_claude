# Cross-Reference Map

**Usage**: links Domain Glossary terms → Code Patterns → File locations.
Used by AI agents to quickly locate code given a domain concept.

## Term → Pattern mapping

| Domain Term | Governing Patterns | Primary Files | Notes |
|-------------|-------------------|---------------|-------|
| Share | B-007 (Databricks-first sync) · D-001 (SCD2) · D-002 (repository) | `api_layer/src/dbrx_api/dltshr/share.py`, `routes/routes_share.py`, `workflow/db/repository_share.py` | Share assets are read directly from Databricks before each persist to avoid stale state. |
| Recipient | B-007 · D-001 · D-002 | `api_layer/src/dbrx_api/dltshr/recipient.py`, `routes/routes_recipient.py`, `workflow/db/repository_recipient.py` | D2D vs D2O branching in the same module. |
| D2D Recipient | B-002 (workspace URL) | `dltshr/recipient.py` (create_d2d_recipient) | Requires `data_recipient_global_metastore_id`. No IP allow-list. |
| D2O Recipient | B-007 · B-010 (SendGrid emails) | `dltshr/recipient.py`, `workflow/email/d2o_notifier.py`, `workflow/db/repository_activation_token.py` | Activation URL emailed to configurators. |
| Activation Token | B-010 · D-001 | `workflow/db/repository_activation_token.py`, `routes/routes_recipient.py` (`rotate_tokens`, `expiration_time`) | One-email-per-recipient dedup; expiry 9999-12-31 → "Never expires". |
| Share Pack | B-004 (strategy orchestrator) · B-005 (deferred DB) · B-006 (rollback) · B-008 (parser factory) | `routes/routes_workflow.py`, `workflow/orchestrator/provisioning*.py`, `workflow/parsers/parser_factory.py` | Three entry points: NEW / UPDATE / DELETE. |
| Tenant Pack | B-004 · D-001 | `workflow/orchestrator/tenant_onboarding.py`, `workflow/db/repository_tenant_pack.py` | Field-level append-only with `_to_remove` semantics. |
| Tenant / Tenant Region / Project | D-001 · D-002 | `workflow/db/repository_tenant.py`, `repository_project.py` | Project `client` immutable; `approver`/`configurator` append-only. |
| Pipeline | B-004 · B-005 · B-012 (two-phase removal) · D-005 (UC guard) | `jobs/dbrx_pipelines.py`, `workflow/orchestrator/pipeline_flow.py`, `workflow/db/repository_pipeline.py` | Continuous mode auto-coerces cluster → serverless (warning emitted). |
| Job | B-004 · B-005 · B-012 · D-005 | `jobs/dbrx_jobs.py`, `workflow/orchestrator/job_flow.py`, `workflow/db/repository_job.py` | Safe upgrade creates `_v2`, `_v3`; target tables never dropped during upgrade. |
| Load Strategy | B-004 | `workflow/orchestrator/job_flow.py`, `workflow/enums.py` (`LoadStrategy`) | Auto-detect: `key_columns + watermark` → `scd1`; otherwise `full_refresh`. |
| Source Asset / Target Asset | B-005 · D-005 | `workflow/orchestrator/share_flow.py`, `workflow/orchestrator/uc_target_guard.py` | **Source assets never attached to shares** — compliance rule. |
| Schedule Type | B-004 | `jobs/dbrx_schedule.py`, `workflow/orchestrator/pipeline_flow.py`, `workflow/enums.py` | `schedule: {action: remove}` → DB state `PAUSED`. |
| Strategy | B-004 | `workflow/validators/strategy_detector.py` | Result drives which `provisioning*.py` runs. |
| Workspace URL | B-002 | `dependencies.py` (`get_workspace_url`), `routes/routes_workflow.py` | API routes: header. Workflow upload: YAML `metadata.workspace_url`. |
| Cross-Share Reuse | B-005 · D-005 | `workflow/orchestrator/pipeline_flow.py`, `job_flow.py`, `uc_target_guard.py` | `reuse: true` → attach without modification; protected on delete. |
| Safe Upgrade | B-004 · D-001 | `workflow/orchestrator/job_flow.py`, `workflow/db/db_persist.py` (`persist_jobs_to_db`) | New versioned job runs → verified → old deleted. Job table never dropped. |
| Deferred DB Writes | B-005 · B-006 | `workflow/orchestrator/provisioning.py`, `db_persist.py` | All Databricks ops first; persistence only on success. |
| SCD Type 2 | D-001 | `workflow/db/scd2.py`, every `repository_*.py` | Change-detection skips no-op versions. |
| Share Pack Status | D-004 (in-place status update) | `workflow/orchestrator/status_tracker.py`, `repository_share_pack.py` | Intermediate steps in-place; terminal states create SCD2 version. |

## Layer boundary rules

| Boundary | Rule | Pattern |
|----------|------|---------|
| Inbound → API | `Ocp-Apim-Subscription-Key` header validated at APIM **and** re-checked by `verify_subscription_key()` (defense in depth). | B-001 |
| API → Business | Every Databricks-touching route MUST resolve `workspace_url` via `get_workspace_url()` (header) or YAML metadata (workflow) — never read from settings. | B-002 |
| Business → Databricks SDK | All `WorkspaceClient` instances built with a token obtained via `app.state.token_manager` / `get_auth_token(now)` — never construct with raw credentials in the route. | B-003 |
| Orchestrator → DB | DB writes happen **only after** all Databricks operations in the run succeed (deferred-writes invariant); persistence delegated to `db_persist.py`. | B-005 · B-006 |
| Source vs Target | **Source assets are never attached to Shares.** Only target assets (produced by pipeline refresh or job run) are added via `SharedDataObjectUpdate`. Compliance rule. | D-005 |
| UC Target deletion | A 3-tier UC table is dropped only when `should_delete_uc_target_in_databricks()` returns `True` — i.e., no other active pipeline/job row consumes the target FQN (case-insensitive, excluding same-run deletions). | D-005 |
| DB ↔ DB sync | API routes call `_sync_*_to_db()` with one retry; persistent failure → log at ERROR + set `X-DB-Sync-Status: failed` response header. Never raise. | B-007 |

## Access control enforcement points

| Layer | Enforcement point | File:Line pattern |
|-------|------------------|-------------------|
| Edge (APIM) | Subscription key validated at Azure API Management before reaching the app. | external (APIM policy) |
| API | `verify_subscription_key()` dependency rejects requests missing `Ocp-Apim-Subscription-Key`. | `api_layer/src/dbrx_api/dependencies.py` |
| API | `get_workspace_url()` validates `X-Workspace-URL` (HTTPS, Databricks domain pattern, DNS+HEAD reachable). | `api_layer/src/dbrx_api/dependencies.py` |
| Workflow upload | `workspace_url` in YAML metadata must match the whitelisted URL registered for the Tenant's region during onboarding; mismatch → 400 with descriptive error. | `api_layer/src/dbrx_api/routes/routes_workflow.py`, `workflow/orchestrator/tenant_onboarding.py` |
| Databricks ops | OAuth2 service-principal token (3-leg client credentials) issued per-call via `TokenManager`; no static bearer tokens stored. | `api_layer/src/dbrx_api/dbrx_auth/token_gen.py`, `token_manager.py` |
| D2O Recipient | Activation tokens stored hashed (Databricks-side); raw activation URL only emailed once to the configurator. | `workflow/email/d2o_notifier.py`, `repository_activation_token.py` |
| Cross-share writes | A Job/Pipeline cannot write to a 3-tier target already owned by a different Share unless the current Share also has the managed row (`reuse: true`). Enforced in `validate_job_target_collisions` and `validate_pipeline_source_uniqueness`. | `workflow/orchestrator/job_flow.py`, `pipeline_flow.py` |
