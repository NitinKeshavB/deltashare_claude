# DeltaShare — End-to-End Journey and What’s Next

This document describes how users and systems move from **onboarding** through **provisioning** to **day‑2 operations**, and summarizes **near-term** documentation and product follow-ups.

**Related:** [Confluence-style process flow](confluence/05-process-flow.md) · [Technical details / status codes](confluence/06-technical-details.md) · [Root README](../../README.md) · [API layer README](../../api_layer/README.md)

---

## 1. End-to-end paths

### 1.1 Recommended enterprise path (workflow + domain DB)

Typical sequence for governed, auditable sharing:

| Step | What happens | Where |
|------|----------------|-------|
| 1 | **Tenant onboarding** — business line, regions (AM/EMEA), workspace URLs, projects | `POST /api/workflow/tenant/upload` (YAML) → queue → `tenant_onboarding` |
| 2 | **Share pack (NEW)** — recipients, shares, DLT pipelines and/or merge jobs, schedules | `POST /api/workflow/sharepack/upload_and_validate` → queue → `provision_sharepack_new` |
| 3 | **Track status** | `GET /api/workflow/sharepack/{id}`, `GET /api/workflow/tenant/pack/{id}/status` |
| 4 | **Day‑2 changes** | Share pack **UPDATE** (selective YAML) or **DELETE** (name lists, optional pipeline names) via the same upload endpoint + queue |

**Requirements:** `enable_workflow=true`, `domain_db_connection_string`, Azure Storage Queue (for async processing). Workspace in share pack YAML must match the tenant region’s allowlisted URL.

**Data model:** PostgreSQL `deltashare` schema — SCD2 for tenants, shares, recipients, pipelines, jobs, etc.; append-only notifications and metrics.

### 1.2 Direct API path (Databricks + optional DB sync)

Operations against a single workspace using `X-Workspace-URL` (and APIM key):

- **Shares / recipients / catalogs** — CRUD and Delta Sharing object management (`routes_share.py`, `routes_recipient.py`, …).
- **DLT pipelines** — create, configure, schedules, full refresh (`routes_pipelines.py`).
- **Jobs & schedules** — merge incremental / full refresh jobs (`routes_jobs.py`, `routes_schedule.py`).

Many routes **sync** into the domain DB when `domain_db_pool` is configured (headers such as `X-DB-Sync-Status` on failure).

### 1.3 Where pipeline delete fits

| Mechanism | Use when |
|-----------|-----------|
| **Share pack DELETE strategy** | Removing whole shares/recipients/pipelines in bulk: per pipeline, cross-share check → stop schedule → revoke target from share → UC table drop when `uc_target_guard` allows → delete DLT → soft-delete DB row; then shares and recipients. |
| **`DELETE /api/pipelines/{name}`** | Narrow case: one **Databricks** pipeline name maps to **exactly one** current `deltashare.pipelines` row with `share_id` and a valid 3-tier `target_table`, and you want revoke-from-share + DB `share_assets` update + Databricks delete in one API call. |

If the domain row is **ambiguous** (0 or multiple rows, missing `share_id`, bad target FQN) or domain DB is **off**, the API returns **409** and directs callers to **share pack YAML** (`/api/workflow/sharepack/upload_and_validate`).

**Assumption:** Provisioning prevents duplicate pipelines/jobs on the same UC target; the delete endpoint does **not** re-scan all pipelines/jobs by target.

---

## 2. Pipeline delete API — sequence (success)

Order matters so Delta Sharing does not keep a registration that blocks UC cleanup elsewhere:

1. **Preflight (PostgreSQL):** one active row for `pipeline_name`, `share_id` present, `target_table` is `catalog.schema.object`.
2. **Databricks:** resolve `share_name` from `share_id`, classify object type, **revoke** target from that share (`revoke_data_object_from_share`).
3. **PostgreSQL:** remove target FQN from that share’s `share_assets` (SCD2).
4. **Databricks:** delete the DLT pipeline.
5. **PostgreSQL:** SCD2 soft-delete the pipeline row.

**Response headers (partial failure):** `X-DB-Sync-Status: failed` if soft-delete fails after Databricks delete; **500** if share `share_assets` update fails after a successful revoke.

**Code:** `routes_pipelines.delete_pipeline_by_name`, `ShareRepository.remove_share_asset_fqn_case_insensitive`, `share_flow._classify_assets_for_revoke`.

---

## 3. Component map (mental model)

```text
Client / APIM
    → FastAPI (routes_*)
        → dltshr/* , jobs/*  (Databricks SDK)
        → workflow/orchestrator/* (share pack strategies)
        → workflow/db/* (asyncpg, SCD2)
    ← JSON + OpenAPI 3.0.3
```

---

## 4. What’s next (near-term)

| Area | Direction |
|------|-----------|
| **Frontend (Phase 2)** | Next.js app under `web/` — operator UI for tenants, share packs, and read-only status (see [04-future-state.md](confluence/04-future-state.md)). |
| **Documentation** | Keep OpenAPI (`make generate-openapi`), Postman collections, and this repo’s `documentation/docs/` aligned after API changes. |
| **Pipeline delete (optional)** | UC `DROP TABLE` after revoke is **not** part of the current REST delete; workflow DELETE may use `uc_target_guard` separately. Revisit if product wants symmetric UC cleanup from the API. |
| **Observability** | Continue structured logging (`jll-request-id`), Splunk/Datadog, and domain DB notification tables for email audit. |

---

**Document version:** 1.0 · **Last updated:** 2026-04-09
