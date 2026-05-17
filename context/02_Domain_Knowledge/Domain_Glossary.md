# Domain Glossary

**Usage**: AI agents call `Glob("**/Domain_Glossary.md")` to discover `DOCS_ROOT`.
This file MUST exist for skills to work correctly.

## Conventions
- Canonical names in **Title Case**.
- `(use)` = acceptable synonym. `(avoid)` = forbidden term, do not introduce in new code.
- `(configurable)` = the canonical form depends on context (load strategy, recipient type, etc.).
- Detail files live in `Glossary_Details/{term-slug}.md` and are linked from the Term column.

## Terms

| Term | Definition | Synonyms / Notes |
|------|-----------|------------------|
| [Share](Glossary_Details/share.md) | A named collection of Databricks data objects (tables, views, schemas) exposed to one or more recipients via Delta Sharing. | (use) Delta Share · (avoid) Dataset, Bundle, Export |
| [Recipient](Glossary_Details/recipient.md) | An entity granted access to a Share. Always typed as D2D or D2O. | (avoid) Consumer, Client, Subscriber |
| [D2D Recipient](Glossary_Details/d2d-recipient.md) | "Databricks-to-Databricks" recipient using `AuthenticationType.DATABRICKS`; requires `data_recipient_global_metastore_id` (`cloud:region:uuid`); does **not** support IP allow-lists. | (use) Databricks-to-Databricks Recipient · (avoid) Internal Recipient, B2B Recipient |
| [D2O Recipient](Glossary_Details/d2o-recipient.md) | "Databricks-to-Open" recipient using `AuthenticationType.TOKEN`; receives an activation URL and bearer token; supports IP access list. | (use) Databricks-to-Open Recipient · (avoid) External Recipient, Open Recipient |
| [Data Object](Glossary_Details/data-object.md) | A Databricks asset (TABLE, VIEW, SCHEMA) that can be added to a Share. Streaming tables and materialized views are TABLE-typed. | (use) Shared Data Object · (avoid) Asset (overloaded), Entity |
| [Source Asset](Glossary_Details/source-asset.md) | The upstream Databricks object a pipeline or job reads from. 3-tier FQN, or 2-tier `catalog.schema` for schema-level sources. **Never** attached to a Share. | (use) Source Table, Source Schema · (avoid) Origin, Input |
| [Target Asset](Glossary_Details/target-asset.md) | The downstream object a pipeline or job writes to. **Only target assets** are added to the Share. Naming: `{ext_catalog}.{ext_schema}.{prefix}_{object}`. | (use) Target Table · (avoid) Destination, Output, Sink |
| [Share Pack](Glossary_Details/share-pack.md) | A YAML or Excel configuration that declares recipients, shares, pipelines, and/or jobs to provision as a single transactional unit. | (use) Sharepack (one word, in code) · (avoid) Manifest, Bundle |
| [Tenant](Glossary_Details/tenant.md) | A business line that owns one or more Projects and operates in one or more Regions. Created via Tenant Pack onboarding. | (use) Business Line · (avoid) Org, Customer, Workspace Owner |
| [Tenant Region](Glossary_Details/tenant-region.md) | Maps a Tenant + Region (AM, EMEA) to a whitelisted Databricks `workspace_url`. Share-pack uploads must reference this URL. | (use) Region Binding · (avoid) Geo, Location |
| [Tenant Pack](Glossary_Details/tenant-pack.md) | A YAML configuration for onboarding Tenants, Tenant Regions, and Projects. Tracked separately from Share Packs in `tenant_packs`. | (avoid) Onboarding Manifest |
| [Project](Glossary_Details/project.md) | A workstream under a Tenant; carries an immutable `client` field plus append-only `approver` / `configurator` lists. Auto-created from a Share Pack if absent. | (avoid) Initiative, Workspace |
| [Pipeline](Glossary_Details/pipeline.md) | A Databricks DLT (Delta Live Tables) pipeline that synchronizes a Source Asset to a Target Asset on a schedule or continuously. Requires CDF on source. | (use) DLT Pipeline · (avoid) ETL, Workflow (already taken) |
| [Job](Glossary_Details/job.md) | A Databricks **Job** that runs merge incremental (SCD1/SCD2) or full-refresh logic. No CDF requirement. One job per Target Asset. | (use) Databricks Job, Sync Job · (avoid) Task (Databricks term for sub-step), Cron |
| [Load Strategy](Glossary_Details/load-strategy.md) | How a Job writes to its Target: `scd1` (upsert), `scd2` (history), `full_refresh` (drop + reload). | (configurable) Auto-detected from `key_columns` + `watermark_column` when absent · (avoid) Merge Mode |
| [Schedule Type](Glossary_Details/schedule-type.md) | Pipeline schedule mode: `CRON`, `CONTINUOUS`, `PAUSED`, `DELETED`, `NO_SCHEDULE`. | (avoid) Trigger, Cadence |
| [Strategy](Glossary_Details/strategy.md) | Share Pack provisioning strategy: `NEW`, `UPDATE`, `DELETE`. Detected by `strategy_detector.py` from the uploaded pack. | (avoid) Mode, Operation |
| [SCD Type 2](Glossary_Details/scd2.md) | Slowly Changing Dimension Type 2 — every domain row carries `id`, `{entity}_id`, `effective_from/to`, `is_current`, `version`, `is_deleted`. Implemented in `workflow/db/scd2.py`. | (use) SCD2 · (avoid) Versioned Row, Soft-Delete (different concept) |
| [Activation Token](Glossary_Details/activation-token.md) | Bearer token issued to a D2O Recipient for Delta Sharing access. Full lifecycle (create / rotate / extend / email) tracked in `recipient_activation_tokens`. | (avoid) API Key, Credential |
| [Share Pack Status](Glossary_Details/sharepack-status.md) | Lifecycle of a Share Pack: `IN_PROGRESS`, `COMPLETED`, `COMPLETED_WITH_WARNINGS`, `FAILED`, `VALIDATION_FAILED`. | (avoid) State, Result |
| [Approver Status](Glossary_Details/approver-status.md) | Approval decision recorded on a Request: `approved`, `declined`, `request_more_info`, `pending`. | (avoid) Verdict, Decision |
| [Workspace URL](Glossary_Details/workspace-url.md) | The Databricks workspace endpoint a request targets. Comes from `X-Workspace-URL` header (API) or YAML `metadata.workspace_url` (workflow). Must be HTTPS and match Databricks domain pattern. | (avoid) Host, Endpoint, Region URL |
| [Cross-Share Reuse](Glossary_Details/cross-share-reuse.md) | Mechanism (`reuse: true`) by which a Pipeline or Job created in one Share can be attached to a different Share without modification. Protected on DELETE. | (avoid) Pipeline Sharing, Job Sharing (overloaded) |
| [Safe Upgrade](Glossary_Details/safe-upgrade.md) | Job-only mechanism for changing `load_strategy`: a new versioned Job (`_v2`, `_v3`) is created and run; the old job is deleted **last**; the Target Table is **never** dropped. | (avoid) Migration, Cutover |
| [Deferred DB Writes](Glossary_Details/deferred-db-writes.md) | Orchestrator pattern: all Databricks SDK operations execute first; DB persistence happens only after every Databricks step succeeds. Mutable `rollback_list` + `db_entries` flow through the layer. | (avoid) Two-Phase Commit (different semantics), Saga |

## Tag legend

- `(use)` — accept this synonym in casual conversation, but **prefer the canonical name in code, schemas, docs, logs, and error messages**.
- `(avoid)` — never introduce in new code or docs; flag in review.
- `(configurable)` — the canonical form depends on context flagged in the term's detail file.

## Adding a new term

1. Add a row above (alphabetical within section).
2. Copy `Glossary_Details/_TEMPLATE.md` → `Glossary_Details/{term-slug}.md` and fill it.
3. If the term has a governing code pattern, also wire it into `context/07_Code_Patterns/Cross_Reference_Map.md`.
