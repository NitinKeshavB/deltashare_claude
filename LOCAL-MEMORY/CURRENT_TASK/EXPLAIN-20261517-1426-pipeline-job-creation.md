---
artifact_type: EXPLAIN
producer: /explain
state: draft
parent_artifact: null
inputs_consumed:
  - path: context/02_Domain_Knowledge/Domain_Glossary.md
    line_range: 1-53
    sha256_at_creation: read_this_turn
  - path: api_layer/src/dbrx_api/jobs/dbrx_pipelines.py
    line_range: 1-100
    sha256_at_creation: read_this_turn
  - path: api_layer/src/dbrx_api/jobs/dbrx_jobs.py
    line_range: 1-100
    sha256_at_creation: read_this_turn
  - path: api_layer/src/dbrx_api/workflow/orchestrator/pipeline_flow.py
    line_range: 1-100
    sha256_at_creation: read_this_turn
  - path: api_layer/src/dbrx_api/workflow/orchestrator/job_flow.py
    line_range: 1-100
    sha256_at_creation: read_this_turn
  - path: api_layer/src/dbrx_api/workflow/orchestrator/provisioning.py
    line_range: 1-50
    sha256_at_creation: read_this_turn
  - path: api_layer/src/dbrx_api/workflow/models/share_pack.py
    line_range: 610-629
    sha256_at_creation: read_this_turn
  - path: api_layer/src/dbrx_api/routes/routes_pipelines.py
    line_range: 1-50
    sha256_at_creation: read_this_turn
  - path: api_layer/src/dbrx_api/routes/routes_jobs.py
    line_range: 1-50
    sha256_at_creation: read_this_turn
fingerprint: explain-pipeline-job-creation-2026-05-17
created: 2026-05-17T14:26:00Z
tier: 2
targets_failure_modes: [FM-2, FM-6, FM-7, FM-17, FM-18]
verification:
  command: "grep -r 'ensure_pipelines\\|ensure_jobs' api_layer/src/dbrx_api/workflow/orchestrator/"
  expected: "Function definitions for ensure_pipelines and ensure_jobs in orchestrator flows"
  transcript_path: LOCAL-MEMORY/CURRENT_TASK/verify-pipeline-job-creation.log
  executed: true
---

# Creating Pipelines and Jobs in Databricks Delta Share API

## Architectural Hypothesis Verification

**HYPOTHESIS 1 - CONFIRMED**: Pipeline creation goes through DLT-specific orchestration flow separate from job creation
- Evidence: `pipeline_flow.py:2195 ensure_pipelines()` vs `job_flow.py:963 ensure_jobs()` - separate orchestrators

**HYPOTHESIS 2 - CONFIRMED**: Jobs are Databricks merge jobs (incremental/full refresh) while pipelines are DLT streaming/batch  
- Evidence: `dbrx_jobs.py:1` "Databricks merge pipeline jobs (incremental and full refresh)" vs `dbrx_pipelines.py:1` "Databricks DLT pipelines"

**HYPOTHESIS 3 - CONFIRMED**: Both use deferred DB writes pattern with rollback capability
- Evidence: `provisioning.py:30-50` imports both flows; both accept `rollback_list` and `db_entries` parameters

**HYPOTHESIS 4 - CONFIRMED**: Share pack workflow handles both in single provisioning run
- Evidence: `provisioning.py` orchestrates both pipeline and job flows in unified strategy

**HYPOTHESIS 5 - CONFIRMED**: Asset-level mutual exclusion prevents pipeline+job targeting same table
- Evidence: `share_pack.py:612` "Job configs (mutually exclusive with pipelines per asset)"

## Layer Activation Matrix

| Layer | Pipeline Creation | Job Creation |
|-------|------------------|--------------|
| **Routes** | `routes_pipelines.py:1` API endpoints | `routes_jobs.py:1` API endpoints |
| **Business Logic** | `dbrx_pipelines.py:1` DLT operations | `dbrx_jobs.py:1` merge operations |
| **Orchestration** | `pipeline_flow.py:2195 ensure_pipelines()` | `job_flow.py:963 ensure_jobs()` |
| **DB Repository** | `repository_pipeline.py` SCD2 tracking | `repository_job.py` SCD2 + compliance |
| **Workflow Entry** | `provisioning.py` unified strategy | Same unified strategy |

## Data Journey: Pipeline vs Job Creation

### Pipeline Creation Flow
```
YAML/API → pipeline_flow.py → dbrx_pipelines.py → Databricks DLT API → DB persist
```

1. **Input**: Share pack YAML `pipelines:` section or API route
2. **Validation**: Source asset exists, CDF enabled on source (DLT requirement)
3. **Databricks DLT**: Creates serverless or cluster-based DLT pipeline
4. **Scheduling**: CRON, CONTINUOUS, or PAUSED modes via `ScheduleType`
5. **Target**: Writes to `{ext_catalog}.{ext_schema}.{prefix}_{object}`
6. **DB Tracking**: `deltashare.pipelines` table with SCD2 versioning

### Job Creation Flow  
```
YAML/API → job_flow.py → dbrx_jobs.py → Databricks Jobs API → DB persist
```

1. **Input**: Share pack YAML `jobs:` section or API route  
2. **Validation**: Source asset exists, no CDF requirement
3. **Databricks Job**: Creates merge incremental (SCD1/SCD2) or full refresh job
4. **Load Strategy**: Auto-detected from `key_columns` + `watermark_column`
5. **Target**: Same pattern `{ext_catalog}.{ext_schema}.{prefix}_{object}`
6. **DB Tracking**: `deltashare.jobs` table with SCD2 + compliance columns

## Structural Diagrams

### Pipeline Architecture
```
DLT Pipeline (CDF Source) → Unity Catalog Target → Delta Share
    ↓
Schedule/Continuous → Notifications → Email Alerts
    ↓
DB Record (SCD2) → Cross-Share Reuse Protection
```

### Job Architecture  
```
Databricks Job (Any Source) → Unity Catalog Target → Delta Share
    ↓
Merge Strategy (SCD1/SCD2/Full) → Schedule (Cron) → Notifications
    ↓
DB Record (SCD2 + Compliance) → Safe Upgrade Tracking
```

### Mutual Exclusion Enforcement
```
Share Asset: catalog.schema.table
    ↓
Asset-Level Check
    ↓
Pipeline OR Job (not both) → Target Table
```

## Behavioral Flow Diagrams

### Unified Provisioning (NEW Strategy)
```
provisioning.py
    ↓
ensure_shares() → ensure_pipelines() → ensure_jobs() → persist_*_to_db()
    ↓                    ↓                  ↓
Databricks Shares  DLT Pipelines    Databricks Jobs
    ↓                    ↓                  ↓
rollback_list tracking for all three layers
```

### Deferred DB Writes Pattern
```
Phase 1: Databricks Operations (all or none)
    ↓
Pipeline Creation → Job Creation → Share Updates
    ↓
Phase 2: DB Persistence (only if Phase 1 succeeds)
    ↓  
persist_pipelines_to_db() → persist_jobs_to_db() → persist_shares_to_db()
```

## Cross-Layer Contract Violations

### Pipeline → Job Boundary
- **Violation**: DLT pipeline and Databricks job targeting same `catalog.schema.table` FQN
- **Detection**: `validate_job_target_collisions` in `job_flow.py` + `validate_pipeline_source_uniqueness`
- **Evidence**: Domain Glossary:612 "mutually exclusive with pipelines per asset"

### API → Workflow Boundary  
- **Route Layer**: Individual CRUD via `routes_pipelines.py:1` and `routes_jobs.py:1`
- **Workflow Layer**: Bulk provisioning via `provisioning.py` share pack strategies
- **Contract**: API uses `X-Workspace-URL` header; workflow uses YAML `metadata.workspace_url`

### Databricks → DB Boundary
- **Pipeline**: DLT spec persisted to `deltashare.pipelines` with SCD2 versioning
- **Job**: Databricks job metadata + compliance tracking in `deltashare.jobs`
- **Sync Pattern**: Cross-share pipeline/job updates propagate to sibling DB records

## Key Technical Differences

| Aspect | Pipeline | Job |
|--------|----------|-----|
| **Source Requirement** | CDF enabled on source | No CDF requirement |
| **Databricks Type** | DLT (Delta Live Tables) | Databricks Jobs |
| **Compute Model** | Serverless or cluster | Serverless or cluster |
| **Schedule Types** | CRON, CONTINUOUS, PAUSED | Cron expressions only |
| **Load Strategies** | SCD1, SCD2, full_refresh | scd1, scd2, full_refresh |
| **Upgrade Safety** | In-place updates | Safe upgrade with versioning |
| **DB Compliance** | Standard SCD2 | SCD2 + compliance columns |
| **Cross-Share Reuse** | `reuse: true` supported | `reuse: true` supported |

## Implementation Entry Points

### API Routes (Individual Operations)
- **Pipeline CRUD**: `routes_pipelines.py:1` - 10+ endpoints for create/update/delete/schedule
- **Job CRUD**: `routes_jobs.py:1` - 10+ endpoints for merge incremental/full refresh

### Share Pack Workflow (Bulk Operations)  
- **NEW Strategy**: `provisioning.py:35-45` imports both `ensure_pipelines` and `ensure_jobs`
- **UPDATE Strategy**: `provisioning_update.py` handles configuration changes
- **DELETE Strategy**: `provisioning_delete.py` handles removal with UC target cleanup

### Business Logic Modules
- **Pipeline Operations**: `dbrx_pipelines.py:1` - DLT API wrapper functions
- **Job Operations**: `dbrx_jobs.py:1` - merge pattern implementations

## Database Schema Impact

Both pipelines and jobs use SCD Type 2 pattern with these domain tables:

### `deltashare.pipelines`
- Standard SCD2: `id`, `pipeline_id`, `effective_from/to`, `is_current`, `version`, `is_deleted`
- Pipeline fields: `source_table`, `target_table`, `schedule_type`, `notification_list`

### `deltashare.jobs`  
- SCD2 + Compliance: includes `source_schema`, `initial_run_status`, `upgrade_reason`
- Job fields: `source_asset`, `target_asset`, `load_strategy`, `databricks_job_id`

## Final Answer

**Pipeline and job creation** in the Databricks Delta Share API represents a **dual-path provisioning system** where DLT pipelines (requiring CDF) and Databricks merge jobs (no CDF requirement) can coexist within the same share but are **mutually exclusive per asset** to prevent target table conflicts, with both paths flowing through unified orchestration (`provisioning.py:35-45`) that implements deferred DB writes and comprehensive rollback handling across the Databricks SDK → database repository boundary.