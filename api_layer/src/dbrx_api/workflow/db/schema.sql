-- ════════════════════════════════════════════════════════════════════════════
-- Delta Share Workflow - Database Schema
-- ════════════════════════════════════════════════════════════════════════════
--
-- This schema implements SCD Type 2 (Slowly Changing Dimension Type 2) pattern
-- for mutable entities to preserve full historical changes.
--
-- Tables: 16 total
--   - 11 SCD Type 2 tables (mutable entities with version history)
--   - 5 Append-only tables (immutable event logs)
--
-- Database: PostgreSQL 14+
-- Schema: deltashare
-- ════════════════════════════════════════════════════════════════════════════

-- Create schema
CREATE SCHEMA IF NOT EXISTS deltashare;

-- ════════════════════════════════════════════════════════════════════════════
-- SCD TYPE 2 MUTABLE ENTITIES
-- ════════════════════════════════════════════════════════════════════════════
--
-- SCD2 Column Pattern (on every mutable table):
--   record_id       UUID PRIMARY KEY      - Surrogate key (unique per version)
--   {entity}_id     UUID NOT NULL         - Business key (stable across versions)
--   effective_from  TIMESTAMPTZ           - When this version became active
--   effective_to    TIMESTAMPTZ           - When this version was superseded
--   is_current      BOOLEAN               - true for latest version
--   is_deleted      BOOLEAN               - true if soft-deleted
--   version         INT                   - Sequential version number
--   created_by      VARCHAR(255)          - Who/what created this version
--   change_reason   VARCHAR(500)          - Why this version was created
--
-- Query patterns:
--   Current state:  WHERE is_current = true AND is_deleted = false
--   Point-in-time:  WHERE effective_from <= $ts AND effective_to > $ts
--   Full history:   WHERE entity_id = $id ORDER BY version
-- ════════════════════════════════════════════════════════════════════════════

-- ────────────────────────────────────────────────────────────────────────────
-- 1. TENANTS (Business Lines)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.tenants (
    -- Surrogate key (PK)
    record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    -- Business key (stable across versions)
    tenant_id               UUID NOT NULL,

    -- Business data
    tenant_name             VARCHAR(255) NOT NULL,
    short_name              VARCHAR(50),
    executive_team          JSONB DEFAULT '[]'::jsonb,       -- ["group@jll.com", "user@jll.com"]
    configurator_team       JSONB DEFAULT '[]'::jsonb,       -- ["config-group@jll.com"]
    requestor_email         VARCHAR(255),
    source_workspace_urls   JSONB DEFAULT '[]'::jsonb,       -- ["https://adb-123.azuredatabricks.net"]
    source_workspace_ids    JSONB DEFAULT '[]'::jsonb,       -- ["3328600036097005"] (auto-extracted from URLs)
    tenant_pack_id          UUID,                             -- Latest tenant pack that modified this tenant

    -- Soft delete flag
    is_deleted              BOOLEAN NOT NULL DEFAULT false,

    -- SCD2 columns
    effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current              BOOLEAN NOT NULL DEFAULT true,
    version                 INT NOT NULL DEFAULT 1,
    created_by              VARCHAR(255) NOT NULL,
    change_reason           VARCHAR(500) DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_tenants_current
    ON deltashare.tenants(tenant_id) WHERE is_current = true;
CREATE INDEX IF NOT EXISTS idx_tenants_active
    ON deltashare.tenants(tenant_id) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_tenants_name
    ON deltashare.tenants(tenant_name) WHERE is_current = true AND is_deleted = false;

-- ────────────────────────────────────────────────────────────────────────────
-- 2. TENANT REGIONS (Maps tenant + region -> workspace URL)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.tenant_regions (
    record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_region_id        UUID NOT NULL,
    tenant_id               UUID NOT NULL,
    region                  VARCHAR(10) NOT NULL,             -- AM, EMEA
    workspace_url           VARCHAR(500) NOT NULL,

    is_deleted              BOOLEAN NOT NULL DEFAULT false,
    effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current              BOOLEAN NOT NULL DEFAULT true,
    version                 INT NOT NULL DEFAULT 1,
    created_by              VARCHAR(255) NOT NULL,
    change_reason           VARCHAR(500) DEFAULT ''
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_tenant_regions_current
    ON deltashare.tenant_regions(tenant_id, region) WHERE is_current = true AND is_deleted = false;

-- ────────────────────────────────────────────────────────────────────────────
-- 2b. TENANT PACKS (Tracks tenant onboarding uploads — mirrors share_packs)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.tenant_packs (
    record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_pack_id          UUID NOT NULL,
    tenant_id               UUID,                             -- Linked after tenant creation
    requested_by            VARCHAR(255) NOT NULL,
    tenant_pack_status      VARCHAR(30) NOT NULL DEFAULT 'IN_PROGRESS',  -- IN_PROGRESS, COMPLETED, FAILED
    error_message           TEXT DEFAULT '',
    config                  JSONB NOT NULL,                   -- Full YAML content as JSON
    file_format             VARCHAR(10) DEFAULT 'yaml',
    original_filename       VARCHAR(500),
    regions_created         INT DEFAULT 0,
    projects_created        INT DEFAULT 0,
    projects_updated        INT DEFAULT 0,

    is_deleted              BOOLEAN NOT NULL DEFAULT false,
    effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current              BOOLEAN NOT NULL DEFAULT true,
    version                 INT NOT NULL DEFAULT 1,
    created_by              VARCHAR(255) NOT NULL,
    change_reason           VARCHAR(500) DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_tenant_packs_current
    ON deltashare.tenant_packs(tenant_pack_id) WHERE is_current = true;
CREATE INDEX IF NOT EXISTS idx_tenant_packs_tenant
    ON deltashare.tenant_packs(tenant_id) WHERE is_current = true;

-- ────────────────────────────────────────────────────────────────────────────
-- 3. PROJECTS
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.projects (
    record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id              UUID NOT NULL,
    project_name            VARCHAR(255) NOT NULL,
    tenant_id               UUID NOT NULL,
    approver                JSONB DEFAULT '[]'::jsonb,        -- ["approver@jll.com", "ad-group"]
    configurator            JSONB DEFAULT '[]'::jsonb,        -- ["config@jll.com"]
    description             TEXT DEFAULT '',
    client                  VARCHAR(255),
    requestor_email         VARCHAR(255),

    is_deleted              BOOLEAN NOT NULL DEFAULT false,
    effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current              BOOLEAN NOT NULL DEFAULT true,
    version                 INT NOT NULL DEFAULT 1,
    created_by              VARCHAR(255) NOT NULL,
    change_reason           VARCHAR(500) DEFAULT ''
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_projects_current
    ON deltashare.projects(tenant_id, project_name) WHERE is_current = true AND is_deleted = false;

-- ────────────────────────────────────────────────────────────────────────────
-- 4. USERS (Synced from Azure AD)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.users (
    record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id                 UUID NOT NULL,
    email                   VARCHAR(255) NOT NULL,
    display_name            VARCHAR(255),
    job_title               VARCHAR(255),
    department              VARCHAR(255),
    is_active               BOOLEAN DEFAULT true,
    ad_object_id            VARCHAR(255),                     -- Azure AD object ID
    source                  VARCHAR(50) DEFAULT 'azure_ad',

    is_deleted              BOOLEAN NOT NULL DEFAULT false,
    effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current              BOOLEAN NOT NULL DEFAULT true,
    version                 INT NOT NULL DEFAULT 1,
    created_by              VARCHAR(255) NOT NULL DEFAULT 'ad_sync',
    change_reason           VARCHAR(500) DEFAULT ''
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_users_email
    ON deltashare.users(email) WHERE is_current = true AND is_deleted = false;

-- ────────────────────────────────────────────────────────────────────────────
-- 5. AD GROUPS (Synced from Azure AD)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.ad_groups (
    record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    group_id                UUID NOT NULL,
    group_name              VARCHAR(255) NOT NULL,
    ad_object_id            VARCHAR(255),
    members                 JSONB DEFAULT '[]'::jsonb,        -- ["user1@jll.com", "user2@jll.com"]
    source                  VARCHAR(50) DEFAULT 'azure_ad',

    is_deleted              BOOLEAN NOT NULL DEFAULT false,
    effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current              BOOLEAN NOT NULL DEFAULT true,
    version                 INT NOT NULL DEFAULT 1,
    created_by              VARCHAR(255) NOT NULL DEFAULT 'ad_sync',
    change_reason           VARCHAR(500) DEFAULT ''
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_ad_groups_name
    ON deltashare.ad_groups(group_name) WHERE is_current = true AND is_deleted = false;

-- ────────────────────────────────────────────────────────────────────────────
-- 6. DATABRICKS OBJECTS (Synced from Databricks workspaces)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.databricks_objects (
    record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    object_id               UUID NOT NULL,
    workspace_url           VARCHAR(500) NOT NULL,
    full_name               VARCHAR(500) NOT NULL,            -- catalog.schema.table or catalog.schema
    object_type             VARCHAR(50) NOT NULL,             -- TABLE, VIEW, SCHEMA, CATALOG, NOTEBOOK, VOLUME
    catalog_name            VARCHAR(255),
    schema_name             VARCHAR(255),
    table_name              VARCHAR(255),
    owner                   VARCHAR(255),

    is_deleted              BOOLEAN NOT NULL DEFAULT false,
    effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current              BOOLEAN NOT NULL DEFAULT true,
    version                 INT NOT NULL DEFAULT 1,
    created_by              VARCHAR(255) NOT NULL DEFAULT 'dbrx_sync',
    change_reason           VARCHAR(500) DEFAULT ''
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_dbrx_objects_current
    ON deltashare.databricks_objects(workspace_url, full_name) WHERE is_current = true AND is_deleted = false;

-- ────────────────────────────────────────────────────────────────────────────
-- 7. SHARE PACKS (The config bundle)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.share_packs (
    record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    share_pack_id           UUID NOT NULL,
    share_pack_name         VARCHAR(255) NOT NULL,
    requested_by            VARCHAR(255) NOT NULL,
    strategy                VARCHAR(20) NOT NULL DEFAULT 'NEW',   -- NEW or UPDATE
    share_pack_status       VARCHAR(30) NOT NULL DEFAULT 'IN_PROGRESS',
    provisioning_status     TEXT DEFAULT '',
    error_message           TEXT DEFAULT '',
    config                  JSONB NOT NULL,                   -- Full YAML/Excel content as JSON
    file_format             VARCHAR(10) DEFAULT 'yaml',       -- yaml or xlsx
    original_filename       VARCHAR(500),
    tenant_id               UUID,
    project_id              UUID,
    request_source          VARCHAR(50) DEFAULT NULL,        -- Origin: share_pack, api, sync

    is_deleted              BOOLEAN NOT NULL DEFAULT false,
    effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current              BOOLEAN NOT NULL DEFAULT true,
    version                 INT NOT NULL DEFAULT 1,
    created_by              VARCHAR(255) NOT NULL,
    change_reason           VARCHAR(500) DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_share_packs_current
    ON deltashare.share_packs(share_pack_id) WHERE is_current = true;
CREATE INDEX IF NOT EXISTS idx_share_packs_active
    ON deltashare.share_packs(share_pack_id) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_share_packs_status
    ON deltashare.share_packs(share_pack_status) WHERE is_current = true;
CREATE INDEX IF NOT EXISTS idx_share_packs_tenant
    ON deltashare.share_packs(tenant_id) WHERE is_current = true;

-- ────────────────────────────────────────────────────────────────────────────
-- 8. REQUESTS (Tracks approval workflow)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.requests (
    record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    request_id              UUID NOT NULL,
    project_id              UUID NOT NULL,
    share_pack_id           UUID NOT NULL,
    requested_by            VARCHAR(255) NOT NULL,
    approved_by             VARCHAR(255),
    assigned_to             VARCHAR(255),
    service_now_ticket      VARCHAR(100),
    ado_ticket              VARCHAR(100),
    request_description     TEXT NOT NULL,
    status                  VARCHAR(30) NOT NULL DEFAULT 'IN_PROGRESS',
    request_type            VARCHAR(20) NOT NULL DEFAULT 'NEW',
    approver_status         VARCHAR(30) DEFAULT 'approved',   -- approved|declined|request_more_info
    assigned_datetime       TIMESTAMPTZ,
    approved_datetime       TIMESTAMPTZ,

    is_deleted              BOOLEAN NOT NULL DEFAULT false,
    effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current              BOOLEAN NOT NULL DEFAULT true,
    version                 INT NOT NULL DEFAULT 1,
    created_by              VARCHAR(255) NOT NULL,
    change_reason           VARCHAR(500) DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_requests_current
    ON deltashare.requests(request_id) WHERE is_current = true;
CREATE INDEX IF NOT EXISTS idx_requests_project
    ON deltashare.requests(project_id) WHERE is_current = true;

-- ────────────────────────────────────────────────────────────────────────────
-- 9. RECIPIENTS (Provisioned recipients)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.recipients (
    record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    recipient_id            UUID NOT NULL,
    share_pack_id           UUID,                            -- NULL for API-created recipients
    recipient_name          VARCHAR(255) NOT NULL,
    recipient_contact_email VARCHAR(255),                     -- Contact person email
    recipient_type          VARCHAR(10) NOT NULL,             -- D2D or D2O
    recipient_databricks_org VARCHAR(500),                    -- Databricks org/metastore ID
    recipient_databricks_id VARCHAR(255),                     -- Set after provisioning (via regular UPDATE)
    description             TEXT,
    client_ip_addresses     JSONB DEFAULT '[]'::jsonb,
    token_expiry_days       INT,
    token_rotation          BOOLEAN DEFAULT false,
    token_expires_on        TIMESTAMPTZ,                     -- Absolute token expiration (carried forward until rotation)
    request_source          VARCHAR(50) DEFAULT NULL,        -- Origin: share_pack, api, sync

    is_deleted              BOOLEAN NOT NULL DEFAULT false,
    effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current              BOOLEAN NOT NULL DEFAULT true,
    version                 INT NOT NULL DEFAULT 1,
    created_by              VARCHAR(255) NOT NULL,
    change_reason           VARCHAR(500) DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_recipients_current
    ON deltashare.recipients(recipient_id) WHERE is_current = true;
CREATE INDEX IF NOT EXISTS idx_recipients_active
    ON deltashare.recipients(recipient_id) WHERE is_current = true AND is_deleted = false;
CREATE UNIQUE INDEX IF NOT EXISTS idx_recipients_name
    ON deltashare.recipients(recipient_name) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_recipients_share_pack
    ON deltashare.recipients(share_pack_id) WHERE is_current = true AND share_pack_id IS NOT NULL;

-- ────────────────────────────────────────────────────────────────────────────
-- 9b. RECIPIENT ACTIVATION TOKENS (D2O token lifecycle tracking)
-- ────────────────────────────────────────────────────────────────────────────
-- Tracks the full token lifecycle for D2O (open sharing) recipients.
-- Versioned via SCD2 so that every token rotation, expiry change, or sync
-- from Databricks is preserved as a separate historical version.
-- The sync job (Celery) updates token_expiry_in_databricks daily.
CREATE TABLE IF NOT EXISTS deltashare.recipient_activation_tokens (
    record_id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    activation_token_id         UUID NOT NULL,

    -- FK to recipients (logical, not enforced — SCD2 tables use business keys)
    recipient_id                UUID NOT NULL,
    recipient_name              VARCHAR(255) NOT NULL,

    -- Token details captured from Databricks RecipientTokenInfo
    activation_url              TEXT,
    token_generated_at          TIMESTAMPTZ,
    token_expiry_in_days        INT,                                -- From YAML config
    token_expiry_in_databricks  TIMESTAMPTZ,                        -- From Databricks (synced daily)
    old_token_expires_at        TIMESTAMPTZ DEFAULT NULL,            -- When the previous token expires after rotation
    token_status                VARCHAR(30) DEFAULT 'ACTIVE',       -- ACTIVE, EXPIRED, ROTATED, REVOKED

    -- Databricks metadata
    databricks_token_id         VARCHAR(255),                       -- RecipientTokenInfo.id
    activated                   BOOLEAN DEFAULT false,              -- Has recipient downloaded creds?

    -- Provenance
    request_source              VARCHAR(50) DEFAULT NULL,           -- share_pack, api, sync

    -- Email tracking
    email_sent                  BOOLEAN DEFAULT false,              -- Activation URL emailed to configurators
    emailed_at                  TIMESTAMPTZ,                        -- When email was sent

    -- SCD2 columns
    is_deleted                  BOOLEAN NOT NULL DEFAULT false,
    effective_from              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to                TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current                  BOOLEAN NOT NULL DEFAULT true,
    version                     INT NOT NULL DEFAULT 1,
    created_by                  VARCHAR(255) NOT NULL,
    change_reason               VARCHAR(500) DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_activation_tokens_current
    ON deltashare.recipient_activation_tokens(activation_token_id) WHERE is_current = true;
CREATE INDEX IF NOT EXISTS idx_activation_tokens_active
    ON deltashare.recipient_activation_tokens(activation_token_id) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_activation_tokens_recipient
    ON deltashare.recipient_activation_tokens(recipient_id) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_activation_tokens_recipient_name
    ON deltashare.recipient_activation_tokens(recipient_name) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_activation_tokens_status
    ON deltashare.recipient_activation_tokens(token_status) WHERE is_current = true AND is_deleted = false;

-- ────────────────────────────────────────────────────────────────────────────
-- 10. SHARES (Provisioned shares)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.shares (
    record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    share_id                UUID NOT NULL,
    share_pack_id           UUID,                            -- NULL for API-created shares
    share_name              VARCHAR(255) NOT NULL,
    databricks_share_id     VARCHAR(255),                     -- Set after provisioning (via regular UPDATE)
    description             TEXT DEFAULT '',                      -- Share description/comment
    share_assets            JSONB NOT NULL DEFAULT '[]'::jsonb,  -- List of asset strings from YAML
    recipients              JSONB NOT NULL DEFAULT '[]'::jsonb,  -- List of recipient names

    -- Delta Share target config
    ext_catalog_name        VARCHAR(255),
    ext_schema_name         VARCHAR(255),
    prefix_assetname        VARCHAR(100),
    share_tags              JSONB DEFAULT '[]'::jsonb,
    request_source          VARCHAR(50) DEFAULT NULL,        -- Origin: share_pack, api, sync

    is_deleted              BOOLEAN NOT NULL DEFAULT false,
    effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current              BOOLEAN NOT NULL DEFAULT true,
    version                 INT NOT NULL DEFAULT 1,
    created_by              VARCHAR(255) NOT NULL,
    change_reason           VARCHAR(500) DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_shares_current
    ON deltashare.shares(share_id) WHERE is_current = true;
CREATE INDEX IF NOT EXISTS idx_shares_active
    ON deltashare.shares(share_id) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_shares_databricks_id
    ON deltashare.shares(databricks_share_id) WHERE is_current = true AND is_deleted = false;

-- ────────────────────────────────────────────────────────────────────────────
-- 11. PIPELINES (Provisioned pipelines - one row per asset schedule)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.pipelines (
    record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    pipeline_id             UUID NOT NULL,
    share_pack_id           UUID,                            -- NULL for API-created pipelines
    share_id                UUID,                            -- NULL for API-created pipelines
    pipeline_name           VARCHAR(255) NOT NULL,            -- Databricks pipeline name
    databricks_pipeline_id  VARCHAR(255),                     -- DLT pipeline ID (set via regular UPDATE)
    databricks_job_id       VARCHAR(255),                     -- Job ID for schedule (set via regular UPDATE)
    source_table            VARCHAR(500) NOT NULL,            -- Fully qualified source (catalog.schema.table)
    target_table            VARCHAR(500) NOT NULL,            -- Fully qualified target (catalog.schema.table)
    scd_type                VARCHAR(20) DEFAULT '2',          -- 1, 2, or full_refresh
    key_columns             VARCHAR(500),                     -- Comma-separated, required for SCD2
    schedule_type           VARCHAR(20) NOT NULL,             -- CRON | CONTINUOUS | PAUSED | DELETED | NO_SCHEDULE
    cron_expression         VARCHAR(100),
    cron_timezone           VARCHAR(100) DEFAULT 'UTC',
    notification_list       JSONB DEFAULT '{}'::jsonb,        -- {"on_start": [...], "on_success": [...], "on_failure": [...]}
    tags                    JSONB DEFAULT '{}'::jsonb,
    serverless              BOOLEAN DEFAULT false,
    cluster_config          JSONB DEFAULT NULL,               -- Cluster configuration (NULL for serverless)
    pre_continuous_serverless BOOLEAN DEFAULT NULL,           -- Snapshot before API continuous=true; NULL = none
    pre_continuous_cluster_config JSONB DEFAULT NULL,       -- Cluster snapshot when pre_continuous_serverless=false
    request_source          VARCHAR(50) DEFAULT NULL,        -- Origin: share_pack, api, sync

    is_deleted              BOOLEAN NOT NULL DEFAULT false,
    effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current              BOOLEAN NOT NULL DEFAULT true,
    version                 INT NOT NULL DEFAULT 1,
    created_by              VARCHAR(255) NOT NULL,
    change_reason           VARCHAR(500) DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_pipelines_current
    ON deltashare.pipelines(pipeline_id) WHERE is_current = true;
CREATE INDEX IF NOT EXISTS idx_pipelines_active
    ON deltashare.pipelines(pipeline_id) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_pipelines_share
    ON deltashare.pipelines(share_id) WHERE is_current = true;
CREATE INDEX IF NOT EXISTS idx_pipelines_databricks_pipeline_id
    ON deltashare.pipelines(databricks_pipeline_id) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_pipelines_databricks_job_id
    ON deltashare.pipelines(databricks_job_id) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_pipelines_target_table
    ON deltashare.pipelines(target_table) WHERE is_current = true AND is_deleted = false;

-- ────────────────────────────────────────────────────────────────────────────
-- 11b. JOBS (Provisioned Databricks jobs - merge incremental / full refresh)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.jobs (
    -- Surrogate key (PK)
    record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    -- Business key (stable across SCD2 versions)
    job_id                  UUID NOT NULL,

    -- Provenance / lineage
    share_pack_id           UUID,                             -- Which share pack created/modified this job
    share_id                UUID,                             -- Which share this job serves
    request_source          VARCHAR(50) DEFAULT NULL,          -- Origin: share_pack, api, sync

    -- Databricks identity
    job_name                VARCHAR(255) NOT NULL,             -- Full job name in Databricks
    databricks_job_id       VARCHAR(255),                      -- Set after creation in Databricks

    -- Source → Target mapping (compliance: tracks what data flows where)
    source_asset            VARCHAR(500) NOT NULL,             -- 3-tier source (catalog.schema.table)
    target_asset            VARCHAR(500) NOT NULL,             -- 3-tier target (ext_cat.ext_sch.target_table)
    source_schema           VARCHAR(500),                      -- 2-tier schema origin (NULL if 3-tier direct)

    -- Job configuration
    job_type                VARCHAR(30) NOT NULL,              -- MERGE_INCREMENTAL | FULL_REFRESH
    load_strategy           VARCHAR(20) NOT NULL,              -- scd1 | scd2 | full_refresh
    key_columns             VARCHAR(500),                      -- Comma-separated (NULL for full_refresh)
    watermark_column        VARCHAR(255),                      -- sequence_by column (NULL for full_refresh)

    -- Schedule
    schedule_type           VARCHAR(20),                       -- CRON | PAUSED | NO_SCHEDULE | NULL legacy
    cron_expression         VARCHAR(100),
    cron_timezone           VARCHAR(100) DEFAULT 'UTC',

    -- Notifications & tags
    notification_list       JSONB DEFAULT '{}'::jsonb,         -- {on_start: [...], on_success: [...], on_failure: [...]}
    tags                    JSONB DEFAULT '{}'::jsonb,          -- {key: value} pairs

    -- Compute
    serverless              BOOLEAN DEFAULT true,
    cluster_config          JSONB DEFAULT NULL,                -- Cluster config when serverless=false

    -- Job lifecycle tracking (compliance)
    initial_run_status      VARCHAR(30),                       -- COMPLETED | FAILED | PENDING
    initial_run_at          TIMESTAMPTZ,                       -- When first run was triggered
    initial_run_error       TEXT,                              -- Error message if initial run failed

    -- Upgrade tracking (compliance)
    previous_job_name       VARCHAR(255),                      -- Set when job was upgraded from another
    previous_databricks_job_id VARCHAR(255),                   -- Old Databricks job ID before upgrade
    previous_load_strategy  VARCHAR(20),                       -- What the job was BEFORE upgrade
    upgrade_reason          TEXT,                              -- e.g., "Upgraded from FULL_REFRESH to SCD2"

    -- Soft delete flag
    is_deleted              BOOLEAN NOT NULL DEFAULT false,

    -- SCD Type 2 columns (full version history)
    effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current              BOOLEAN NOT NULL DEFAULT true,
    version                 INT NOT NULL DEFAULT 1,
    created_by              VARCHAR(255) NOT NULL,
    change_reason           VARCHAR(500) DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_jobs_current
    ON deltashare.jobs(job_id) WHERE is_current = true;
CREATE INDEX IF NOT EXISTS idx_jobs_active
    ON deltashare.jobs(job_id) WHERE is_current = true AND is_deleted = false;
CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_share_name
    ON deltashare.jobs(share_id, job_name) WHERE is_current = true AND is_deleted = false AND share_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_jobs_name
    ON deltashare.jobs(job_name) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_jobs_databricks_job_id
    ON deltashare.jobs(databricks_job_id) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_jobs_source_asset
    ON deltashare.jobs(source_asset) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_jobs_source_schema
    ON deltashare.jobs(source_schema) WHERE is_current = true AND is_deleted = false AND source_schema IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_jobs_target_asset
    ON deltashare.jobs(target_asset) WHERE is_current = true AND is_deleted = false;
CREATE INDEX IF NOT EXISTS idx_jobs_share_pack
    ON deltashare.jobs(share_pack_id) WHERE is_current = true AND share_pack_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_jobs_share
    ON deltashare.jobs(share_id) WHERE is_current = true;

-- ════════════════════════════════════════════════════════════════════════════
-- APPEND-ONLY TABLES (Immutable event logs)
-- ════════════════════════════════════════════════════════════════════════════

-- ────────────────────────────────────────────────────────────────────────────
-- 12. JOB METRICS (Pipeline execution metrics)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.job_metrics (
    metrics_id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    pipeline_id             UUID,                             -- FK to deltashare.pipelines.pipeline_id
    databricks_pipeline_id  VARCHAR(255) NOT NULL,
    pipeline_name           VARCHAR(255) NOT NULL,
    start_time              TIMESTAMPTZ,
    end_time                TIMESTAMPTZ,
    duration_seconds        DOUBLE PRECISION,
    status                  VARCHAR(50) NOT NULL,
    run_id                  VARCHAR(255),
    error_message           TEXT,
    collected_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_metrics_pipeline ON deltashare.job_metrics(databricks_pipeline_id);
CREATE INDEX IF NOT EXISTS idx_metrics_time ON deltashare.job_metrics(collected_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_metrics_run_id ON deltashare.job_metrics(run_id);

-- ────────────────────────────────────────────────────────────────────────────
-- 13. PROJECT COSTS (Azure and Databricks cost tracking)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.project_costs (
    cost_id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id              UUID NOT NULL,
    tenant_id               UUID NOT NULL,
    period_start            DATE NOT NULL,
    period_end              DATE NOT NULL,
    period_type             VARCHAR(20) NOT NULL DEFAULT 'weekly',  -- weekly or monthly
    databricks_cost         DOUBLE PRECISION DEFAULT 0,
    azure_cost              DOUBLE PRECISION DEFAULT 0,
    network_cost            DOUBLE PRECISION DEFAULT 0,
    io_cost                 DOUBLE PRECISION DEFAULT 0,
    total_cost              DOUBLE PRECISION GENERATED ALWAYS AS
                            (databricks_cost + azure_cost + network_cost + io_cost) STORED,
    currency                VARCHAR(10) DEFAULT 'USD',
    collected_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_costs_project ON deltashare.project_costs(project_id);
CREATE INDEX IF NOT EXISTS idx_costs_period ON deltashare.project_costs(period_start, period_end);

-- ────────────────────────────────────────────────────────────────────────────
-- 14. SYNC JOBS (Tracks every sync execution)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.sync_jobs (
    sync_job_id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sync_type               VARCHAR(50) NOT NULL,             -- AD_USERS, AD_GROUPS, DATABRICKS_OBJECTS, JOB_METRICS, PROJECT_COSTS
    workspace_url           VARCHAR(500),                     -- Null for AD syncs
    status                  VARCHAR(20) NOT NULL DEFAULT 'RUNNING',  -- RUNNING, COMPLETED, FAILED, INTERRUPTED
    started_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at            TIMESTAMPTZ,
    records_processed       INT DEFAULT 0,
    records_created         INT DEFAULT 0,
    records_updated         INT DEFAULT 0,
    records_failed          INT DEFAULT 0,
    error_message           TEXT DEFAULT '',
    details                 JSONB DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_sync_type_time ON deltashare.sync_jobs(sync_type, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_sync_status ON deltashare.sync_jobs(status) WHERE status IN ('FAILED', 'INTERRUPTED');

-- ────────────────────────────────────────────────────────────────────────────
-- 15. NOTIFICATIONS (Outbound email notifications)
-- ────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS deltashare.notifications (
    notification_id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    notification_type       VARCHAR(50) NOT NULL,             -- PROVISION_SUCCESS, PROVISION_FAILURE, SYNC_FAILURE, etc.
    recipient_email         VARCHAR(255) NOT NULL,
    subject                 VARCHAR(500) NOT NULL,
    body                    TEXT NOT NULL,
    related_entity_type     VARCHAR(50),                      -- share_pack, sync_job, pipeline, etc.
    related_entity_id       UUID,
    status                  VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    sent_at                 TIMESTAMPTZ,
    error_message           TEXT,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_notif_status ON deltashare.notifications(status);

-- ════════════════════════════════════════════════════════════════════════════
-- PERFORMANCE INDEXES (Read/Write Optimization)
-- ════════════════════════════════════════════════════════════════════════════
--
-- SCD2 WRITE optimization: expire_and_insert pattern always queries
--   WHERE {entity}_id = $1 AND is_current = true
-- All entity_id indexes above use partial indexes on is_current = true
-- which covers this pattern.
--
-- Additional indexes for frequent query patterns not covered above:
-- ════════════════════════════════════════════════════════════════════════════

-- TENANT REGIONS: lookup by tenant_id (list regions for a tenant)
CREATE INDEX IF NOT EXISTS idx_tenant_regions_tenant
    ON deltashare.tenant_regions(tenant_id) WHERE is_current = true AND is_deleted = false;

-- TENANT PACKS: status-based queries (find IN_PROGRESS/FAILED packs)
CREATE INDEX IF NOT EXISTS idx_tenant_packs_status
    ON deltashare.tenant_packs(tenant_pack_status) WHERE is_current = true;

-- PROJECTS: lookup by tenant_id (list projects for a tenant)
CREATE INDEX IF NOT EXISTS idx_projects_tenant
    ON deltashare.projects(tenant_id) WHERE is_current = true AND is_deleted = false;

-- REQUESTS: lookup by share_pack_id (get request for a share pack)
CREATE INDEX IF NOT EXISTS idx_requests_share_pack
    ON deltashare.requests(share_pack_id) WHERE is_current = true AND is_deleted = false;

-- SHARES: lookup by share_name (most frequent query pattern)
CREATE INDEX IF NOT EXISTS idx_shares_name
    ON deltashare.shares(share_name) WHERE is_current = true AND is_deleted = false;
-- SHARES: lookup by share_pack_id (list shares for a share pack)
CREATE INDEX IF NOT EXISTS idx_shares_share_pack
    ON deltashare.shares(share_pack_id) WHERE is_current = true AND share_pack_id IS NOT NULL;

-- PIPELINES: lookup by pipeline_name (frequent in ensure_pipelines)
CREATE INDEX IF NOT EXISTS idx_pipelines_name
    ON deltashare.pipelines(pipeline_name) WHERE is_current = true AND is_deleted = false;
-- PIPELINES: lookup by source_table (auto_resolve_pipelines_for_assets)
CREATE INDEX IF NOT EXISTS idx_pipelines_source_table
    ON deltashare.pipelines(source_table) WHERE is_current = true AND is_deleted = false;
-- PIPELINES: lookup by share_pack_id
CREATE INDEX IF NOT EXISTS idx_pipelines_share_pack
    ON deltashare.pipelines(share_pack_id) WHERE is_current = true AND share_pack_id IS NOT NULL;
-- PIPELINES: composite for cross-share sync (databricks_pipeline_id + is_current)
CREATE INDEX IF NOT EXISTS idx_pipelines_dbrx_pid_current
    ON deltashare.pipelines(databricks_pipeline_id) WHERE is_current = true;

-- RECIPIENTS: lookup by recipient_type (D2D vs D2O filtering)
CREATE INDEX IF NOT EXISTS idx_recipients_type
    ON deltashare.recipients(recipient_type) WHERE is_current = true AND is_deleted = false;

-- ACTIVATION TOKENS: lookup by recipient_name + status (token lifecycle queries)
CREATE INDEX IF NOT EXISTS idx_activation_tokens_name_status
    ON deltashare.recipient_activation_tokens(recipient_name, token_status) WHERE is_current = true;

-- NOTIFICATIONS: lookup by related_entity (find emails for a share_pack/tenant_pack)
CREATE INDEX IF NOT EXISTS idx_notif_entity
    ON deltashare.notifications(related_entity_type, related_entity_id);
-- NOTIFICATIONS: pending emails (for retry/monitoring)
CREATE INDEX IF NOT EXISTS idx_notif_pending
    ON deltashare.notifications(status) WHERE status = 'PENDING';

-- JOB METRICS: lookup by pipeline_name (dashboard queries)
CREATE INDEX IF NOT EXISTS idx_metrics_name
    ON deltashare.job_metrics(pipeline_name);
-- JOB METRICS: status filtering (find failures)
CREATE INDEX IF NOT EXISTS idx_metrics_status
    ON deltashare.job_metrics(status) WHERE status IN ('FAILED', 'ERROR');

-- PROJECT COSTS: lookup by tenant_id (cost aggregation)
CREATE INDEX IF NOT EXISTS idx_costs_tenant
    ON deltashare.project_costs(tenant_id);

-- ════════════════════════════════════════════════════════════════════════════
-- END OF SCHEMA
-- ════════════════════════════════════════════════════════════════════════════
