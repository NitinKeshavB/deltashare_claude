"""Database migrations for workflow domain.

This module handles schema initialization by executing the schema.sql file.
All DDL is stored in schema.sql for maintainability.

Migration order (critical for stale databases):
1. CREATE SCHEMA IF NOT EXISTS deltashare  (safety for fresh DBs)
2. Incremental migrations  (renames, column adds, table creates)
3. schema.sql per-statement  (creates remaining tables + indexes)
"""

import re
from pathlib import Path

import asyncpg
from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)


def _split_sql_statements(sql: str) -> list[str]:
    """Split a SQL script into individual executable statements.

    Splits on semicolons, strips comments and whitespace.
    Safe for schema.sql which contains only CREATE statements.
    """
    # Remove single-line comments
    sql = re.sub(r"--[^\n]*", "", sql)
    statements = []
    for stmt in sql.split(";"):
        stmt = stmt.strip()
        if stmt:
            statements.append(stmt)
    return statements


async def run_migrations(pool: asyncpg.Pool) -> None:
    """Run database migrations to create schema and tables.

    Execution order:
    1. Ensure deltashare schema exists
    2. Run incremental migrations (renames, column adds) — fixes stale column names
    3. Execute schema.sql per-statement (creates missing tables + indexes)

    All SQL uses IF NOT EXISTS / IF EXISTS, so it's safe to run multiple times.

    Parameters
    ----------
    pool : asyncpg.Pool
        Database connection pool

    Raises
    ------
    FileNotFoundError
        If schema.sql file not found
    """
    # Get path to schema.sql (same directory as this file)
    schema_path = Path(__file__).parent / "schema.sql"

    if not schema_path.exists():
        raise FileNotFoundError(
            f"Schema file not found: {schema_path}\n"
            "Expected location: api_layer/src/dbrx_api/workflow/db/schema.sql"
        )

    # Read schema SQL
    schema_sql = schema_path.read_text(encoding="utf-8")
    logger.info(f"Loaded schema from {schema_path}")

    # Execute migrations
    async with pool.acquire() as conn:
        # Step 1: Ensure schema exists (safety for fresh DBs)
        await conn.execute("CREATE SCHEMA IF NOT EXISTS deltashare")

        # Step 2: Run incremental migrations FIRST — renames stale columns,
        # adds missing columns, creates tables that predate schema.sql.
        # This must run before schema.sql because schema.sql references
        # new column names (e.g. tenant_name) that only exist after renames.
        await _run_incremental_migrations_impl(conn)

        # Step 3: Execute schema.sql per-statement (creates remaining tables + indexes)
        # Per-statement execution so one failure doesn't block everything.
        stmts = _split_sql_statements(schema_sql)
        applied = 0
        failed = 0
        for stmt in stmts:
            try:
                await conn.execute(stmt)
                applied += 1
            except Exception as e:
                failed += 1
                logger.warning("Schema statement skipped (non-blocking): {} — {}", stmt[:100], str(e))

        if failed:
            logger.warning(
                "Schema execution: {} applied, {} skipped (will be retried by auto_migrate)",
                applied,
                failed,
            )
        else:
            logger.info("Schema execution: all {} statements applied successfully", applied)


async def run_incremental_migrations(pool: asyncpg.Pool) -> None:
    """Run only incremental migrations (add columns, alter nullability).

    Safe to call on every startup. Use when schema/tables already exist so that
    existing DBs get new columns (e.g. request_source) without re-running full schema.
    """
    async with pool.acquire() as conn:
        await _run_incremental_migrations_impl(conn)


async def _run_incremental_migrations_impl(conn: asyncpg.Connection) -> None:
    """Shared implementation: add request_source, allow NULL FKs for API-created rows."""
    # Always-on idempotent columns (must run even when fast-path skips legacy block below).
    # Includes pipelines.pre_continuous_* (continuous API compute snapshot); not gated on jobs.cluster_config.
    for stmt in (
        """
        ALTER TABLE deltashare.pipelines
        ADD COLUMN IF NOT EXISTS pre_continuous_serverless BOOLEAN DEFAULT NULL
        """,
        """
        ALTER TABLE deltashare.pipelines
        ADD COLUMN IF NOT EXISTS pre_continuous_cluster_config JSONB DEFAULT NULL
        """,
    ):
        try:
            await conn.execute(stmt)
        except Exception as pc_err:
            logger.warning("pipelines pre_continuous columns (may already exist): {}", pc_err)

    # ── Fast-path: skip if DB is already up-to-date ──────────────────────
    # Note: pipelines.pre_continuous_* columns are applied in the always-on block above, not here.
    # Check for a marker column from the latest migration batch. If it exists,
    # all earlier migrations have already run — skip the entire block.
    # Update this check when adding new migrations.
    try:
        _up_to_date = await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'deltashare' AND table_name = 'jobs'
                AND column_name = 'cluster_config'
            )
            """
        )
        if _up_to_date:
            # Also verify JSONB backfill (quick check, no row scan)
            _has_backfill_work = await conn.fetchval(
                """
                SELECT EXISTS (
                    SELECT 1 FROM deltashare.jobs
                    WHERE tags IS NOT NULL AND jsonb_typeof(tags) = 'string'
                    LIMIT 1
                )
                """
            )
            if not _has_backfill_work:
                logger.debug("Incremental migrations: DB is up-to-date, skipping")
                return
    except Exception:
        pass  # Table may not exist yet — fall through to full migrations

    # Incremental: add request_source to SCD2 tables (existing DBs)
    for table in ("share_packs", "recipients", "shares", "pipelines"):
        try:
            await conn.execute(
                f"""
                ALTER TABLE deltashare.{table}
                ADD COLUMN IF NOT EXISTS request_source VARCHAR(50) DEFAULT NULL
                """
            )
            # Suppress verbose output - column additions are routine
        except Exception as col_err:
            logger.warning(f"Column request_source on {table} (may already exist): {col_err}")

    # Temporary deployment marker (remove in next deployment)
    try:
        await conn.execute(
            """
            ALTER TABLE deltashare.users
            ADD COLUMN IF NOT EXISTS deployment_marker VARCHAR(50) DEFAULT 'v2026_02_16'
            """
        )
        # Suppress verbose output - marker is routine
    except Exception as marker_err:
        logger.warning(f"deployment_marker on users (may already exist): {marker_err}")

    # Add description column to shares table (existing DBs)
    try:
        await conn.execute(
            """
            ALTER TABLE deltashare.shares
            ADD COLUMN IF NOT EXISTS description TEXT DEFAULT ''
            """
        )
        # Suppress verbose output - column addition is routine
    except Exception as desc_err:
        logger.warning(f"Column description on shares (may already exist): {desc_err}")

    # Add target_table index for pipeline uniqueness validation (existing DBs)
    try:
        await conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_pipelines_target_table
                ON deltashare.pipelines(target_table) WHERE is_current = true AND is_deleted = false
            """
        )
    except Exception as idx_err:
        logger.warning(f"idx_pipelines_target_table (may already exist): {idx_err}")

    # Add token_expires_on column to recipients table (existing DBs)
    try:
        await conn.execute(
            """
            ALTER TABLE deltashare.recipients
            ADD COLUMN IF NOT EXISTS token_expires_on TIMESTAMPTZ
            """
        )
    except Exception as tok_err:
        logger.warning(f"Column token_expires_on on recipients (may already exist): {tok_err}")

    # Create recipient_activation_tokens table if not exists (existing DBs)
    try:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS deltashare.recipient_activation_tokens (
                record_id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                activation_token_id         UUID NOT NULL,
                recipient_id                UUID NOT NULL,
                recipient_name              VARCHAR(255) NOT NULL,
                activation_url              TEXT,
                token_generated_at          TIMESTAMPTZ,
                token_expiry_in_days        INT,
                token_expiry_in_databricks  TIMESTAMPTZ,
                token_status                VARCHAR(30) DEFAULT 'ACTIVE',
                databricks_token_id         VARCHAR(255),
                activated                   BOOLEAN DEFAULT false,
                request_source              VARCHAR(50) DEFAULT NULL,
                is_deleted                  BOOLEAN NOT NULL DEFAULT false,
                effective_from              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                effective_to                TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
                is_current                  BOOLEAN NOT NULL DEFAULT true,
                version                     INT NOT NULL DEFAULT 1,
                created_by                  VARCHAR(255) NOT NULL,
                change_reason               VARCHAR(500) DEFAULT ''
            )
            """
        )
        # Create indexes
        for idx_sql in (
            """CREATE INDEX IF NOT EXISTS idx_activation_tokens_current
               ON deltashare.recipient_activation_tokens(activation_token_id)
               WHERE is_current = true""",
            """CREATE INDEX IF NOT EXISTS idx_activation_tokens_active
               ON deltashare.recipient_activation_tokens(activation_token_id)
               WHERE is_current = true AND is_deleted = false""",
            """CREATE INDEX IF NOT EXISTS idx_activation_tokens_recipient
               ON deltashare.recipient_activation_tokens(recipient_id)
               WHERE is_current = true AND is_deleted = false""",
            """CREATE INDEX IF NOT EXISTS idx_activation_tokens_recipient_name
               ON deltashare.recipient_activation_tokens(recipient_name)
               WHERE is_current = true AND is_deleted = false""",
            """CREATE INDEX IF NOT EXISTS idx_activation_tokens_status
               ON deltashare.recipient_activation_tokens(token_status)
               WHERE is_current = true AND is_deleted = false""",
        ):
            await conn.execute(idx_sql)
    except Exception as rat_err:
        logger.warning(f"recipient_activation_tokens table (may already exist): {rat_err}")

    # Add old_token_expires_at column to recipient_activation_tokens (existing DBs)
    try:
        await conn.execute(
            """
            ALTER TABLE deltashare.recipient_activation_tokens
            ADD COLUMN IF NOT EXISTS old_token_expires_at TIMESTAMPTZ DEFAULT NULL
            """
        )
    except Exception as otea_err:
        logger.warning(f"Column old_token_expires_at on recipient_activation_tokens (may already exist): {otea_err}")

    # Add email tracking columns to recipient_activation_tokens
    for col_sql in (
        "ADD COLUMN IF NOT EXISTS email_sent BOOLEAN DEFAULT false",
        "ADD COLUMN IF NOT EXISTS emailed_at TIMESTAMPTZ",
    ):
        try:
            await conn.execute(f"ALTER TABLE deltashare.recipient_activation_tokens {col_sql}")
        except Exception:
            pass

    # NOTE: Legacy old_token columns (old_token_grace_seconds,
    # token_old_expiry_seconds, token_old_expiry_date) are no longer written by the
    # application.  Previous migrations may have added them to existing databases;
    # they are harmless dead columns and will be dropped in a future cleanup release.

    # Add cluster_config column to pipelines table (existing DBs)
    try:
        await conn.execute(
            """
            ALTER TABLE deltashare.pipelines
            ADD COLUMN IF NOT EXISTS cluster_config JSONB DEFAULT NULL
            """
        )
    except Exception as cc_err:
        logger.warning(f"Column cluster_config on pipelines (may already exist): {cc_err}")

    # Drop obsolete columns from pipelines (replaced by 3-tier target_table)
    for obsolete_col in ("name_prefix", "asset_name"):
        try:
            await conn.execute(
                f"""
                ALTER TABLE deltashare.pipelines
                DROP COLUMN IF EXISTS {obsolete_col}
                """
            )
        except Exception as drop_err:
            logger.warning(f"Drop pipelines.{obsolete_col} (may already be gone): {drop_err}")

    # Rename business_line_name → tenant_name in tenants table
    try:
        # Check if old column exists before renaming (idempotent)
        col_exists = await conn.fetchval(
            """
            SELECT EXISTS(
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'deltashare' AND table_name = 'tenants'
                AND column_name = 'business_line_name'
            )
            """
        )
        if col_exists:
            await conn.execute("ALTER TABLE deltashare.tenants RENAME COLUMN business_line_name TO tenant_name")
            logger.info("Renamed tenants.business_line_name → tenant_name")
    except Exception as rename_err:
        logger.warning(f"Rename business_line_name → tenant_name (may already be done): {rename_err}")

    # Rename configurator_ad_group → configurator_team in tenants
    try:
        col_exists = await conn.fetchval(
            """
            SELECT EXISTS(
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'deltashare' AND table_name = 'tenants'
                AND column_name = 'configurator_ad_group'
            )
            """
        )
        if col_exists:
            await conn.execute(
                "ALTER TABLE deltashare.tenants RENAME COLUMN configurator_ad_group TO configurator_team"
            )
            logger.info("Renamed tenants.configurator_ad_group → configurator_team")
    except Exception as cag_err:
        logger.warning(f"Rename configurator_ad_group → configurator_team (may already be done): {cag_err}")

    # Rename contact_email → requestor_email in tenants (and drop owner)
    try:
        col_exists = await conn.fetchval(
            """
            SELECT EXISTS(
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'deltashare' AND table_name = 'tenants'
                AND column_name = 'contact_email'
            )
            """
        )
        if col_exists:
            await conn.execute("ALTER TABLE deltashare.tenants RENAME COLUMN contact_email TO requestor_email")
            logger.info("Renamed tenants.contact_email → requestor_email")
    except Exception as ce_err:
        logger.warning(f"Rename contact_email → requestor_email (may already be done): {ce_err}")

    try:
        await conn.execute("ALTER TABLE deltashare.tenants DROP COLUMN IF EXISTS owner")
    except Exception as own_err:
        logger.warning(f"Drop tenants.owner (may already be gone): {own_err}")

    # Add tenant_pack_id to tenants table
    try:
        await conn.execute(
            """
            ALTER TABLE deltashare.tenants
            ADD COLUMN IF NOT EXISTS tenant_pack_id UUID
            """
        )
    except Exception as tpid_err:
        logger.warning(f"Column tenant_pack_id on tenants (may already exist): {tpid_err}")

    # Create tenant_packs table if not exists
    try:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS deltashare.tenant_packs (
                record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                tenant_pack_id          UUID NOT NULL,
                tenant_id               UUID,
                requested_by            VARCHAR(255) NOT NULL,
                tenant_pack_status      VARCHAR(30) NOT NULL DEFAULT 'IN_PROGRESS',
                error_message           TEXT DEFAULT '',
                config                  JSONB NOT NULL,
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
            )
            """
        )
        await conn.execute(
            """CREATE INDEX IF NOT EXISTS idx_tenant_packs_current
               ON deltashare.tenant_packs(tenant_pack_id) WHERE is_current = true"""
        )
        await conn.execute(
            """CREATE INDEX IF NOT EXISTS idx_tenant_packs_tenant
               ON deltashare.tenant_packs(tenant_id) WHERE is_current = true"""
        )
    except Exception as tp_err:
        logger.warning(f"tenant_packs table (may already exist): {tp_err}")

    # Add source_workspace_urls to tenants table
    try:
        await conn.execute(
            """
            ALTER TABLE deltashare.tenants
            ADD COLUMN IF NOT EXISTS source_workspace_urls JSONB DEFAULT '[]'::jsonb
            """
        )
    except Exception as swu_err:
        logger.warning(f"Column source_workspace_urls on tenants (may already exist): {swu_err}")

    # Add source_workspace_ids to tenants table
    try:
        await conn.execute(
            """
            ALTER TABLE deltashare.tenants
            ADD COLUMN IF NOT EXISTS source_workspace_ids JSONB DEFAULT '[]'::jsonb
            """
        )
    except Exception as swid_err:
        logger.warning(f"Column source_workspace_ids on tenants (may already exist): {swid_err}")

    # Add new columns to projects table
    for proj_col_sql in (
        "ADD COLUMN IF NOT EXISTS description TEXT DEFAULT ''",
        "ADD COLUMN IF NOT EXISTS client VARCHAR(255)",
        "ADD COLUMN IF NOT EXISTS requestor_email VARCHAR(255)",
    ):
        try:
            await conn.execute(f"ALTER TABLE deltashare.projects {proj_col_sql}")
        except Exception as proj_err:
            logger.warning(f"projects {proj_col_sql} (may already exist): {proj_err}")

    # Performance indexes for frequent query patterns (existing DBs)
    _perf_indexes = [
        "CREATE INDEX IF NOT EXISTS idx_tenant_regions_tenant ON deltashare.tenant_regions(tenant_id) WHERE is_current = true AND is_deleted = false",
        "CREATE INDEX IF NOT EXISTS idx_tenant_packs_status ON deltashare.tenant_packs(tenant_pack_status) WHERE is_current = true",
        "CREATE INDEX IF NOT EXISTS idx_projects_tenant ON deltashare.projects(tenant_id) WHERE is_current = true AND is_deleted = false",
        "CREATE INDEX IF NOT EXISTS idx_requests_share_pack ON deltashare.requests(share_pack_id) WHERE is_current = true AND is_deleted = false",
        "CREATE INDEX IF NOT EXISTS idx_shares_name ON deltashare.shares(share_name) WHERE is_current = true AND is_deleted = false",
        "CREATE INDEX IF NOT EXISTS idx_shares_share_pack ON deltashare.shares(share_pack_id) WHERE is_current = true AND share_pack_id IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_pipelines_name ON deltashare.pipelines(pipeline_name) WHERE is_current = true AND is_deleted = false",
        "CREATE INDEX IF NOT EXISTS idx_pipelines_source_table ON deltashare.pipelines(source_table) WHERE is_current = true AND is_deleted = false",
        "CREATE INDEX IF NOT EXISTS idx_pipelines_share_pack ON deltashare.pipelines(share_pack_id) WHERE is_current = true AND share_pack_id IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_pipelines_dbrx_pid_current ON deltashare.pipelines(databricks_pipeline_id) WHERE is_current = true",
        "CREATE INDEX IF NOT EXISTS idx_recipients_type ON deltashare.recipients(recipient_type) WHERE is_current = true AND is_deleted = false",
        "CREATE INDEX IF NOT EXISTS idx_activation_tokens_name_status ON deltashare.recipient_activation_tokens(recipient_name, token_status) WHERE is_current = true",
        "CREATE INDEX IF NOT EXISTS idx_notif_entity ON deltashare.notifications(related_entity_type, related_entity_id)",
        "CREATE INDEX IF NOT EXISTS idx_notif_pending ON deltashare.notifications(status) WHERE status = 'PENDING'",
        "CREATE INDEX IF NOT EXISTS idx_metrics_name ON deltashare.job_metrics(pipeline_name)",
        "CREATE INDEX IF NOT EXISTS idx_metrics_status ON deltashare.job_metrics(status) WHERE status IN ('FAILED', 'ERROR')",
        "CREATE INDEX IF NOT EXISTS idx_costs_tenant ON deltashare.project_costs(tenant_id)",
    ]
    for idx_sql in _perf_indexes:
        try:
            await conn.execute(idx_sql)
        except Exception:
            pass  # Index may already exist

    # Create jobs table if not exists (existing DBs that predate jobs integration)
    try:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS deltashare.jobs (
                record_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                job_id                  UUID NOT NULL,
                share_pack_id           UUID,
                share_id                UUID,
                request_source          VARCHAR(50) DEFAULT NULL,
                job_name                VARCHAR(255) NOT NULL,
                databricks_job_id       VARCHAR(255),
                source_asset            VARCHAR(500) NOT NULL,
                target_asset            VARCHAR(500) NOT NULL,
                source_schema           VARCHAR(500),
                job_type                VARCHAR(30) NOT NULL,
                load_strategy           VARCHAR(20) NOT NULL,
                key_columns             VARCHAR(500),
                watermark_column        VARCHAR(255),
                schedule_type           VARCHAR(20),
                cron_expression         VARCHAR(100),
                cron_timezone           VARCHAR(100) DEFAULT 'UTC',
                notification_list       JSONB DEFAULT '{}'::jsonb,
                tags                    JSONB DEFAULT '{}'::jsonb,
                serverless              BOOLEAN DEFAULT true,
                cluster_config          JSONB DEFAULT NULL,
                initial_run_status      VARCHAR(30),
                initial_run_at          TIMESTAMPTZ,
                initial_run_error       TEXT,
                previous_job_name       VARCHAR(255),
                previous_databricks_job_id VARCHAR(255),
                previous_load_strategy  VARCHAR(20),
                upgrade_reason          TEXT,
                is_deleted              BOOLEAN NOT NULL DEFAULT false,
                effective_from          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                effective_to            TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
                is_current              BOOLEAN NOT NULL DEFAULT true,
                version                 INT NOT NULL DEFAULT 1,
                created_by              VARCHAR(255) NOT NULL,
                change_reason           VARCHAR(500) DEFAULT ''
            )
            """
        )
        for idx_sql in (
            "CREATE INDEX IF NOT EXISTS idx_jobs_current ON deltashare.jobs(job_id) WHERE is_current = true",
            "CREATE INDEX IF NOT EXISTS idx_jobs_active ON deltashare.jobs(job_id) WHERE is_current = true AND is_deleted = false",
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_name ON deltashare.jobs(job_name) WHERE is_current = true AND is_deleted = false",
            "CREATE INDEX IF NOT EXISTS idx_jobs_databricks_job_id ON deltashare.jobs(databricks_job_id) WHERE is_current = true AND is_deleted = false",
            "CREATE INDEX IF NOT EXISTS idx_jobs_source_asset ON deltashare.jobs(source_asset) WHERE is_current = true AND is_deleted = false",
            "CREATE INDEX IF NOT EXISTS idx_jobs_source_schema ON deltashare.jobs(source_schema) WHERE is_current = true AND is_deleted = false AND source_schema IS NOT NULL",
            "CREATE INDEX IF NOT EXISTS idx_jobs_target_asset ON deltashare.jobs(target_asset) WHERE is_current = true AND is_deleted = false",
            "CREATE INDEX IF NOT EXISTS idx_jobs_share_pack ON deltashare.jobs(share_pack_id) WHERE is_current = true AND share_pack_id IS NOT NULL",
            "CREATE INDEX IF NOT EXISTS idx_jobs_share ON deltashare.jobs(share_id) WHERE is_current = true",
        ):
            await conn.execute(idx_sql)
    except Exception as jobs_err:
        logger.warning(f"jobs table (may already exist): {jobs_err}")

    # Allow NULL share_pack_id / share_id for API-created rows
    for table, col in (
        ("recipients", "share_pack_id"),
        ("shares", "share_pack_id"),
        ("pipelines", "share_pack_id"),
        ("pipelines", "share_id"),
    ):
        try:
            await conn.execute(
                f"""
                ALTER TABLE deltashare.{table}
                ALTER COLUMN {col} DROP NOT NULL
                """
            )
            # Suppress verbose output - nullability changes are routine
        except Exception as alt_err:
            logger.warning(f"ALTER {table}.{col} (may already be nullable): {alt_err}")

    # ── Backfill: unwrap double-encoded JSONB string scalars ──────────
    # When json.dumps() was used before asyncpg JSONB codec registration,
    # JSONB columns were stored as JSON string scalars (jsonb_typeof = 'string')
    # instead of native objects/arrays. This unwraps them in-place.
    # Gated by advisory lock (concurrency-safe) + fast exit when nothing to fix.
    _jsonb_backfill = [
        ("jobs", "tags"),
        ("jobs", "notification_list"),
        ("jobs", "cluster_config"),
        ("pipelines", "tags"),
        ("pipelines", "notification_list"),
        ("pipelines", "cluster_config"),
        ("shares", "share_assets"),
        ("shares", "recipients"),
        ("shares", "share_tags"),
        ("recipients", "client_ip_addresses"),
        ("tenants", "executive_team"),
        ("tenants", "configurator_team"),
        ("tenants", "source_workspace_urls"),
        ("tenants", "source_workspace_ids"),
        ("projects", "approver"),
        ("projects", "configurator"),
        ("share_packs", "config"),
        ("tenant_packs", "config"),
    ]
    try:
        # Advisory lock (shared across instances) — key 0xD5BACF11 ("ds backfill")
        acquired = await conn.fetchval("SELECT pg_try_advisory_lock(3585273617)")
        if not acquired:
            logger.debug("JSONB backfill: another instance holds the lock, skipping")
        else:
            try:
                # Quick check: any double-encoded rows at all?
                has_work = False
                for table, col in _jsonb_backfill:
                    check = await conn.fetchval(
                        f"""
                        SELECT EXISTS (
                            SELECT 1 FROM deltashare.{table}
                            WHERE {col} IS NOT NULL AND jsonb_typeof({col}) = 'string'
                            LIMIT 1
                        )
                        """
                    )
                    if check:
                        has_work = True
                        break

                if has_work:
                    for table, col in _jsonb_backfill:
                        try:
                            # Fix ALL versions (current + historical) for query consistency
                            updated = await conn.execute(
                                f"""
                                UPDATE deltashare.{table}
                                SET {col} = {col}::text::jsonb
                                WHERE {col} IS NOT NULL
                                  AND jsonb_typeof({col}) = 'string'
                                """
                            )
                            if updated and updated != "UPDATE 0":
                                logger.info(f"JSONB backfill: unwrapped {table}.{col} ({updated})")
                        except Exception as bf_err:
                            logger.debug(f"JSONB backfill {table}.{col} skipped: {bf_err}")
                else:
                    logger.debug("JSONB backfill: no double-encoded rows found, skipping")
            finally:
                await conn.execute("SELECT pg_advisory_unlock(3585273617)")
    except Exception as lock_err:
        logger.debug(f"JSONB backfill lock/check failed: {lock_err}")

    # ── Migrate idx_jobs_name: UNIQUE(job_name) → UNIQUE(share_id, job_name) ──
    # Allows cross-share job reuse (same job_name on different shares).
    try:
        _has_old = await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE indexname = 'idx_jobs_name' AND indexdef LIKE '%UNIQUE%')"
        )
        if _has_old:
            await conn.execute("DROP INDEX IF EXISTS deltashare.idx_jobs_name")
            await conn.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_share_name
                ON deltashare.jobs(share_id, job_name)
                WHERE is_current = true AND is_deleted = false AND share_id IS NOT NULL
                """
            )
            await conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_jobs_name
                ON deltashare.jobs(job_name)
                WHERE is_current = true AND is_deleted = false
                """
            )
            logger.info("Migrated idx_jobs_name: UNIQUE(job_name) → UNIQUE(share_id, job_name)")
    except Exception as idx_err:
        logger.debug(f"Job index migration skipped (may already be migrated): {idx_err}")

    # ── Case-insensitive functional indexes for LOWER() lookups ──────────
    _ci_indexes = [
        "CREATE INDEX IF NOT EXISTS idx_shares_name_lower ON deltashare.shares(LOWER(share_name)) WHERE is_current = true AND is_deleted = false",
        "CREATE INDEX IF NOT EXISTS idx_recipients_name_lower ON deltashare.recipients(LOWER(recipient_name)) WHERE is_current = true AND is_deleted = false",
        "CREATE INDEX IF NOT EXISTS idx_pipelines_name_lower ON deltashare.pipelines(LOWER(pipeline_name)) WHERE is_current = true AND is_deleted = false",
        "CREATE INDEX IF NOT EXISTS idx_jobs_name_lower ON deltashare.jobs(LOWER(job_name)) WHERE is_current = true AND is_deleted = false",
        "CREATE INDEX IF NOT EXISTS idx_activation_tokens_recipient_lower ON deltashare.recipient_activation_tokens(LOWER(recipient_name)) WHERE is_current = true AND is_deleted = false",
    ]
    for idx_sql in _ci_indexes:
        try:
            await conn.execute(idx_sql)
        except Exception:
            pass


async def verify_schema(pool: asyncpg.Pool) -> dict:
    """Verify that all required tables exist.

    Returns
    -------
    dict
        {
            "schema_exists": bool,
            "tables": list[str],  # List of existing tables
            "missing_tables": list[str],
            "all_present": bool
        }
    """
    required_tables = [
        "tenants",
        "tenant_regions",
        "tenant_packs",
        "projects",
        "users",
        "ad_groups",
        "databricks_objects",
        "share_packs",
        "requests",
        "recipients",
        "recipient_activation_tokens",
        "shares",
        "pipelines",
        "jobs",
        "job_metrics",
        "project_costs",
        "sync_jobs",
        "notifications",
    ]

    async with pool.acquire() as conn:
        # Check if schema exists
        schema_exists = await conn.fetchval(
            """
            SELECT EXISTS(
                SELECT 1 FROM information_schema.schemata
                WHERE schema_name = 'deltashare'
            )
            """
        )

        if not schema_exists:
            return {
                "schema_exists": False,
                "tables": [],
                "missing_tables": required_tables,
                "all_present": False,
            }

        # Get list of existing tables
        existing_tables = await conn.fetch(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'deltashare'
            ORDER BY table_name
            """
        )
        existing_table_names = [row["table_name"] for row in existing_tables]

        # Find missing tables
        missing = [t for t in required_tables if t not in existing_table_names]

        return {
            "schema_exists": True,
            "tables": existing_table_names,
            "missing_tables": missing,
            "all_present": len(missing) == 0,
        }


async def get_table_counts(pool: asyncpg.Pool) -> dict:
    """Get row counts for all tables (useful for debugging).

    Returns
    -------
    dict
        {table_name: row_count, ...}
    """
    counts = {}

    async with pool.acquire() as conn:
        tables = await conn.fetch(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'deltashare'
            ORDER BY table_name
            """
        )

        for table_row in tables:
            table_name = table_row["table_name"]
            count = await conn.fetchval(f"SELECT COUNT(*) FROM deltashare.{table_name}")
            counts[table_name] = count

    return counts


if __name__ == "__main__":
    """
    Standalone script to run migrations.

    Usage:
        python -m dbrx_api.workflow.db.migrations
    """
    import asyncio

    from dbrx_api.settings import Settings

    async def main():
        settings = Settings()

        if not settings.domain_db_connection_string:
            logger.error("DOMAIN_DB_CONNECTION_STRING not set")
            return 1

        # Create pool
        pool = await asyncpg.create_pool(
            settings.domain_db_connection_string,
            min_size=1,
            max_size=2,
            command_timeout=60,
        )

        try:
            # Run migrations
            await run_migrations(pool)

            # Verify
            verification = await verify_schema(pool)
            if verification["all_present"]:
                logger.info("✅ All 16 tables present")
            else:
                logger.warning(f"⚠️  Missing tables: {verification['missing_tables']}")

            # Show counts
            counts = await get_table_counts(pool)
            logger.info("Table row counts:")
            for table, count in counts.items():
                logger.info(f"  - {table}: {count} rows")

        finally:
            await pool.close()

    asyncio.run(main())
