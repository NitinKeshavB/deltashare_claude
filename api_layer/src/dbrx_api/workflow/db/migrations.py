"""Database migrations for workflow domain.

This module handles schema initialization by executing the schema.sql file.
All DDL is stored in schema.sql for maintainability.
"""

from pathlib import Path

import asyncpg
from loguru import logger


async def run_migrations(pool: asyncpg.Pool) -> None:
    """Run database migrations to create schema and tables.

    This function:
    1. Reads the schema.sql file
    2. Executes it against the database
    3. Creates deltashare schema and all 16 tables if they don't exist

    All SQL uses CREATE TABLE IF NOT EXISTS, so it's safe to run multiple times.

    Parameters
    ----------
    pool : asyncpg.Pool
        Database connection pool

    Raises
    ------
    FileNotFoundError
        If schema.sql file not found
    Exception
        If migration fails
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
        try:
            await conn.execute(schema_sql)
            logger.info("✅ Workflow database migrations completed successfully")
            logger.info("   - Created deltashare schema")
            logger.info("   - Created 17 tables (12 SCD2 + 5 append-only)")
            logger.info("   - Created all indexes")

        except Exception as e:
            logger.error(f"❌ Migration failed: {e}")
            raise

        await _run_incremental_migrations_impl(conn)


async def run_incremental_migrations(pool: asyncpg.Pool) -> None:
    """Run only incremental migrations (add columns, alter nullability).

    Safe to call on every startup. Use when schema/tables already exist so that
    existing DBs get new columns (e.g. request_source) without re-running full schema.
    """
    async with pool.acquire() as conn:
        await _run_incremental_migrations_impl(conn)


async def _run_incremental_migrations_impl(conn: asyncpg.Connection) -> None:
    """Shared implementation: add request_source, allow NULL FKs for API-created rows."""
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
        # SCD2 tables
        "tenants",
        "tenant_regions",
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
        # Append-only tables
        "job_metrics",
        "project_costs",
        "sync_jobs",
        "notifications",
        "audit_trail",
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
