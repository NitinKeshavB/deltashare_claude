"""
Workflow Domain Database Connection Pool

Manages asyncpg connection pool for the workflow domain database (separate from logging DB).
Automatically runs migrations on initialization.

Schema Evolution:
-----------------
When adding/removing/renaming tables in schema.sql:
1. Update the schema.sql file with new DDL
2. Update DomainDBPool.EXPECTED_TABLES constant with new table names
3. For existing deployments, manually run migration or drop/recreate schema:
   DROP SCHEMA deltashare CASCADE;
   (then restart app to auto-create)

For production, consider implementing versioned migrations (e.g., Alembic, Flyway)
instead of this simple "all or nothing" approach.
"""

import asyncio
import json
import os
from typing import Optional

import asyncpg
from dbrx_api.monitoring.structured_log import get_class_logger


async def _init_connection(conn: asyncpg.Connection) -> None:
    """Register JSONB codec so Python dicts/lists encode natively as JSONB."""
    await conn.set_type_codec(
        "jsonb",
        encoder=lambda v: json.dumps(v, default=str),
        decoder=json.loads,
        schema="pg_catalog",
        format="text",
    )


class DomainDBPool:
    """Workflow domain database connection pool manager."""

    logger = get_class_logger(__name__, "DomainDBPool")

    # Expected tables in deltashare schema (MVP v1.0)
    # Update this set when schema evolves (add/remove/rename tables)
    EXPECTED_TABLES = {
        "tenants",
        "tenant_regions",
        "tenant_packs",
        "projects",
        "requests",
        "share_packs",
        "recipients",
        "recipient_activation_tokens",
        "shares",
        "pipelines",
        "jobs",
        "users",
        "ad_groups",
        "databricks_objects",
        "job_metrics",
        "project_costs",
        "sync_jobs",
        "notifications",
    }

    def __init__(self, connection_string: str):
        """
        Initialize domain DB pool.

        Args:
            connection_string: PostgreSQL connection string for workflow domain database
        """
        self.connection_string = connection_string
        self.pool: Optional[asyncpg.Pool] = None
        self._pool_initialized = False

    # Retry settings for pool creation (Azure cold starts can be slow)
    _MAX_RETRIES = 3
    _RETRY_DELAYS = (5, 10, 20)  # seconds between retries (escalating backoff)

    async def initialize(self) -> None:
        """
        Initialize connection pool and run migrations.

        Creates the pool with retry logic and runs database migrations automatically.
        On Azure Web Apps, cold starts can cause initial connection timeouts, so
        pool creation is retried up to 3 times with escalating backoff.
        """
        if self._pool_initialized and self.pool is not None:
            self.logger.debug("Domain DB pool already initialized")
            return

        # Use longer timeout on Azure Web Apps (cold start + DNS resolution)
        is_azure = bool(os.environ.get("WEBSITE_INSTANCE_ID"))
        connect_timeout = 30 if is_azure else 15

        last_error: Optional[Exception] = None

        for attempt in range(1, self._MAX_RETRIES + 1):
            try:
                self.logger.info(
                    "Initializing workflow domain database pool (attempt {}/{}, timeout={}s)",
                    attempt,
                    self._MAX_RETRIES,
                    connect_timeout,
                )

                # Create connection pool
                self.pool = await asyncpg.create_pool(
                    self.connection_string,
                    min_size=2,  # Minimum connections
                    max_size=10,  # Maximum connections
                    command_timeout=60,  # Query timeout (60 seconds)
                    timeout=connect_timeout,  # Connection timeout
                    max_cached_statement_lifetime=0,  # Disable prepared statement caching (safer for DDL)
                    ssl="require",  # Azure PostgreSQL requires encrypted connections
                    init=_init_connection,  # Register JSONB codec on every connection
                )

                self.logger.info("Domain DB pool created successfully")

                # Validate pool connection
                async with self.pool.acquire() as conn:
                    result = await conn.fetchval("SELECT 1")
                    if result != 1:
                        raise Exception("Pool validation query failed")

                self.logger.info("Domain DB pool validated")

                # Run migrations
                await self._run_migrations()

                self._pool_initialized = True
                self.logger.success("Workflow domain database initialized successfully")
                return

            except (TimeoutError, asyncio.TimeoutError, OSError) as e:
                last_error = e
                if self.pool:
                    await self.pool.close()
                    self.pool = None

                if attempt < self._MAX_RETRIES:
                    delay = self._RETRY_DELAYS[attempt - 1]
                    self.logger.warning(
                        "Domain DB pool connection failed (attempt {}/{}): {} — retrying in {}s",
                        attempt,
                        self._MAX_RETRIES,
                        str(e),
                        delay,
                    )
                    await asyncio.sleep(delay)
                else:
                    self.logger.opt(exception=True).error(
                        "Domain DB pool connection failed after {} attempts: {}",
                        self._MAX_RETRIES,
                        str(e),
                    )

            except Exception as e:
                # Non-retryable error (bad credentials, etc.)
                self.logger.opt(exception=True).error("Failed to initialize domain DB pool: {}", str(e))
                if self.pool:
                    await self.pool.close()
                    self.pool = None
                raise

        # All retries exhausted
        raise RuntimeError(f"Could not connect to domain database after {self._MAX_RETRIES} attempts: {last_error}")

    async def _run_migrations(self) -> None:
        """
        Run database migrations (execute schema.sql if needed).

        Checks if deltashare schema and all expected tables exist. If not, creates them from schema.sql.
        """
        expected_count = len(self.EXPECTED_TABLES)

        try:
            async with self.pool.acquire() as conn:
                # Check if deltashare schema exists
                schema_exists = await conn.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = 'deltashare')"
                )

                if schema_exists:
                    # Schema exists - get list of existing tables
                    existing_tables_result = await conn.fetch(
                        """
                        SELECT table_name
                        FROM information_schema.tables
                        WHERE table_schema = 'deltashare'
                        ORDER BY table_name
                        """
                    )
                    existing_tables = {row["table_name"] for row in existing_tables_result}
                    table_count = len(existing_tables)

                    # Check if all expected tables exist
                    if existing_tables == self.EXPECTED_TABLES:
                        self.logger.info(
                            "Deltashare schema and all {} expected tables exist "
                            "- running incremental migrations only",
                            table_count,
                        )
                        from dbrx_api.workflow.db.migrations import run_incremental_migrations

                        await run_incremental_migrations(self.pool)

                        # Run automated schema diff to catch column-level drift
                        from dbrx_api.workflow.db.schema_diff import auto_migrate

                        await auto_migrate(self.pool)
                        return

                    missing_tables = self.EXPECTED_TABLES - existing_tables
                    extra_tables = existing_tables - self.EXPECTED_TABLES

                    if extra_tables and not missing_tables:
                        self.logger.warning(
                            "Deltashare schema has {} extra table(s) not in EXPECTED_TABLES: {}. "
                            "Running incremental migrations and continuing.",
                            len(extra_tables),
                            sorted(extra_tables),
                        )
                        from dbrx_api.workflow.db.migrations import run_incremental_migrations

                        await run_incremental_migrations(self.pool)

                        # Run automated schema diff to catch column-level drift
                        from dbrx_api.workflow.db.schema_diff import auto_migrate

                        await auto_migrate(self.pool)
                        return

                    if missing_tables:
                        self.logger.warning(
                            "Deltashare schema exists but {} table(s) are missing: {}. "
                            "Running full schema.sql to create them (CREATE IF NOT EXISTS is safe).",
                            len(missing_tables),
                            sorted(missing_tables),
                        )
                    elif table_count == 0:
                        self.logger.warning("Deltashare schema exists but no tables found - running migrations")
                else:
                    self.logger.info("Deltashare schema not found - running migrations")

                # Step 1: Ensure schema exists (safety for fresh DBs)
                await conn.execute("CREATE SCHEMA IF NOT EXISTS deltashare")

                # Step 2: Run incremental migrations FIRST — renames stale columns,
                # adds missing columns, creates tables that predate schema.sql.
                # Must run before schema.sql because schema.sql indexes reference
                # new column names (e.g. tenant_name) that only exist after renames.
                from dbrx_api.workflow.db.migrations import run_incremental_migrations

                await run_incremental_migrations(self.pool)

                # Step 3: Execute schema.sql per-statement (creates remaining tables + indexes)
                from pathlib import Path

                from dbrx_api.workflow.db.migrations import _split_sql_statements

                schema_path = Path(__file__).parent / "schema.sql"
                if not schema_path.exists():
                    raise FileNotFoundError(f"schema.sql not found at {schema_path}")

                schema_sql = schema_path.read_text()
                stmts = _split_sql_statements(schema_sql)
                applied = 0
                failed = 0
                for stmt in stmts:
                    try:
                        await conn.execute(stmt)
                        applied += 1
                    except Exception as stmt_err:
                        failed += 1
                        self.logger.warning("Schema statement skipped: {} — {}", stmt[:100], str(stmt_err))

                if failed:
                    self.logger.warning("Schema execution: {} applied, {} skipped", applied, failed)
                else:
                    self.logger.success("Schema execution: all {} statements applied", applied)

                # Step 4: Run automated schema diff to catch any remaining drift
                from dbrx_api.workflow.db.schema_diff import auto_migrate

                await auto_migrate(self.pool)

                # Verify all expected tables exist
                existing_tables_result = await conn.fetch(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = 'deltashare'
                    ORDER BY table_name
                    """
                )
                existing_tables = {row["table_name"] for row in existing_tables_result}
                table_count = len(existing_tables)

                self.logger.info("Verification: {} tables created in deltashare schema", table_count)

                still_missing = self.EXPECTED_TABLES - existing_tables
                if still_missing:
                    self.logger.error(
                        "Migration completed but {} table(s) still missing: {}",
                        len(still_missing),
                        sorted(still_missing),
                    )
                    raise RuntimeError(
                        f"Migration incomplete: tables still missing after schema.sql: {sorted(still_missing)}"
                    )

                self.logger.success("All {} workflow tables verified successfully", expected_count)

        except Exception as e:
            self.logger.opt(exception=True).error("Migration failed: {}", str(e))
            raise

    async def close(self) -> None:
        """Close the connection pool gracefully."""
        if self.pool:
            self.logger.info("Closing workflow domain database pool")
            await self.pool.close()
            self.pool = None
            self._pool_initialized = False
            self.logger.info("Domain DB pool closed")

    def acquire(self):
        """
        Acquire a database connection from the pool.

        Returns async context manager that yields a connection.

        Usage:
            async with pool.acquire() as conn:
                result = await conn.fetchrow("SELECT * FROM ...")
        """
        if not self.pool:
            raise RuntimeError("Domain DB pool not initialized - call initialize() first")
        return self.pool.acquire()

    async def health_check(self) -> bool:
        """
        Check if database connection is healthy.

        Returns:
            True if connection is healthy, False otherwise
        """
        try:
            if not self.pool:
                return False

            async with self.pool.acquire() as conn:
                result = await conn.fetchval("SELECT 1")
                return result == 1
        except Exception as e:
            self.logger.error(f"Domain DB health check failed: {e}")
            return False

    async def get_table_counts(self) -> dict:
        """
        Get row counts for all tables in deltashare schema.

        Useful for debugging and verification.

        Returns:
            Dict mapping table names to row counts
        """
        async with self.pool.acquire() as conn:
            tables = await conn.fetch(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = 'deltashare'
                ORDER BY table_name
                """
            )

            counts = {}
            for table in tables:
                table_name = table["table_name"]
                count = await conn.fetchval(f"SELECT COUNT(*) FROM deltashare.{table_name}")
                counts[table_name] = count

            return counts
