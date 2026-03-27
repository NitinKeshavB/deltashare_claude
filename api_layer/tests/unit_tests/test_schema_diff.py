"""Tests for the automated schema diff engine."""

from pathlib import Path

from dbrx_api.workflow.db.schema_diff import ColumnDef
from dbrx_api.workflow.db.schema_diff import SchemaDiff
from dbrx_api.workflow.db.schema_diff import _normalize_type
from dbrx_api.workflow.db.schema_diff import _types_compatible
from dbrx_api.workflow.db.schema_diff import generate_migration_sql
from dbrx_api.workflow.db.schema_diff import parse_schema_sql

# ── Parser tests ──────────────────────────────────────────────────────────


class TestParseSchemaSQL:
    """Tests for parsing schema.sql into structured definitions."""

    def test_parse_real_schema_sql(self):
        """Parse the actual schema.sql and verify key tables are found."""
        schema_path = Path(__file__).parent.parent.parent / "src" / "dbrx_api" / "workflow" / "db" / "schema.sql"
        sql_text = schema_path.read_text(encoding="utf-8")

        tables, indexes = parse_schema_sql(sql_text)

        table_names = {t.name for t in tables}

        # All expected tables should be found
        expected = {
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
        }
        assert expected.issubset(table_names), f"Missing tables: {expected - table_names}"

    def test_parse_tenants_columns(self):
        """Verify tenant table columns are parsed correctly."""
        schema_path = Path(__file__).parent.parent.parent / "src" / "dbrx_api" / "workflow" / "db" / "schema.sql"
        sql_text = schema_path.read_text(encoding="utf-8")

        tables, _ = parse_schema_sql(sql_text)
        tenants = next(t for t in tables if t.name == "tenants")

        col_names = {c.name for c in tenants.columns}
        assert "tenant_name" in col_names
        assert "short_name" in col_names
        assert "executive_team" in col_names
        assert "configurator_team" in col_names
        assert "requestor_email" in col_names
        assert "source_workspace_urls" in col_names
        assert "source_workspace_ids" in col_names
        assert "tenant_pack_id" in col_names
        assert "record_id" in col_names
        assert "tenant_id" in col_names
        assert "is_current" in col_names
        assert "version" in col_names

    def test_parse_jobs_columns(self):
        """Verify jobs table columns are parsed correctly."""
        schema_path = Path(__file__).parent.parent.parent / "src" / "dbrx_api" / "workflow" / "db" / "schema.sql"
        sql_text = schema_path.read_text(encoding="utf-8")

        tables, _ = parse_schema_sql(sql_text)
        jobs = next(t for t in tables if t.name == "jobs")

        col_names = {c.name for c in jobs.columns}
        assert "job_id" in col_names
        assert "source_asset" in col_names
        assert "target_asset" in col_names
        assert "load_strategy" in col_names
        assert "initial_run_status" in col_names
        assert "upgrade_reason" in col_names
        assert "cluster_config" in col_names

    def test_parse_indexes(self):
        """Verify indexes are parsed from schema.sql."""
        schema_path = Path(__file__).parent.parent.parent / "src" / "dbrx_api" / "workflow" / "db" / "schema.sql"
        sql_text = schema_path.read_text(encoding="utf-8")

        _, indexes = parse_schema_sql(sql_text)

        idx_names = {i.name for i in indexes}
        assert "idx_tenants_current" in idx_names
        assert "idx_jobs_active" in idx_names
        assert "idx_pipelines_target_table" in idx_names
        assert "idx_shares_name" in idx_names

    def test_parse_simple_table(self):
        """Parse a minimal CREATE TABLE statement."""
        sql = """
        CREATE TABLE IF NOT EXISTS deltashare.test_table (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            name VARCHAR(255) NOT NULL,
            description TEXT DEFAULT '',
            config JSONB DEFAULT '{}'::jsonb,
            is_active BOOLEAN NOT NULL DEFAULT true
        );
        CREATE INDEX IF NOT EXISTS idx_test ON deltashare.test_table(name);
        """
        tables, indexes = parse_schema_sql(sql)

        assert len(tables) == 1
        assert tables[0].name == "test_table"
        assert len(tables[0].columns) == 5

        col_map = {c.name: c for c in tables[0].columns}
        assert col_map["id"].data_type == "UUID"
        assert col_map["name"].data_type == "VARCHAR(255)"
        assert col_map["description"].data_type == "TEXT"
        assert col_map["config"].data_type == "JSONB"
        assert col_map["is_active"].data_type == "BOOLEAN"

        assert len(indexes) == 1
        assert indexes[0].name == "idx_test"


# ── Type compatibility tests ──────────────────────────────────────────────


class TestTypesCompatible:
    """Tests for type comparison logic."""

    def test_identical_types(self):
        assert _types_compatible("VARCHAR(255)", "VARCHAR(255)")
        assert _types_compatible("UUID", "UUID")
        assert _types_compatible("BOOLEAN", "BOOLEAN")

    def test_int_integer_equivalence(self):
        assert _types_compatible("INT", "INTEGER")
        assert _types_compatible("INTEGER", "INT")

    def test_timestamptz_equivalence(self):
        assert _types_compatible("TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE")
        assert _types_compatible("TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ")

    def test_varchar_character_varying(self):
        assert _types_compatible("VARCHAR(255)", "CHARACTER VARYING(255)")
        assert _types_compatible("CHARACTER VARYING(500)", "VARCHAR(500)")

    def test_incompatible_types(self):
        assert not _types_compatible("VARCHAR(255)", "INT")
        assert not _types_compatible("BOOLEAN", "TEXT")


# ── Normalize type tests ─────────────────────────────────────────────────


class TestNormalizeType:
    """Tests for type normalization."""

    def test_character_varying(self):
        assert _normalize_type("CHARACTER VARYING(255)") == "VARCHAR(255)"

    def test_timestamp_with_tz(self):
        assert _normalize_type("TIMESTAMP WITH TIME ZONE") == "TIMESTAMPTZ"

    def test_integer(self):
        assert _normalize_type("INTEGER") == "INT"


# ── SQL generation tests ─────────────────────────────────────────────────


class TestGenerateMigrationSQL:
    """Tests for SQL statement generation from diffs."""

    def test_missing_column(self):
        diff = SchemaDiff(
            missing_columns={
                "tenants": [
                    ColumnDef(name="new_col", data_type="VARCHAR(255)", nullable=True, default=None),
                ]
            }
        )
        stmts = generate_migration_sql(diff)
        assert len(stmts) == 1
        assert "ADD COLUMN IF NOT EXISTS new_col VARCHAR(255)" in stmts[0]

    def test_column_rename(self):
        diff = SchemaDiff(columns_to_rename={"tenants": [("business_line_name", "tenant_name")]})
        stmts = generate_migration_sql(diff)
        assert len(stmts) == 1
        assert "RENAME COLUMN business_line_name TO tenant_name" in stmts[0]

    def test_column_drop(self):
        diff = SchemaDiff(columns_to_drop={"tenants": ["owner"]})
        stmts = generate_migration_sql(diff)
        assert len(stmts) == 1
        assert "DROP COLUMN IF EXISTS owner" in stmts[0]

    def test_nullable_fix(self):
        diff = SchemaDiff(nullable_fixes={"recipients": ["share_pack_id"]})
        stmts = generate_migration_sql(diff)
        assert len(stmts) == 1
        assert "ALTER COLUMN share_pack_id DROP NOT NULL" in stmts[0]

    def test_not_null_column_gets_default(self):
        """NOT NULL columns without a default get a sensible auto-default."""
        diff = SchemaDiff(
            missing_columns={
                "test": [
                    ColumnDef(name="required_name", data_type="VARCHAR(255)", nullable=False, default=None),
                ]
            }
        )
        stmts = generate_migration_sql(diff)
        assert len(stmts) == 1
        assert "NOT NULL" in stmts[0]
        assert "DEFAULT" in stmts[0]

    def test_rename_before_add(self):
        """Renames should be generated before column additions."""
        diff = SchemaDiff(
            columns_to_rename={"tenants": [("old_col", "new_col")]},
            missing_columns={"tenants": [ColumnDef(name="extra_col", data_type="TEXT")]},
        )
        stmts = generate_migration_sql(diff)
        assert len(stmts) == 2
        assert "RENAME COLUMN" in stmts[0]
        assert "ADD COLUMN" in stmts[1]

    def test_empty_diff_no_statements(self):
        diff = SchemaDiff()
        assert not diff.has_changes
        assert generate_migration_sql(diff) == []
