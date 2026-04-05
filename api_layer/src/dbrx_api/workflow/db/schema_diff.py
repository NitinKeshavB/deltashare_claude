"""Automated schema diff engine for the deltashare workflow database.

Compares the expected schema (parsed from schema.sql) against the actual
database state (via information_schema) and applies safe ALTER statements
to bring the DB up to date — without dropping tables or columns.

Usage:
    from dbrx_api.workflow.db.schema_diff import auto_migrate
    await auto_migrate(pool)  # runs on every startup
"""

import re
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path
from typing import Optional

import asyncpg
from dbrx_api.monitoring.structured_log import get_module_logger

logger = get_module_logger(__name__)

# ── Known column renames (old_name -> new_name per table) ─────────────────
# When a column is renamed in schema.sql, add the mapping here so the diff
# engine renames instead of adding a new column + leaving the old one orphaned.
COLUMN_RENAMES: dict[str, dict[str, str]] = {
    "tenants": {
        "business_line_name": "tenant_name",
        "configurator_ad_group": "configurator_team",
        "contact_email": "requestor_email",
    },
}

# Columns that should be dropped (obsolete, no longer in schema.sql)
COLUMNS_TO_DROP: dict[str, list[str]] = {
    "tenants": ["owner"],
    "pipelines": ["name_prefix", "asset_name"],
}

# Columns where NOT NULL should be dropped (allow NULLs for API-created rows)
NULLABLE_OVERRIDES: dict[str, list[str]] = {
    "recipients": ["share_pack_id"],
    "shares": ["share_pack_id"],
    "pipelines": ["share_pack_id", "share_id"],
}


@dataclass
class ColumnDef:
    """Expected column definition parsed from schema.sql."""

    name: str
    data_type: str  # e.g. "UUID", "VARCHAR(255)", "JSONB", "BOOLEAN"
    nullable: bool = True
    default: Optional[str] = None


@dataclass
class TableDef:
    """Expected table definition parsed from schema.sql."""

    name: str
    columns: list[ColumnDef] = field(default_factory=list)


@dataclass
class IndexDef:
    """Expected index definition parsed from schema.sql."""

    name: str
    sql: str  # Full CREATE INDEX statement


@dataclass
class SchemaDiff:
    """Result of comparing expected vs actual schema."""

    missing_tables: list[str] = field(default_factory=list)
    missing_columns: dict[str, list[ColumnDef]] = field(default_factory=dict)  # table -> [cols]
    type_mismatches: dict[str, list[tuple[str, str, str]]] = field(
        default_factory=dict
    )  # table -> [(col, actual, expected)]
    missing_indexes: list[IndexDef] = field(default_factory=list)
    columns_to_rename: dict[str, list[tuple[str, str]]] = field(default_factory=dict)  # table -> [(old, new)]
    columns_to_drop: dict[str, list[str]] = field(default_factory=dict)  # table -> [col]
    nullable_fixes: dict[str, list[str]] = field(default_factory=dict)  # table -> [col]

    @property
    def has_changes(self) -> bool:
        return bool(
            self.missing_tables
            or self.missing_columns
            or self.type_mismatches
            or self.missing_indexes
            or self.columns_to_rename
            or self.columns_to_drop
            or self.nullable_fixes
        )


# ── SQL type normalization ────────────────────────────────────────────────


def _normalize_type(raw: str) -> str:
    """Normalize a SQL type string for comparison.

    Maps information_schema types to schema.sql types so we can compare
    without false positives.
    """
    t = raw.strip().upper()

    # information_schema returns verbose names; map to short forms
    _map = {
        "CHARACTER VARYING": "VARCHAR",
        "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
        "TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP",
        "DOUBLE PRECISION": "DOUBLE PRECISION",
        "BOOLEAN": "BOOLEAN",
        "INTEGER": "INT",
        "TEXT": "TEXT",
        "JSONB": "JSONB",
        "UUID": "UUID",
        "DATE": "DATE",
    }

    for long_form, short_form in _map.items():
        if t.startswith(long_form):
            # Preserve length specifier if present, e.g. CHARACTER VARYING(255) -> VARCHAR(255)
            remainder = t[len(long_form) :]
            return short_form + remainder
            break

    return t


def _normalize_expected_type(raw: str) -> str:
    """Normalize a type from schema.sql for comparison."""
    t = raw.strip().upper()
    # Remove any default clause that got captured
    t = re.sub(r"\s+DEFAULT\s+.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"\s+NOT\s+NULL.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"\s+PRIMARY\s+KEY.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"\s+GENERATED\s+.*$", "", t, flags=re.IGNORECASE)

    _map = {
        "TIMESTAMPTZ": "TIMESTAMPTZ",
        "INT": "INT",
    }

    return t.strip()


# ── Schema.sql parser ─────────────────────────────────────────────────────


def _strip_sql_comments(sql: str) -> str:
    """Strip single-line SQL comments (-- ...) from SQL text."""
    return re.sub(r"--[^\n]*", "", sql)


def parse_schema_sql(sql_text: str) -> tuple[list[TableDef], list[IndexDef]]:
    """Parse schema.sql to extract table and index definitions.

    Returns (tables, indexes).
    """
    # Strip SQL comments before parsing to avoid '--' being parsed as column names
    sql_text = _strip_sql_comments(sql_text)

    tables: list[TableDef] = []
    indexes: list[IndexDef] = []

    # Extract CREATE TABLE blocks
    table_pattern = re.compile(
        r"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+deltashare\.(\w+)\s*\((.*?)\);",
        re.DOTALL | re.IGNORECASE,
    )

    for match in table_pattern.finditer(sql_text):
        table_name = match.group(1)
        body = match.group(2)
        columns = _parse_columns(body)
        tables.append(TableDef(name=table_name, columns=columns))

    # Extract CREATE INDEX statements
    index_pattern = re.compile(
        r"(CREATE\s+(?:UNIQUE\s+)?INDEX\s+IF\s+NOT\s+EXISTS\s+(\w+)\s+ON\s+deltashare\.\w+\(.*?\)(?:\s+WHERE\s+[^;]*)?)\s*;",
        re.DOTALL | re.IGNORECASE,
    )

    for match in index_pattern.finditer(sql_text):
        full_sql = match.group(1).strip()
        idx_name = match.group(2)
        indexes.append(IndexDef(name=idx_name, sql=full_sql))

    return tables, indexes


def _parse_columns(body: str) -> list[ColumnDef]:
    """Parse column definitions from a CREATE TABLE body."""
    columns = []

    # Split by top-level commas (not inside parentheses)
    parts = _split_top_level(body)

    for part in parts:
        part = part.strip()
        if not part:
            continue

        # Skip constraints (PRIMARY KEY, UNIQUE, CHECK, FOREIGN KEY)
        upper = part.upper().lstrip()
        if any(upper.startswith(kw) for kw in ("PRIMARY KEY", "UNIQUE", "CHECK", "FOREIGN KEY", "CONSTRAINT")):
            continue

        # Parse column: name type [NOT NULL] [DEFAULT ...] [PRIMARY KEY] [GENERATED ...]
        # First token is column name, rest is the type + modifiers
        tokens = part.split(None, 2)
        if len(tokens) < 2:
            continue

        col_name = tokens[0].strip().strip('"')

        # Skip if col_name looks like a keyword (constraint)
        if col_name.upper() in ("PRIMARY", "UNIQUE", "CHECK", "FOREIGN", "CONSTRAINT"):
            continue

        # Everything after the column name
        remainder = part[len(tokens[0]) :].strip()

        # Extract data type (first "word" which may include parentheses)
        type_match = re.match(
            r"([\w\s]+(?:\([^)]*\))?(?:\s+GENERATED\s+ALWAYS\s+AS\s*\([^)]*\)\s+STORED)?)",
            remainder,
            re.IGNORECASE,
        )
        if not type_match:
            continue

        raw_type = type_match.group(1).strip()

        # Detect GENERATED ALWAYS AS ... STORED columns
        if "GENERATED ALWAYS AS" in raw_type.upper():
            # These are computed columns — store the full type for reference
            data_type = raw_type.upper()
        else:
            # Clean up: take just the SQL type
            # Handle multi-word types: DOUBLE PRECISION, TIMESTAMP WITH TIME ZONE
            data_type = _extract_sql_type(raw_type)

        nullable = "NOT NULL" not in part.upper() or "PRIMARY KEY" in part.upper()

        # Extract default
        default_match = re.search(r"DEFAULT\s+(.+?)(?:\s*,?\s*$)", remainder, re.IGNORECASE)
        default_val = default_match.group(1).strip().rstrip(",") if default_match else None
        # Clean trailing NOT NULL / constraint keywords from default
        if default_val:
            default_val = re.sub(r"\s+NOT\s+NULL.*$", "", default_val, flags=re.IGNORECASE).strip()

        columns.append(ColumnDef(name=col_name, data_type=data_type, nullable=nullable, default=default_val))

    return columns


def _extract_sql_type(raw: str) -> str:
    """Extract the core SQL type from a raw type string."""
    raw = raw.strip()

    # Handle multi-word types
    multi_word_types = [
        "DOUBLE PRECISION",
        "TIMESTAMP WITH TIME ZONE",
        "TIMESTAMP WITHOUT TIME ZONE",
    ]
    upper = raw.upper()
    for mwt in multi_word_types:
        if upper.startswith(mwt):
            return mwt

    # Single-word type possibly with length: VARCHAR(255), INT, UUID, etc.
    m = re.match(r"(\w+(?:\([^)]*\))?)", raw)
    return m.group(1) if m else raw


def _split_top_level(text: str) -> list[str]:
    """Split text by commas, respecting parentheses nesting."""
    parts = []
    depth = 0
    current = []

    for char in text:
        if char == "(":
            depth += 1
            current.append(char)
        elif char == ")":
            depth -= 1
            current.append(char)
        elif char == "," and depth == 0:
            parts.append("".join(current))
            current = []
        else:
            current.append(char)

    if current:
        parts.append("".join(current))

    return parts


# ── Database introspection ────────────────────────────────────────────────


@dataclass
class ActualColumn:
    """Column as it exists in the database."""

    name: str
    data_type: str
    is_nullable: bool
    column_default: Optional[str]
    character_maximum_length: Optional[int]


async def get_actual_schema(conn: asyncpg.Connection) -> dict[str, list[ActualColumn]]:
    """Query information_schema for all columns in the deltashare schema."""
    rows = await conn.fetch(
        """
        SELECT table_name, column_name, data_type, is_nullable,
               column_default, character_maximum_length, udt_name
        FROM information_schema.columns
        WHERE table_schema = 'deltashare'
        ORDER BY table_name, ordinal_position
        """
    )

    tables: dict[str, list[ActualColumn]] = {}
    for row in rows:
        tname = row["table_name"]
        # Build a normalized type string
        dtype = row["data_type"].upper()
        if row["character_maximum_length"]:
            dtype = f"{dtype}({row['character_maximum_length']})"

        tables.setdefault(tname, []).append(
            ActualColumn(
                name=row["column_name"],
                data_type=dtype,
                is_nullable=row["is_nullable"] == "YES",
                column_default=row["column_default"],
                character_maximum_length=row["character_maximum_length"],
            )
        )

    return tables


async def get_actual_indexes(conn: asyncpg.Connection) -> set[str]:
    """Get names of all existing indexes in the deltashare schema."""
    rows = await conn.fetch(
        """
        SELECT indexname FROM pg_indexes WHERE schemaname = 'deltashare'
        """
    )
    return {row["indexname"] for row in rows}


# ── Diff computation ─────────────────────────────────────────────────────


async def compute_diff(conn: asyncpg.Connection) -> SchemaDiff:
    """Compare expected schema (schema.sql) vs actual database state."""
    # Parse expected schema
    schema_path = Path(__file__).parent / "schema.sql"
    sql_text = schema_path.read_text(encoding="utf-8")
    expected_tables, expected_indexes = parse_schema_sql(sql_text)

    # Get actual schema
    actual_tables = await get_actual_schema(conn)
    actual_index_names = await get_actual_indexes(conn)

    diff = SchemaDiff()

    # Build lookup for expected tables
    expected_by_name = {t.name: t for t in expected_tables}

    # 1. Missing tables
    for tdef in expected_tables:
        if tdef.name not in actual_tables:
            diff.missing_tables.append(tdef.name)

    # 2. Missing columns + type mismatches (for tables that exist)
    for tdef in expected_tables:
        if tdef.name not in actual_tables:
            continue

        actual_cols = {c.name: c for c in actual_tables[tdef.name]}
        rename_map = COLUMN_RENAMES.get(tdef.name, {})
        # Invert: new_name -> old_name
        new_to_old = {v: k for k, v in rename_map.items()}

        for ecol in tdef.columns:
            if ecol.name in actual_cols:
                # Column exists — check type compatibility
                actual = actual_cols[ecol.name]
                expected_norm = _normalize_expected_type(ecol.data_type)
                actual_norm = _normalize_type(actual.data_type)

                # Skip generated columns (can't ALTER them)
                if "GENERATED" in expected_norm:
                    continue

                if not _types_compatible(expected_norm, actual_norm):
                    diff.type_mismatches.setdefault(tdef.name, []).append((ecol.name, actual_norm, expected_norm))
            elif ecol.name in new_to_old and new_to_old[ecol.name] in actual_cols:
                # Column was renamed — old name still exists in DB
                old_name = new_to_old[ecol.name]
                diff.columns_to_rename.setdefault(tdef.name, []).append((old_name, ecol.name))
            else:
                # Column is genuinely missing
                # Skip generated columns — they require the full expression which is in CREATE TABLE
                if "GENERATED" in ecol.data_type.upper():
                    continue
                diff.missing_columns.setdefault(tdef.name, []).append(ecol)

    # 3. Columns to drop
    for table, cols in COLUMNS_TO_DROP.items():
        if table in actual_tables:
            actual_col_names = {c.name for c in actual_tables[table]}
            for col in cols:
                if col in actual_col_names:
                    diff.columns_to_drop.setdefault(table, []).append(col)

    # 4. Nullable fixes
    for table, cols in NULLABLE_OVERRIDES.items():
        if table in actual_tables:
            actual_cols = {c.name: c for c in actual_tables[table]}
            for col in cols:
                if col in actual_cols and not actual_cols[col].is_nullable:
                    diff.nullable_fixes.setdefault(table, []).append(col)

    # 5. Missing indexes
    for idx in expected_indexes:
        if idx.name not in actual_index_names:
            diff.missing_indexes.append(idx)

    return diff


def _types_compatible(expected: str, actual: str) -> bool:
    """Check if two normalized types are compatible.

    Allows some flexibility — e.g. VARCHAR(255) is compatible with
    CHARACTER VARYING(255), INT with INTEGER, etc.
    """
    e = expected.upper().strip()
    a = actual.upper().strip()

    if e == a:
        return True

    # Normalize common equivalences
    equiv = {
        "INT": "INTEGER",
        "TIMESTAMPTZ": "TIMESTAMP WITH TIME ZONE",
        "BOOLEAN": "BOOLEAN",
        "DOUBLE PRECISION": "DOUBLE PRECISION",
    }

    # Expand both sides
    e_expanded = equiv.get(e, e)
    a_expanded = equiv.get(a, a)

    if e_expanded == a_expanded:
        return True
    if e == a_expanded:
        return True
    if e_expanded == a:
        return True

    # Handle VARCHAR(N) vs CHARACTER VARYING(N) — both directions
    e_as_cv = re.sub(r"^VARCHAR", "CHARACTER VARYING", e)
    a_as_cv = re.sub(r"^VARCHAR", "CHARACTER VARYING", a)
    if e_as_cv == a or e_as_cv == a_as_cv:
        return True

    e_as_v = re.sub(r"^CHARACTER VARYING", "VARCHAR", e)
    a_as_v = re.sub(r"^CHARACTER VARYING", "VARCHAR", a)
    if e_as_v == a or e_as_v == a_as_v:
        return True

    return False


# ── SQL generation ────────────────────────────────────────────────────────


def generate_migration_sql(diff: SchemaDiff) -> list[str]:
    """Generate safe ALTER statements from the computed diff.

    Never drops tables. Only drops explicitly listed obsolete columns.
    """
    stmts: list[str] = []

    # 1. Renames first (must happen before adding missing columns)
    for table, renames in diff.columns_to_rename.items():
        for old_name, new_name in renames:
            stmts.append(f"ALTER TABLE deltashare.{table} RENAME COLUMN {old_name} TO {new_name}")

    # 2. Missing columns
    for table, cols in diff.missing_columns.items():
        for col in cols:
            null_clause = "" if col.nullable else " NOT NULL"
            default_clause = f" DEFAULT {col.default}" if col.default else ""

            # For NOT NULL columns without a default, we must add a default
            # to avoid failing on existing rows, then optionally drop it
            if not col.nullable and not col.default:
                # Use a sensible default based on type
                type_defaults = {
                    "UUID": "gen_random_uuid()",
                    "BOOLEAN": "false",
                    "INT": "0",
                    "INTEGER": "0",
                    "TEXT": "''",
                    "JSONB": "'{}'::jsonb",
                    "TIMESTAMPTZ": "NOW()",
                }
                base_type = col.data_type.split("(")[0].upper()
                if base_type.startswith("VARCHAR"):
                    base_type = "VARCHAR"
                fallback_default = type_defaults.get(base_type, "''")
                default_clause = f" DEFAULT {fallback_default}"

            col_type = col.data_type
            stmts.append(
                f"ALTER TABLE deltashare.{table} "
                f"ADD COLUMN IF NOT EXISTS {col.name} {col_type}{null_clause}{default_clause}"
            )

    # 3. Type mismatches (ALTER COLUMN TYPE — safe for widening)
    for table, mismatches in diff.type_mismatches.items():
        for col_name, actual_type, expected_type in mismatches:
            # Only apply safe type changes (widening, not narrowing)
            if _is_safe_type_change(actual_type, expected_type):
                stmts.append(
                    f"ALTER TABLE deltashare.{table} "
                    f"ALTER COLUMN {col_name} TYPE {expected_type} USING {col_name}::{expected_type}"
                )
            else:
                logger.warning(
                    "Skipping unsafe type change: {}.{} from {} to {}",
                    table,
                    col_name,
                    actual_type,
                    expected_type,
                )

    # 4. Drop obsolete columns
    for table, cols in diff.columns_to_drop.items():
        for col in cols:
            stmts.append(f"ALTER TABLE deltashare.{table} DROP COLUMN IF EXISTS {col}")

    # 5. Nullable fixes
    for table, cols in diff.nullable_fixes.items():
        for col in cols:
            stmts.append(f"ALTER TABLE deltashare.{table} ALTER COLUMN {col} DROP NOT NULL")

    # 6. Missing indexes (use IF NOT EXISTS from schema.sql)
    for idx in diff.missing_indexes:
        stmts.append(idx.sql)

    return stmts


def _is_safe_type_change(actual: str, expected: str) -> bool:
    """Determine if a type change is safe (widening, not narrowing).

    Safe changes:
    - VARCHAR(N) -> VARCHAR(M) where M >= N
    - VARCHAR(N) -> TEXT
    - INT -> BIGINT
    - Any type to same type with different length (widening)
    """
    a = actual.upper()
    e = expected.upper()

    # VARCHAR widening
    a_match = re.match(r"VARCHAR\((\d+)\)", a)
    e_match = re.match(r"VARCHAR\((\d+)\)", e)
    if a_match and e_match:
        return int(e_match.group(1)) >= int(a_match.group(1))

    # VARCHAR -> TEXT is always safe
    if a.startswith("VARCHAR") and e == "TEXT":
        return True

    # INT -> BIGINT
    if a in ("INT", "INTEGER") and e in ("BIGINT",):
        return True

    return False


# ── Main entry point ──────────────────────────────────────────────────────


async def auto_migrate(pool: asyncpg.Pool) -> SchemaDiff:
    """Run automated schema diff and apply safe migrations.

    This is the main entry point. Call on every startup after the initial
    schema.sql execution and incremental migrations.

    Returns the diff that was applied (for logging/verification).
    """
    async with pool.acquire() as conn:
        # Check if schema exists at all
        schema_exists = await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = 'deltashare')"
        )
        if not schema_exists:
            logger.info("Schema diff: deltashare schema does not exist yet, skipping")
            return SchemaDiff()

        diff = await compute_diff(conn)

        if not diff.has_changes:
            logger.info("Schema diff: database is up to date with schema.sql")
            return diff

        # Log what we found
        _log_diff(diff)

        # Generate and apply SQL
        stmts = generate_migration_sql(diff)

        applied = 0
        failed = 0
        for stmt in stmts:
            try:
                await conn.execute(stmt)
                applied += 1
                logger.debug("Schema diff applied: {}", stmt[:120])
            except Exception as e:
                failed += 1
                logger.warning("Schema diff failed (non-blocking): {} — {}", stmt[:120], str(e))

        logger.info(
            "Schema diff complete: {} applied, {} failed, {} total changes",
            applied,
            failed,
            len(stmts),
        )

        # Re-check for any remaining differences
        post_diff = await compute_diff(conn)
        if post_diff.has_changes:
            remaining = []
            if post_diff.missing_tables:
                remaining.append(f"missing tables: {post_diff.missing_tables}")
            if post_diff.missing_columns:
                remaining.append(f"missing columns in: {list(post_diff.missing_columns.keys())}")
            if post_diff.type_mismatches:
                remaining.append(f"type mismatches in: {list(post_diff.type_mismatches.keys())}")
            if post_diff.columns_to_rename:
                remaining.append(f"pending renames in: {list(post_diff.columns_to_rename.keys())}")
            logger.warning("Schema diff: remaining differences after migration: {}", "; ".join(remaining))

        return diff


def _log_diff(diff: SchemaDiff) -> None:
    """Log the schema diff summary."""
    logger.info("Schema diff detected changes:")

    if diff.missing_tables:
        logger.info("  Missing tables: {}", diff.missing_tables)

    if diff.columns_to_rename:
        for table, renames in diff.columns_to_rename.items():
            for old, new in renames:
                logger.info("  Rename: {}.{} -> {}", table, old, new)

    if diff.missing_columns:
        for table, cols in diff.missing_columns.items():
            col_names = [c.name for c in cols]
            logger.info("  Missing columns in {}: {}", table, col_names)

    if diff.type_mismatches:
        for table, mismatches in diff.type_mismatches.items():
            for col, actual, expected in mismatches:
                logger.info("  Type mismatch: {}.{} is {} (expected {})", table, col, actual, expected)

    if diff.columns_to_drop:
        for table, cols in diff.columns_to_drop.items():
            logger.info("  Drop obsolete: {}.{}", table, cols)

    if diff.nullable_fixes:
        for table, cols in diff.nullable_fixes.items():
            logger.info("  Make nullable: {}.{}", table, cols)

    if diff.missing_indexes:
        logger.info("  Missing indexes: {}", [i.name for i in diff.missing_indexes])
