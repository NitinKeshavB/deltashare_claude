# D-003: Schema Auto-Migration on Startup

**State**: stable
**Language**: Python 3.12+
**Layer**: Database / Schema

## Intent
On every process startup, compare the expected schema (parsed from `workflow/db/schema.sql`) against the live `information_schema`, then apply **safe ALTERs only** — never drop tables, never silently change types on existing columns.

## When to use
- Always. `DomainDBPool.initialize()` calls `auto_migrate(pool)` unconditionally.

## When NOT to use
- One-off destructive migrations (table drops, type changes, data backfills) — those go through a hand-written migration script + ops review, not the auto-migrator.

## Structure
```
workflow/db/
  ├── schema.sql                # source of truth: 18 deltashare tables
  ├── migrations.py             # bootstrap: raw schema.sql execution if DB is empty
  └── schema_diff.py
        ├── COLUMN_RENAMES = { ("tenants","business_line_name"): "tenant_name", ... }
        ├── COLUMNS_TO_DROP = { ("table","col"), ... }    # legacy-only
        ├── NULLABLE_OVERRIDES = { ("table","col") }      # API-created rows
        └── async auto_migrate(pool):
              expected = parse_schema_sql("schema.sql")
              live = SELECT FROM information_schema.columns WHERE table_schema='deltashare'
              for added in expected - live:
                  ALTER TABLE ... ADD COLUMN ...
              for (table, old_col) in COLUMN_RENAMES:
                  if old_col in live and new_col in expected:
                      ALTER TABLE ... RENAME COLUMN old TO new
              for (table, col) in COLUMNS_TO_DROP if present in live:
                  ALTER TABLE ... DROP COLUMN col
              for drift on existing columns:
                  log WARNING (do not enforce)
```

## Key invariants
- [ ] **Never** drops a table — only columns explicitly listed in `COLUMNS_TO_DROP`.
- [ ] **Never** changes a column type on a live column — drift is logged, not altered.
- [ ] Renames are explicit, not heuristic — every rename is a hard-coded `(table, old_col) → new_col` entry.
- [ ] New columns are added via `ALTER TABLE ... ADD COLUMN`; if NOT NULL is desired, the column must also appear in `NULLABLE_OVERRIDES` or carry a `DEFAULT`.
- [ ] Runs on **every** startup — idempotent.
- [ ] Failure to migrate raises and aborts startup (Azure restarts).

## Example (minimal)
```python
async def initialize(self):
    self.pool = await asyncpg.create_pool(self.connection_string)
    await migrations.bootstrap(self.pool)        # creates tables if missing
    await schema_diff.auto_migrate(self.pool)    # applies safe ALTERs
```

## Test strategy
- Run against a fresh DB → bootstrap creates all 18 tables, no ALTERs needed.
- Run against a DB with a missing column → assert `ADD COLUMN` is issued.
- Run against a DB with the old column name (per `COLUMN_RENAMES`) → assert `RENAME COLUMN` is issued.
- Verify no DROP TABLE ever appears in the issued statements.

## Related patterns
- D-001 SCD Type 2 Repository (the schema being maintained).
- D-002 Repository Pattern over asyncpg.
