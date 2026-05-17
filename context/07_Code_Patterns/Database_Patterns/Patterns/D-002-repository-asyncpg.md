# D-002: Repository Pattern over asyncpg

**State**: stable
**Language**: Python 3.12+
**Layer**: Database / Persistence

## Intent
Provide a thin, per-table repository that hides asyncpg connection acquisition and parameterised SQL behind named methods. **No ORM** — raw SQL is the lingua franca.

## When to use
- Every domain table has exactly one `repository_*.py` module.

## When NOT to use
- Cross-table reports / ad-hoc queries that span 3+ tables — keep those in a dedicated query module rather than stretching a single repository.
- Tests that need to seed many rows fast — go via raw asyncpg in the fixture.

## Structure
```
workflow/db/
  ├── pool.py
  │     └── DomainDBPool
  │           ├── __init__(connection_string)
  │           ├── async initialize()       # builds asyncpg.Pool, runs schema_diff.auto_migrate
  │           ├── acquire()                # context manager → connection
  │           └── async close()
  ├── repository_base.py
  │     └── RepositoryBase                 # shared helpers (serialize JSONB, build WHERE, etc.)
  └── repository_<entity>.py               # one file per table
        ├── async upsert(pool, payload, actor) → uuid     # SCD2 (D-001)
        ├── async get_current(pool, key) → Row | None
        ├── async list_active(pool, filter_kwargs) → list[Row]
        └── async soft_delete(pool, key, actor) → None
```

## Key invariants
- [ ] **All** SQL is parameterised (`$1`, `$2`, …) — no f-strings, no `format`, no string concat.
- [ ] Connections are acquired via `async with pool.acquire() as conn`, never long-held.
- [ ] Multi-statement writes are wrapped in `async with conn.transaction()`.
- [ ] Repository methods are awaitable — never call from sync code without `asyncio.run`.
- [ ] All domain tables live in the `deltashare` schema; queries are fully-qualified (`deltashare.shares`).
- [ ] Case-insensitive matching for cross-share lookups: use `LOWER(...) = LOWER($1)` or DB-side `CITEXT` — see `remove_share_asset_fqn_case_insensitive()` for canonical helper.

## Example (minimal)
```python
# repository_pipeline.py
class PipelineRepository(RepositoryBase):
    async def list_by_source(self, pool, share_id: UUID, source_table: str):
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM deltashare.pipelines "
                "WHERE share_id=$1 AND LOWER(source_table)=LOWER($2) "
                "AND is_current=true AND is_deleted=false",
                share_id, source_table,
            )
            return [dict(r) for r in rows]
```

## Test strategy
- Per-method tests using an Azurite/PostgreSQL container (or `pytest-asyncio` with a transactional rollback fixture).
- Assert SCD2 invariants ([D-001](D-001-scd2-repository.md)) after every write.

## Related patterns
- D-001 SCD Type 2 Repository.
- D-003 Schema Auto-Migration.
- B-005 Deferred DB Writes (the typical caller).
