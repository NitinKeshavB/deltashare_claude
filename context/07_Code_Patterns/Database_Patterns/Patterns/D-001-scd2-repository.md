# D-001: SCD Type 2 Repository

**State**: stable
**Language**: Python 3.12+
**Layer**: Database / Persistence

## Intent
Every mutable domain entity is stored as an SCD Type 2 history — full version trail, no destructive updates, soft-delete via flag. Implemented centrally in `workflow/db/scd2.py` and consumed by every `repository_*.py` module.

## When to use
- All 14 mutable domain tables: `tenants`, `tenant_regions`, `tenant_packs`, `projects`, `users`, `ad_groups`, `databricks_objects`, `share_packs`, `requests`, `recipients`, `recipient_activation_tokens`, `shares`, `pipelines`, `jobs`.

## When NOT to use
- The 4 append-only event tables: `job_metrics`, `project_costs`, `sync_jobs`, `notifications` — these are write-once, no versioning.
- Intermediate progress writes — see [D-004 In-Place Status Update](D-004-in-place-status-update.md).

## Structure
Every SCD2 table carries:

| Column | Type | Purpose |
|--------|------|---------|
| `id` | UUID | Primary key (new per version) |
| `{entity}_id` | UUID | Stable business key |
| `effective_from` | TIMESTAMPTZ | Version start |
| `effective_to` | TIMESTAMPTZ | Version end (sentinel = far future for current) |
| `is_current` | BOOLEAN | True for active version |
| `version` | INTEGER | Incremented per entity |
| `is_deleted` | BOOLEAN | Soft-delete flag |
| `created_by` | TEXT | Who made the change |

Write path:
```
upsert(payload):
    current = SELECT WHERE entity_id=? AND is_current=true
    if current and payload == current.payload:
        return current               # change-detection: no new version
    new_id = uuid4()
    INSERT new version (is_current=true, version=current.version + 1)
    UPDATE current SET is_current=false, effective_to=now()
```

## Key invariants
- [ ] Change-detection: identical payload → no new row written.
- [ ] One and only one row per `{entity}_id` has `is_current=true` (unless soft-deleted; the deleted row is itself a new version).
- [ ] Soft-delete sets `is_deleted=true` on a **new** version, not the existing row.
- [ ] Cross-share lookups (e.g., target collision) consider both `is_current=true` AND soft-deleted history — previously-managed targets are reusable, not blocked.
- [ ] `created_by` is filled with the request user / system actor — never NULL.

## Example (minimal)
```python
# repository_share.py
async def upsert(pool, share: Share, actor: str):
    async with pool.acquire() as conn:
        cur = await conn.fetchrow(
            "SELECT id, payload, version FROM deltashare.shares WHERE share_id=$1 AND is_current=true",
            share.share_id,
        )
        if cur and serialize(share) == cur["payload"]:
            return cur["id"]
        new_id = uuid4()
        async with conn.transaction():
            if cur:
                await conn.execute(
                    "UPDATE deltashare.shares SET is_current=false, effective_to=now() WHERE id=$1",
                    cur["id"],
                )
            await conn.execute(
                "INSERT INTO deltashare.shares (id, share_id, payload, version, is_current, effective_from, created_by) "
                "VALUES ($1,$2,$3,$4,true,now(),$5)",
                new_id, share.share_id, serialize(share),
                (cur["version"] + 1 if cur else 1), actor,
            )
        return new_id
```

## Test strategy
- Insert then re-upsert identical payload → assert no new row.
- Insert, mutate, upsert → assert two versions with `is_current` flipped.
- Soft-delete → assert new version with `is_deleted=true` and previous version unchanged.

## Related patterns
- D-002 Repository Pattern over asyncpg.
- D-003 Schema Auto-Migration on Startup.
- D-004 In-Place Status Update (the exception).
- B-005 Deferred DB Writes (the caller).
