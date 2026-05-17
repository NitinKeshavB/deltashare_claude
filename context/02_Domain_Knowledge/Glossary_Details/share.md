# Share

**Canonical name**: Share
**Synonyms (use)**: Delta Share
**Synonyms (avoid)**: Dataset, Bundle, Export — these collide with unrelated Databricks concepts.
**Domain**: Delta Sharing — Core

## Definition
A named collection of Databricks Data Objects (tables, views, schemas) exposed to one or more Recipients via Delta Sharing. The Share itself is a Unity Catalog object; Recipients are granted `SELECT` on the Share rather than on the underlying tables.

## Business Rules
- A Share contains **only Target Assets** — Source Assets are NEVER attached. (Compliance rule enforced by `share_flow.py` and the deferral guard.)
- A Share can be referenced by zero or more Pipelines and zero or more Jobs; the same source can be writing to many shares' targets.
- Adding a Data Object uses `SharedDataObjectUpdateAction.ADD`; removing uses `REMOVE`. Wrong object type (TABLE vs VIEW) silently fails — classification reads the actual share via `_classify_assets_for_revoke()` before revoking.
- Share assets are re-read from Databricks via `_refresh_share_assets_from_databricks()` before each persist to avoid dropping intermediate state.

## Lifecycle / States
```
(absent) → created (NEW share pack)
        → assets added (ADD)
        → recipient(s) granted SELECT
        → assets removed (REMOVE) ↻
        → deleted (DELETE share pack) → soft-deleted DB row
```

## Code Locations
| Layer | File / Pattern | Notes |
|-------|---------------|-------|
| Database | `workflow/db/schema.sql` (`deltashare.shares`, `deltashare.share_assets`) | SCD2; share_assets is the list of attached Data Objects |
| Repository | `workflow/db/repository_share.py` | `remove_share_asset_fqn_case_insensitive()` is the canonical removal helper |
| Business | `dltshr/share.py` | SDK wrapper over `w_client.shares` |
| Orchestrator | `workflow/orchestrator/share_flow.py` | Drives `ensure_shares`; collects `removed_assets_per_share` |
| API | `routes/routes_share.py` | CRUD + add/remove data objects + recipient grants |

## Related Terms
- [Data Object](data-object.md): the unit attached to a Share.
- [Recipient](recipient.md): the grantee on a Share.
- [Source Asset](source-asset.md) / [Target Asset](target-asset.md): only targets attach to shares.
- [Pipeline](pipeline.md) / [Job](job.md): produce the targets attached to shares.

## Open Questions
- [ ] Versioning/snapshotting of share contents — currently relies on SCD2 history of `share_assets`; no Databricks-side share version snapshot stored.
