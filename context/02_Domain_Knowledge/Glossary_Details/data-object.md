# Data Object

**Canonical name**: Data Object
**Synonyms (use)**: Shared Data Object (when discussing items already attached to a Share)
**Synonyms (avoid)**: Asset (overloaded — could mean Source / Target / data-object), Entity (collides with domain layer).
**Domain**: Delta Sharing — Core

## Definition
A Databricks Unity Catalog object that can be added to a Share. Object types are `TABLE`, `VIEW`, and `SCHEMA`. **Streaming Tables** and **Materialized Views** are TABLE-typed for Delta Sharing purposes — even though they are first-class Databricks concepts. Schema-level sharing implicitly exposes all member tables.

## Business Rules
- All Data Objects on a Share are 3-tier FQNs: `catalog.schema.object`. Schema-level entries are 2-tier: `catalog.schema`.
- Object type **must match reality** when issuing `SharedDataObjectUpdateAction.REMOVE`; reading the actual Share via `_classify_assets_for_revoke()` prevents silent revoke failures.
- A Data Object attached to a Share is ALWAYS a Target Asset — never a Source Asset (compliance rule).
- Case-insensitive matching for all scrub/filter operations.

## Lifecycle / States
```
(not on share) → ADD → on share
              → UPDATE properties ↻
              → REMOVE → off share
```

## Code Locations
| Layer | File / Pattern | Notes |
|-------|---------------|-------|
| Business | `dltshr/share.py` `add_data_objects()`, `remove_data_objects()` | Use `SharedDataObject` + `SharedDataObjectUpdate` from `databricks.sdk` |
| Orchestrator | `workflow/orchestrator/share_flow.py` | Source-asset filtering before ADD |
| SDK types | `databricks.sdk.SharedDataObjectDataObjectType` | TABLE / VIEW / SCHEMA |

## Related Terms
- [Share](share.md): container.
- [Target Asset](target-asset.md): allowed value on a Share.
- [Source Asset](source-asset.md): forbidden on a Share.

## Open Questions
- [ ] Notebooks are listed in the project's stated scope but currently treated as out-of-scope for Data Object management in code.
