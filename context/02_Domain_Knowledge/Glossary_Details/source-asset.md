# Source Asset

**Canonical name**: Source Asset
**Synonyms (use)**: Source Table, Source Schema (when emphasising tier)
**Synonyms (avoid)**: Origin, Input — too generic.
**Domain**: Workflow — Pipelines & Jobs

## Definition
The upstream Databricks object that a Pipeline or Job reads from. May be 3-tier (`catalog.schema.table`) or 2-tier (`catalog.schema`) for schema-level sources. Schema-level Source Assets auto-discover all member objects at provisioning time.

## Business Rules
- **Source Assets are NEVER attached to a Share** — only [Target Assets](target-asset.md) are. This is a compliance rule, enforced by:
  - The deferral guard (extracts pipeline + job `source_asset` entries, including 2-tier sources expanded to their 3-tier members via prefix matching).
  - Case-insensitive scrub in `_removed_targets_by_share`.
  - Databricks re-read before persist (`_refresh_share_assets_from_databricks()`).
- 2-tier sources require `delete_all: true` for schema-level removal in DELETE strategy.
- Source Assets are immutable on UPDATE for both Jobs and Pipelines.
- Pipelines require CDF (Change Data Feed) enabled on the source. Jobs do not.

## Lifecycle / States
```
(declared in YAML) → validated against Databricks (existence check)
                  → [schema-level] expanded into member objects
                  → consumed by Pipeline / Job
                  → removed (DELETE strategy or `share_assets_to_remove`)
```

## Code Locations
| Layer | Pattern / File | Notes |
|-------|---------------|-------|
| Validation | `workflow/orchestrator/share_flow.py` | Source-asset pre-flight existence check |
| Expansion | `workflow/parsers/parser_factory.py::expand_schema_jobs_at_upload()` | 2-tier → 3-tier members |
| Removal | `workflow/orchestrator/pipeline_flow.py::delete_pipelines_for_removed_assets`, `job_flow.py::delete_jobs_for_removed_assets` | Two-phase matching (B-012) |

## Related Terms
- [Target Asset](target-asset.md): the corresponding write destination.
- [Pipeline](pipeline.md), [Job](job.md): consumers.

## Open Questions
- [ ] None.
