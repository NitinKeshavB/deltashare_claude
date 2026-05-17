# Share Pack

**Canonical name**: Share Pack
**Synonyms (use)**: Sharepack (one word, in code symbols and queue names)
**Synonyms (avoid)**: Manifest, Bundle, Spec
**Domain**: Workflow — Provisioning

## Definition
A YAML or Excel configuration that declares the recipients, shares, pipelines, and/or jobs to provision as a single transactional unit. Uploaded via `POST /api/workflow/sharepack/upload_and_validate`, queued for async processing, and tracked in `deltashare.share_packs` with a [Share Pack Status](sharepack-status.md).

## Business Rules
- Requires the Tenant to be onboarded first; fails with a descriptive error if absent.
- `metadata.workspace_url` MUST match the whitelisted URL registered for the Tenant's region (no `X-Workspace-URL` header is read for this endpoint).
- Workspace URL validation is fail-fast: it runs **before** strategy detection.
- Composition is flexible: recipients-only, shares-only, pipelines-only, jobs-only, jobs + pipelines on the same share (mutually exclusive per asset), or all together.
- All three [Strategy](strategy.md) variants (NEW, UPDATE, DELETE) reuse the same Deferred-DB-Writes + Centralized-Rollback pattern.
- Only 8 metadata fields are required: `requestor`, `tenant`, `project_name`, `strategy`, `delta_share_region`, `workspace_url`, `approver_status`, `servicenow`.

## Lifecycle / States
```
upload → validate (workspace match → schema → strategy)
       → enqueue
       → consume (worker) → orchestrate
       → COMPLETED / COMPLETED_WITH_WARNINGS / FAILED / VALIDATION_FAILED
       → email summary (warnings + failures only)
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| API | `routes/routes_workflow.py` | `POST /upload_and_validate`, `GET /{id}/status` |
| Parser | `workflow/parsers/parser_factory.py`, `yaml_parser.py`, `excel_parser.py` | Format detection; schema expansion |
| Strategy | `workflow/validators/strategy_detector.py` | |
| Orchestrator | `workflow/orchestrator/provisioning.py` (NEW), `provisioning_update.py`, `provisioning_delete.py` | |
| Queue | `workflow/queue/queue_client.py`, `queue_consumer.py` | |
| Repository | `workflow/db/repository_share_pack.py` | |

## Related Terms
- [Strategy](strategy.md): drives orchestrator selection.
- [Share Pack Status](sharepack-status.md): lifecycle states.
- [Tenant Pack](tenant-pack.md): prerequisite onboarding artifact.
- [Deferred DB Writes](deferred-db-writes.md): persistence model.

## Open Questions
- [ ] Partial-success semantics for DELETE on cross-share resources — currently soft-deletes the row in the calling share only.
