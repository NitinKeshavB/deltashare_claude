# D2D Recipient

**Canonical name**: D2D Recipient
**Synonyms (use)**: Databricks-to-Databricks Recipient
**Synonyms (avoid)**: Internal Recipient, B2B Recipient — neither matches the technical distinction (authentication mode, not org boundary).
**Domain**: Delta Sharing — Recipient subtypes

## Definition
A Recipient that runs Databricks and consumes the Share through Databricks itself. Uses `AuthenticationType.DATABRICKS` and requires a stable identifier for the consuming workspace's metastore (`data_recipient_global_metastore_id`).

## Business Rules
- `data_recipient_global_metastore_id` MUST be in the form `cloud:region:uuid` (e.g. `aws:us-east-1:abc123-...`).
- IP allow-lists are **not** supported — the SDK rejects `allowed_ip_addresses` for `DATABRICKS` auth.
- No Activation Token is issued.
- The receiving workspace must be on the same cloud sharing region as the producer for unauthenticated cross-region transfer to work.

## Lifecycle / States
```
(absent) → created (metastore_id required)
        → granted on share(s) ↻
        → revoked / deleted
```

## Code Locations
| Layer | File / Pattern | Notes |
|-------|---------------|-------|
| Business | `dltshr/recipient.py::create_d2d_recipient()` | Validates metastore ID format |
| API | `routes/routes_recipient.py` `POST /api/recipients/d2d/{name}` | |
| Schema | `schemas/schemas.py` (D2DRecipient request model) | |

## Related Terms
- [Recipient](recipient.md): parent concept.
- [D2O Recipient](d2o-recipient.md): the alternative subtype.

## Open Questions
- [ ] None.
