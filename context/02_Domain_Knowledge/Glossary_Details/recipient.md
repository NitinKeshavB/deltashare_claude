# Recipient

**Canonical name**: Recipient
**Synonyms (use)**: —
**Synonyms (avoid)**: Consumer, Client, Subscriber — all overloaded by other domains (OAuth, marketing, billing).
**Domain**: Delta Sharing — Core

## Definition
An entity granted access to one or more Shares. Every Recipient is exactly one of two types: **D2D** (uses Databricks) or **D2O** (does not use Databricks). The Recipient itself is a Unity Catalog object; the share-recipient grant is recorded by `update_permissions()`.

## Business Rules
- A Recipient is always typed `D2D` or `D2O`. The type is immutable after creation.
- D2D Recipients require `data_recipient_global_metastore_id` in the form `cloud:region:uuid`.
- D2O Recipients receive an [Activation Token](activation-token.md) (bearer); D2D Recipients do **not**.
- Only D2O Recipients support IP access lists. Setting `allowed_ip_addresses` on a D2D Recipient → error.
- Recipient names are case-sensitive in Databricks; the DB layer uses case-insensitive matching for cross-share lookups.

## Lifecycle / States
```
(absent) → created (D2D or D2O)
        → ips updated (D2O only) ↻
        → tokens rotated (D2O only) ↻
        → expiration extended (D2O only) ↻
        → granted on share(s) ↻
        → revoked from share(s) ↻
        → deleted → soft-deleted DB row
```

## Code Locations
| Layer | File / Pattern | Notes |
|-------|---------------|-------|
| Database | `workflow/db/schema.sql` (`deltashare.recipients`, `recipient_activation_tokens`) | SCD2 |
| Repository | `workflow/db/repository_recipient.py`, `repository_activation_token.py` | |
| Business | `dltshr/recipient.py` | D2D / D2O branching in `create_*_recipient()` |
| Orchestrator | `workflow/orchestrator/recipient_flow.py` | |
| API | `routes/routes_recipient.py` | Includes `rotate_tokens` and `expiration_time` for D2O |

## Related Terms
- [D2D Recipient](d2d-recipient.md), [D2O Recipient](d2o-recipient.md): the two type variants.
- [Activation Token](activation-token.md): D2O-only credential.
- [Share](share.md): what a Recipient is granted on.

## Open Questions
- [ ] How to handle Recipient type upgrade (D2O → D2D after onboarding) — current rule is immutable.
