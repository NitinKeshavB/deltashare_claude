# D2O Recipient

**Canonical name**: D2O Recipient
**Synonyms (use)**: Databricks-to-Open Recipient
**Synonyms (avoid)**: External Recipient, Open Recipient — neither matches the technical distinction (auth mode, not network position).
**Domain**: Delta Sharing — Recipient subtypes

## Definition
A Recipient that does **not** run Databricks and consumes the Share via the open Delta Sharing protocol (Spark/Python/Power BI clients). Uses `AuthenticationType.TOKEN` and is issued an [Activation Token](activation-token.md) plus an activation URL.

## Business Rules
- Always returns `activation_url` + `bearer_token` on creation; both are emailed once to the Tenant's configurators (when `enable_notifications` is true).
- Supports IP allow-listing via `IpAccessList.allowed_ip_addresses`.
- Token expiry: `9999-12-31T00:00:00Z` is the "Never expires" sentinel; real dates are formatted as "Month DD, YYYY at HH:MM UTC" in emails.
- Token rotation via `PUT /api/recipients/{name}/rotate-tokens`: previous token marked `ROTATED`, a new activation URL is emailed.
- Expiry extension via `PUT /api/recipients/{name}/expiration-time`: updates `token_expires_on`, does not rotate.

## Lifecycle / States
```
(absent) → created → email activation URL (once, per recipient)
        → ips updated ↻
        → token rotated → email new activation URL
        → expiration extended ↻
        → granted on share(s) ↻
        → deleted
```

## Code Locations
| Layer | File / Pattern | Notes |
|-------|---------------|-------|
| Business | `dltshr/recipient.py::create_d2o_recipient()` | |
| Orchestrator | `workflow/orchestrator/recipient_flow.py` | `_emailed_recipients` dedup set, `_sync_activation_token_to_db()` |
| Email | `workflow/email/d2o_notifier.py` | HTML template, per-recipient configurator resolution with fallback |
| Repository | `workflow/db/repository_activation_token.py` | `email_sent`, `emailed_at` flags |
| API | `routes/routes_recipient.py` `POST /api/recipients/d2o/{name}`, `PUT /rotate-tokens`, `PUT /expiration-time` | |

## Related Terms
- [Recipient](recipient.md): parent concept.
- [D2D Recipient](d2d-recipient.md): the alternative subtype.
- [Activation Token](activation-token.md): the credential issued.

## Open Questions
- [ ] What happens if the configurator's email is invalid at rotate-time? Currently logged and no retry.
