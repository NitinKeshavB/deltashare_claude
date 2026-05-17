# Activation Token

**Canonical name**: Activation Token
**Synonyms (use)**: —
**Synonyms (avoid)**: API Key, Credential — collide with broader auth concepts.
**Domain**: Delta Sharing — D2O

## Definition
The bearer token issued by Databricks to a [D2O Recipient](d2o-recipient.md) for Delta Sharing access. The full token lifecycle (create → rotate → extend expiry → email) is tracked in `deltashare.recipient_activation_tokens`.

## Business Rules
- Created automatically when a D2O Recipient is provisioned.
- Rotation (`PUT /api/recipients/{name}/rotate-tokens`): new version created, previous version flagged `ROTATED`, new activation URL emailed.
- Expiry extension (`PUT /api/recipients/{name}/expiration-time`): updates `token_expires_on`; does **not** rotate.
- **One email per recipient** per event — dedup via `_emailed_recipients` set.
- Email reads activation URL + token expiry from the **persisted DB record** (not the in-memory `token_entry`).
- **Case-insensitive D2O check**: `str(_recipient_type).upper() == "D2O"`.
- **Per-recipient configurator emails**: matched by `recipient_name`, fallback to first available.
- **Expiry display**: `9999-12-31` sentinel → "Never expires"; real dates → "Month DD, YYYY at HH:MM UTC".
- Email tracking: `email_sent`, `emailed_at` columns updated after successful send.

## Lifecycle / States
```
created → emailed (once) → active → rotated (new version) → ROTATED
                                  → expired (token_expires_on past)
                                  → expiry extended (no rotation) ↻
                                  → deleted with recipient
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Repository | `workflow/db/repository_activation_token.py` | |
| Orchestrator | `workflow/orchestrator/recipient_flow.py` | `_sync_activation_token_to_db()`, `_sync_activation_token_expiry_extension_to_db()` |
| Email | `workflow/email/d2o_notifier.py` | |
| API | `routes/routes_recipient.py` (`rotate_tokens`, `expiration_time`) | |
| Schema | `deltashare.recipient_activation_tokens` | |

## Related Terms
- [D2O Recipient](d2o-recipient.md), [Recipient](recipient.md).

## Open Questions
- [ ] Retry policy for email send failures — currently no retry.
