# B-010: SendGrid Email Notification Service

**State**: stable
**Language**: Python 3.12+
**Layer**: Notifications

## Intent
Send transactional emails via SendGrid for three event classes — Tenant onboarding warnings, Share Pack provisioning warnings/failures, and D2O Activation URL delivery — using HTML templates with JLL branding. Persist every send to `deltashare.notifications` for audit.

## When to use
- Anywhere `settings.enable_notifications` is true AND `settings.sendgrid_api_key` is set.

## When NOT to use
- Disable both flags in test/dev to avoid surprise mail.
- Operational alerts (logs/oncall) — those go through Splunk / Datadog.

## Structure
```
workflow/email/
  ├── email_service.py        # low-level: build HTML, call SendGrid API, persist record
  ├── sharepack_notifier.py   # share pack warnings/failures → requestor + configurators
  └── d2o_notifier.py         # D2O activation URL → configurators
```

## Key invariants
- [ ] Email is gated **dually**: `enable_notifications=True` AND `sendgrid_api_key` set.
- [ ] Tenant onboarding emails go out only on **warnings/failures**, never on full success.
- [ ] Share Pack emails go to requestor + configurators on warnings/failures.
- [ ] D2O activation URL email goes to per-recipient configurators (fallback: first available); **one email per recipient** via the `_emailed_recipients` dedup set.
- [ ] Activation URL + expiry are read from the **persisted DB record**, never from in-memory state.
- [ ] Expiry display: `9999-12-31` → "Never expires"; real dates → "Month DD, YYYY at HH:MM UTC".
- [ ] Every send persists a row to `deltashare.notifications`; for activation tokens, `email_sent`/`emailed_at` is also updated.

## Example (minimal)
```python
# d2o_notifier.py
async def notify_activation_url(pool, recipient_name: str):
    token_row = await activation_repo.get_current(pool, recipient_name)
    configurators = await tenant_repo.get_configurators(pool, token_row.tenant_id, recipient_name)
    if not configurators:
        configurators = await tenant_repo.get_configurators(pool, token_row.tenant_id, None)
    expiry_str = ("Never expires" if token_row.token_expires_on.year == 9999
                  else token_row.token_expires_on.strftime("%B %d, %Y at %H:%M UTC"))
    html = render_activation_email(token_row.activation_url, expiry_str)
    await email_service.send(to=configurators, subject="...", html=html, notification_type="D2O_ACTIVATION")
    await activation_repo.mark_emailed(pool, token_row.id)
```

## Test strategy
- Mock SendGrid client; assert call args (recipients, subject, HTML contains activation URL, expiry).
- Test dedup: invoke `notify_activation_url` twice in the same run; assert SendGrid called once.
- Test expiry sentinel handling.

## Related patterns
- B-007 Databricks-First Sync (the D2O sync helper triggers `notify_activation_url`).
- D-004 In-Place Status Update (email events also use in-place writes for the `emailed_at` field).
