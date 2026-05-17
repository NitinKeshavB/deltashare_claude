# Approver Status

**Canonical name**: Approver Status
**Synonyms (use)**: —
**Synonyms (avoid)**: Verdict, Decision
**Domain**: Workflow — Approvals

## Definition
The approval decision attached to a Request (an approval-workflow record in `deltashare.requests` created per Share Pack). Enum lives in `workflow/enums.py::ApproverStatus`:

- `approved`
- `declined`
- `request_more_info`
- `pending` (default)

## Business Rules
- Stored as a lowercase string (enum is `str, Enum`).
- A Request transitions from `pending` to a terminal value when the approver acts.
- Email notifications are sent for `APPROVAL_REQUIRED` events via `workflow/email/sharepack_notifier.py` (gated on `enable_notifications`).

## Lifecycle / States
```
pending → approved
       → declined
       → request_more_info → (back to pending after info supplied) → ...
```

## Code Locations
| Layer | File | Notes |
|-------|------|-------|
| Enum | `workflow/enums.py::ApproverStatus` | |
| Repository | `workflow/db/repository_request.py` | |

## Related Terms
- [Share Pack](share-pack.md), [Project](project.md).

## Open Questions
- [ ] None.
