<!-- ═══════════════════════════════════════════════════════════
     GLOSSARY DETAIL ENTRY TEMPLATE
     Instructions: copy this file, rename to {term-slug}.md,
                   and fill in all sections.
     ════════════════════════════════════════════════════════ -->

# {Term Name}

**Canonical name**: {Term Name}  
**Synonyms (use)**: {acceptable alternative}  
**Synonyms (avoid)**: {wrong term — explain why avoided}  
**Domain**: {Business Domain or Subdomain}

## Definition
{2-4 sentence business definition. What is it? What does it do? Who uses it?}

## Business Rules
- {Rule 1: always/never/must/shall}
- {Rule 2}

## Lifecycle / States
```
{State A} → {State B} → {State C}
         ↑
    (rollback condition)
```

## Code Locations
| Layer | File / Pattern | Notes |
|-------|---------------|-------|
| Database | `{schema/tables/*.sql}` | Primary table |
| Business | `{business-layer/...}` | Entity class |
| API | `{Web/Controllers/...}` | Endpoint |
| UI | `{Frontend/...}` | Component |

## Related Terms
- {RelatedTerm1}: {relationship}
- {RelatedTerm2}: {relationship}

## Open Questions
- [ ] {Unresolved business rule or edge case}
