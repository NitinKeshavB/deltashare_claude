# Delta Share API - Future State

**Labels:** deltashare, api, roadmap, future-state

---

## Planned Features and Enhancements

### Phase 2 - Frontend

- **Framework:** Next.js 14+ with React 18+
- **UI Library:** shadcn/ui components
- **Styling:** Tailwind CSS
- **Location:** `web/` directory at repository root

### MCP Integration

- Expose Delta Share API as MCP tools for Cursor and other AI agents
- OpenAPI-driven MCP server option (Databricks AI Dev Kit patterns already used in-repo for development)

### Documentation and operator experience

- Keep [END_TO_END_AND_NEXT.md](../END_TO_END_AND_NEXT.md), OpenAPI (`make generate-openapi`), and Postman collections aligned with route behavior
- Optional: UC `DROP TABLE` symmetry for REST pipeline delete (today workflow DELETE may use `uc_target_guard` separately)

---

## Roadmap Timeline (rolling)

| Horizon | Focus | Examples |
|---------|-------|----------|
| **Near term** | Phase 2 UI + docs | Next.js operator surfaces in `web/`; status and read-heavy flows first |
| **Mid term** | Integration & governance | Deeper ServiceNow/JIRA hooks, RBAC where APIM + Entra leave gaps |
| **Longer term** | Scale & analytics | Cost/usage dashboards, multi-region operational playbooks |

*Historical quarter rows (2024) were retired; treat the table above as the living view.*

---

## Scalability Plans

| Environment | Min Capacity | Max Capacity | Size |
|-------------|--------------|--------------|------|
| dev | 1 | 2 | P1V2 |
| uat | 2 | 3 | P2V2 |
| prd | 1 | 2 | P2V2 |

### Auto-Scale Configuration

- **aspAutoscaleSettings** in apilayer_config.json
- Capacity-based scaling (min/max/default capacity)

---

## Migration Strategies

- **Breaking Changes:** API versioning via `/api/v1/` prefix
- **Workflow:** Rollback on failure when provisioning steps fail
- **Database:** SCD Type 2 for full historical tracking

---

## Success Metrics and KPIs

| Metric | Target | Current |
|--------|--------|---------|
| API Performance | <200ms | ~150ms |
| System Availability | 99.9% | 99.95% |
| Error Rate | <1% | 0.3% |
| User Adoption | 50+ shares/month | 75+ shares/month |

---

**Document Version:** 1.1 | **Last Updated:** 2026-04-09
