# Confluence Documentation for Delta Share API

This directory contains Confluence-ready markdown documentation for the Delta Share API project. The structure follows the confluence-docs-builder hierarchy.

## Page Hierarchy

| File | Page Title | Description |
|------|------------|-------------|
| [01-project-definition.md](01-project-definition.md) | Project Definition | Executive summary, stakeholders, tech stack, dependencies |
| [02-project-architecture.md](02-project-architecture.md) | Project Architecture | System architecture, layers, security, deployment |
| [03-current-state.md](03-current-state.md) | Current State | Implemented features, limitations, integrations |
| [04-future-state.md](04-future-state.md) | Future State | Roadmap, scalability, migration strategies |
| [05-process-flow.md](05-process-flow.md) | Process Flow | Share lifecycle, recipient flows, workflow strategies |
| [06-technical-details.md](06-technical-details.md) | Technical Details | API contracts, status codes, usage examples, Postman |
| [../END_TO_END_AND_NEXT.md](../END_TO_END_AND_NEXT.md) | End-to-End & Next | Tenant → share pack → API journey; pipeline delete vs workflow; near-term roadmap |
| [07-logging-observability.md](07-logging-observability.md) | Logging and Observability | Logging strategy, monitoring, troubleshooting |

## Publishing to Confluence

### Option 1: Manual Copy-Paste

1. Create a parent page in Confluence (e.g., "Delta Share API Documentation")
2. Create child pages for each section
3. Copy markdown content into Confluence editor
4. Confluence supports markdown import; use **Insert** → **Markup** if needed
5. Add labels: `deltashare`, `api`, `databricks`, `fastapi`, `documentation`

### Option 2: Confluence REST API

Use the Confluence REST API to create/update pages programmatically. Convert markdown to Confluence Storage Format (XHTML) if required.

### Option 3: Confluence Markdown Macro

Some Confluence instances support the Markdown macro. Import the `.md` files and wrap in `{markdown}` macro.

## Confluence Formatting Tips

- **Tables:** Render natively in Confluence
- **Code blocks:** Use `{code:language}` macro or Confluence's code block
- **Callouts:** Use `{info}`, `{warning}`, `{tip}` macros for important notes
- **Table of contents:** Add `{toc}` macro on long pages
- **Labels:** Add for discoverability

## Source References

Content is derived from:

- `README.md` - Quick start, API endpoints
- `docs/html/01-project-overview.html` - Architecture, stakeholders
- `api_layer/documentation/DOCUMENTATION.md` - Comprehensive technical docs
- `api_layer/apim_openapi/openapi.json` - OpenAPI spec
- `api_layer/sharepack_templates/` - Share pack YAML structure
- `api_layer/postman_collection/` - Postman setup

## Existing Confluence

- [Enterprise Delta Share Application](https://jlldigitalproductengineering.atlassian.net/wiki/spaces/DP/pages/20491567149/Enterprise+Delta+Share+Application)
- [API Dev Status](https://jlldigitalproductengineering.atlassian.net/wiki/spaces/DP/pages/20587970637/API+Dev+Status)
