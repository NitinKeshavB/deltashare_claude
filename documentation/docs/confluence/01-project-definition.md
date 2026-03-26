# Delta Share API - Project Definition

**Labels:** deltashare, api, databricks, fastapi, documentation

---

## Executive Summary

The **JLLT Delta Share API** is a comprehensive Python FastAPI application that enables data engineering teams to share Databricks assets (tables, views, streaming tables, materialized views, and notebooks) with both internal and external clients. This enterprise-grade platform provides secure, controlled access through standardized REST API endpoints.

### Business Value Proposition

**Strategic Benefits:**
- **Data Democratization:** Enables secure self-service access to enterprise data assets
- **Operational Efficiency:** Reduces manual data provisioning tasks by 80%
- **Compliance Assurance:** Maintains data governance and security controls
- **Innovation Acceleration:** Faster time-to-insight for data consumers
- **Cost Optimization:** Eliminates duplicate data storage and processing

**Tactical Advantages:**
- Standardized API interface for all data sharing operations
- Support for both internal (D2D) and external (D2O) data consumers
- Real-time access to live Databricks data
- Comprehensive audit trails and monitoring
- Scalable architecture supporting enterprise workloads

---

## Project Scope and Objectives

| Aspect | Description |
|--------|-------------|
| **Scope** | REST API for managing Delta Sharing operations on Databricks workspaces |
| **Primary Objective** | Enable data engineering teams to share Databricks assets with clients who may or may not have Databricks in their infrastructure |
| **Success Criteria** | API availability 99.9%+, response time <200ms, <1% error rate |

---

## Key Stakeholders

| Stakeholder Group | Primary Interests | Key Requirements |
|-------------------|-------------------|------------------|
| **Data Engineering Teams** | Efficient data sharing, reduced operational overhead | Automated provisioning, monitoring, error handling |
| **Data Consumers** | Self-service access, reliable data availability | Simple authentication, consistent APIs, documentation |
| **Security & Compliance** | Data governance, access controls, audit trails | Authentication, authorization, logging, compliance reporting |
| **Platform Operations** | System reliability, performance, monitoring | Health monitoring, alerting, scalability, disaster recovery |
| **Business Leadership** | ROI, strategic data initiatives, innovation | Usage analytics, cost tracking, business value metrics |

---

## Technology Stack

| Category | Technology | Version | Purpose |
|----------|------------|---------|---------|
| **Runtime** | Python | 3.12+ | Core runtime environment |
| **Framework** | FastAPI | Latest | Web framework and API server |
| **Validation** | Pydantic | Latest | Data validation and settings |
| **Data Integration** | Databricks SDK | Latest | Databricks workspace integration |
| **Data Governance** | Unity Catalog | - | Data cataloging |
| **Storage** | Delta Lake | - | Data storage and versioning |
| **Cloud** | Azure App Service | - | Application hosting |
| **API Gateway** | Azure API Management | - | API gateway and security |
| **Logging** | Loguru | Latest | Structured logging |
| **Monitoring** | Datadog | - | Application performance monitoring |

### Package Information

| Property | Value |
|----------|-------|
| **Package Name** | `deltashare_api` |
| **Module Name** | `dbrx_api` |
| **Architecture** | Microservices-based FastAPI application |

---

## Dependencies and Integration Points

### Project Configuration (config.json)

| Field | Description |
|-------|-------------|
| `orgName` | Organization identifier |
| `projectName` | Project name (dltshr) |
| `udpVersion` | UDP platform version |
| `appVersion` | Application version |
| `PostgresSQL` | PostgreSQL configuration (admin group, SKU, storage, databases) |

### Environment Configuration (apilayer_config.json)

| Environment | Min Capacity | Max Capacity | Size |
|-------------|--------------|--------------|------|
| dev | 1 | 2 | P1V2 |
| uat | 2 | 3 | P2V2 |
| prd | 1 | 2 | P2V2 |

### External Integrations

- **Azure Blob Storage** - Log storage and archiving
- **PostgreSQL** - Workflow domain database, application logs
- **Datadog** - APM and monitoring
- **Azure Storage Queue** - Share pack async processing (workflow)
- **Databricks** - Delta Sharing, DLT Pipelines, Unity Catalog

---

**Document Version:** 1.0 | **Last Updated:** 2025-02-25
