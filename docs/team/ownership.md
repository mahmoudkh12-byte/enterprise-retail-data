# Team Ownership & Handoffs

This document records active implementation ownership for the current project plan.

## Active owners
| Owner | Workstream | Accountabilities |
|---|---|---|
| Mahmoud | Platform & Source Systems | Synapse platform setup, access and permissions, new contract coordination, master data and ERP/CDC integration, Delta MERGE strategy, SQL serving strategy, COPY INTO when justified, reconciliation, architecture documentation, and final technical demo. |
| Eman | Ingestion & Orchestration | Airflow, POS batch ingestion, FX and weather API ingestion, reusable ingestion loader, landing/Bronze ingestion, retries, schedules, SLAs, and environment configuration. |
| Wedad | Streaming, Lakehouse & Quality | Shared Spark/Delta utilities, online-event streaming, event-time handling, watermarks/windows/sessions, checkpoints and restart behavior, Silver/Gold processing, quality gates and quarantine, quality evidence, and Delta maintenance. |
| Habiba | dbt, KPIs & Analytics | Online-event simulator and handoff to Wedad, dbt-synapse, staging/intermediate/marts, dimensional model, KPIs, snapshots, macros, tests, exposures, documentation, and lineage. |

## Team availability
Ahmed and Hamed remain team members. Their previous implementation assignments are not active in the current delivery plan because of availability constraints. Reassign their former tasks to the active owners above; do not remove required source entities or tables merely because an earlier assignee is unavailable.

## Key handoffs
1. Mahmoud defines platform conventions, source expectations, access, and new contract boundaries.
2. Eman lands POS, FX, and weather data and coordinates ingestion conventions with Mahmoud.
3. Habiba builds the online-event simulator and hands its event output/schema to Wedad.
4. Wedad owns online streaming/processing and lakehouse quality controls.
5. Mahmoud owns ERP/CDC integration and coordinates Gold-to-SQL serving and reconciliation.
6. Habiba builds dbt models and analytics on the agreed serving layer.
7. Eman coordinates end-to-end orchestration across completed components.

## Pairing and review
- Mahmoud ↔ Eman: platform, source contracts, and ingestion integration.
- Habiba ↔ Wedad: event schema, streaming handoff, and analytics readiness.
- Each deliverable has one accountable owner.
- Work through feature branches and pull requests; no direct pushes to main.
