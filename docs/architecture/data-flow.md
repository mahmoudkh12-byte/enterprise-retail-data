# End-to-End Data Flow

## Logical flow

```mermaid
flowchart TD
    ERP[ERP Master Data] --> M[Platform & Source Integration]
    CDC[ERP CDC Changes] --> M
    POS[POS Daily Files] --> E[Ingestion & Orchestration]
    FX[FX API] --> E
    WX[Weather API] --> E
    SIM[Online Event Simulator] --> H[dbt, KPIs & Analytics]
    H -->|Event payload handoff| W[Streaming, Lakehouse & Quality]
    M --> RAW[ADLS Gen2 Raw Landing]
    E --> RAW
    W --> BR[Bronze Delta]
    RAW --> BR
    BR --> SI[Silver Delta]
    SI --> GO[Gold Delta]
    GO --> SQL[SQL Serving Layer - when approved]
    SQL --> DBT[dbt Models & Marts]
    DBT --> BI[Analytics & Reporting]
    E --> AF[Airflow DAGs]
    W --> AF
    DBT --> AF
```

## Layer responsibilities

| Layer | Responsibility | Expected behavior |
|---|---|---|
| Raw / Landing | Preserve source arrivals | Keep source payloads and ingestion context; avoid destructive overwrites |
| Bronze | Source-aligned Delta persistence | Track source identity and ingestion metadata; support replay |
| Silver | Clean and conform data | Apply typing, validation, deduplication, and standardization |
| Gold | Business-ready data | Publish conformed entities, facts, dimensions, and aggregates |
| Serving | Query-ready access | Load only when the selected SQL serving option is approved |
| dbt marts | Analytics definitions | Implement documented business logic, KPIs, tests, and lineage |

## Source-to-owner handoff

| Source | Active accountable owner | Processing pattern |
|---|---|---|
| ERP master data | Mahmoud | Source integration / batch |
| ERP CDC | Mahmoud | Ordered change processing |
| POS daily files | Eman | Batch ingestion |
| FX rates API | Eman | Scheduled API ingestion |
| Weather API | Eman | Scheduled API ingestion |
| Online event simulator | Habiba | Event generation and schema handoff |
| Online event stream | Wedad | Streaming ingestion and processing |

## Operational sequence

1. Confirm source contract and access.
2. Land source data in the agreed Raw paths.
3. Ingest and persist source-aligned Bronze data.
4. Validate, deduplicate, and conform data into Silver.
5. Apply business transformations and publish Gold.
6. Reconcile Gold outputs against source/control totals.
7. Load SQL serving only when required and cost-approved.
8. Run dbt models, tests, and documentation.
9. Orchestrate dependencies and alert on failures.

## Important implementation notes

- The diagram is a logical architecture, not a claim that every component is already deployed.
- Airflow orchestration is owned by Eman; task ownership remains with each workstream owner.
- Habiba owns the simulator; Wedad owns the streaming runtime and event-time processing.
- Mahmoud coordinates ERP/CDC source integration and the Gold-to-SQL serving/reconciliation path.
- The new contract must define exact paths, formats, schemas, and data-quality rules before production implementation.
