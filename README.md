# Enterprise Retail Data Platform

An Azure-based retail data platform that consolidates operational, point-of-sale, online activity, and external reference data into a governed lakehouse and analytics warehouse.

## Goals
- Ingest batch and event data from retail source systems.
- Preserve source data in ADLS Gen2 and process it through Bronze, Silver, and Gold Delta Lake layers.
- Operate reliable batch and streaming pipelines with monitoring, retries, and data-quality checks.
- Publish trusted analytical models and business KPIs.
- Keep infrastructure and compute within the project budget of USD 100.

## High-level architecture
ERP / POS / Online Events / FX & Weather APIs
→ Ingestion (batch + streaming)
→ ADLS Gen2 Raw/Landing
→ Bronze → Silver → Gold (Delta Lake on Spark)
→ SQL Serving when justified
→ dbt Models & Marts
→ Analytics / Reporting

The exact schemas, keys, source paths, and validation rules will be defined in the new project contract under contracts/. The legacy contract in the separate retail-platform repository is intentionally unchanged and is not authoritative for this repository.

## Active team ownership
| Member | Workstream |
|---|---|
| Mahmoud | Platform & Source Systems |
| Eman | Ingestion & Orchestration |
| Wedad | Streaming, Lakehouse & Quality |
| Habiba | dbt, KPIs & Analytics |

Ahmed and Hamed remain team members, but their implementation assignments are currently out of scope due to availability. Their previous tasks are reassigned to the active owners; required source entities are not removed.

See docs/team/ownership.md for responsibilities and handoffs.

## Architecture diagrams

The supplied reference diagrams are documented without changing their original content:

- [Open Data Flow diagram](docs/architecture/images/data-flow.jpeg)
- [Open Star Schema diagram](docs/architecture/images/star-schema.png)

[![Data Flow diagram](docs/architecture/images/data-flow.jpeg)](docs/architecture/images/data-flow.jpeg)

[![Star Schema diagram](docs/architecture/images/star-schema.png)](docs/architecture/images/star-schema.png)

See [Data Flow documentation](docs/architecture/data-flow.md), [Architecture Overview](docs/architecture/overview.md), and [Architecture Decision Log](docs/architecture/decisions.md).

## Repository structure
- contracts/ — new project data contract and source definitions
- docs/architecture/ — architecture, data flow, and technical decisions
- docs/team/ — responsibilities, handoffs, and working agreements
- ingestion/ — source ingestion code and reusable loaders
- spark/ — Spark batch/stream processing and Delta utilities
- airflow/ — DAGs, schedules, retries, and orchestration
- dbt/ — warehouse transformations, marts, tests, and documentation
- infra/ — Azure environment setup and configuration guidance
- tests/ — integration and data-quality test assets
- scripts/ — developer and operational helper scripts

## Working rules
1. Never commit credentials, tokens, connection strings, or real customer PII.
2. Work on feature branches and submit pull requests; do not push directly to main.
3. Keep contracts and architecture documentation aligned with implementation.
4. Assign one accountable owner to each deliverable and document handoffs.
5. Stop Spark sessions and paid compute when work is complete.
6. Do not enable a Dedicated SQL Pool unless required and cost-approved.

## Current status
Repository scaffold initialized. Architecture and ownership documentation are in place; implementation details and the new contract will be added incrementally and reviewed through pull requests.
