# Architecture Overview

## Purpose
Build a retail data platform on Azure that consolidates operational and digital retail data, applies quality and business transformations, and publishes trusted analytical outputs.

## Source domains
- ERP master data: products, stores, customers.
- ERP change data: inventory and purchasing changes, including inserts, updates, and deletes.
- POS: daily store sales files.
- Online: clickstream and order events.
- External APIs: foreign-exchange rates and daily weather observations.

Exact schemas, keys, formats, and validation rules belong in the new contract under contracts/. They are not copied from the legacy repository.

## Logical layers
1. Source / Raw landing — preserve received source files/events with ingestion metadata.
2. Bronze — source-aligned Delta tables with traceability and replay support.
3. Silver — validated, typed, deduplicated, and conformed datasets.
4. Gold — business-ready facts, dimensions, and aggregates.
5. Serving / Analytics — SQL serving and dbt models/marts for reporting.

## Processing patterns
- Batch: POS files, master data extracts, and API snapshots.
- Change processing: ERP CDC records with deterministic ordering and explicit delete handling.
- Streaming: online events with event-time processing, checkpoints, and late-arrival handling.
- Orchestration: Airflow coordinates dependencies, schedules, retries, and operational visibility.

## Azure components
- ADLS Gen2 for landing and lakehouse storage.
- Azure Synapse Spark for Delta processing.
- Synapse SQL serving only when justified by workload and approved cost.
- Airflow for orchestration.
- dbt-synapse for analytical transformations when the serving target is available.

## Cost guardrails
The project budget is USD 100. Use the smallest practical Spark configuration, stop sessions when idle, and avoid leaving Dedicated SQL Pool running. Validate current Azure pricing before enabling paid resources.

## Open design decisions
- Final path conventions and table naming.
- New source contracts and schema evolution rules.
- ERP CDC ordering, replay, and delete semantics.
- POS price/discount semantics and revenue formula.
- FX rate direction and conversion formula.
- Required fields by online event type.
- Streaming late-event policy and quality thresholds.
- SQL serving choice and cost approval.
