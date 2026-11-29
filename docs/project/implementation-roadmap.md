# Implementation Roadmap

This is the proposed delivery sequence. Each stage should have an owner, acceptance evidence, and a review before downstream work depends on it.

## Phase 1 — Platform and agreements
- Confirm repository workflow and team access.
- Verify Synapse, ADLS Gen2, managed identity, and Spark access.
- Agree on storage paths, naming, and environment conventions.
- Review and approve the new data contract.
- Record architecture decisions and cost guardrails.

**Lead:** Mahmoud  
**Support:** Eman

## Phase 2 — Source ingestion
- Implement reusable ingestion conventions.
- Implement POS daily-file ingestion.
- Implement FX and weather API ingestion.
- Define ERP master-data and CDC landing behavior.
- Persist ingestion metadata and operational status.

**Owners:** Eman (POS/API ingestion), Mahmoud (ERP/master/CDC integration)

## Phase 3 — Lakehouse processing
- Establish shared Spark/Delta utilities.
- Create Bronze persistence and replay behavior.
- Implement Silver validation, typing, and deduplication.
- Implement Gold business transformations.
- Add quarantine, quality checks, and reconciliation evidence.

**Owner:** Wedad  
**Platform/ERP coordination:** Mahmoud

## Phase 4 — Online events
- Finalize event schema and simulator output.
- Hand off simulator output from Habiba to Wedad.
- Implement streaming checkpoints, event-time handling, and late-event policy.
- Validate restart and duplicate behavior.

**Simulator:** Habiba  
**Streaming:** Wedad

## Phase 5 — Analytics and serving
- Approve SQL serving approach and cost.
- Implement the agreed dimensional model.
- Configure dbt-synapse when the target is available.
- Add marts, KPIs, snapshots, tests, exposures, and documentation.

**Owner:** Habiba  
**Serving/platform coordination:** Mahmoud

## Phase 6 — Orchestration and end-to-end validation
- Integrate ingestion, processing, and analytics tasks in Airflow.
- Add retries, timeouts, dependencies, and failure notifications.
- Run an end-to-end test from source arrival to analytics output.
- Reconcile source and target counts/measures.
- Prepare final demo and operational runbook.

**Owner:** Eman for DAG integration; each workstream owner validates their tasks.

## Definition of done

A deliverable is complete when:
- its contract and owner are clear;
- code is reviewed through a pull request;
- tests or validation evidence are attached;
- failure/retry behavior is understood;
- no secrets or sensitive data are committed;
- expected cloud cost is documented where relevant.
