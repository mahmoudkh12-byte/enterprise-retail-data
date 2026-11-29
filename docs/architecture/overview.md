# Architecture Overview

## Purpose

Build an Azure-based retail data platform that consolidates ERP master data and changes, POS sales files, online clickstream events, foreign-exchange rates, and weather observations into trusted analytical outputs and business KPIs.

## Reference architecture diagram

The supplied Data Flow image is the visual reference for the platform architecture.

[Open the original Data Flow image](Data_flow.jpeg)

![Enterprise Retail Data Platform — Data Flow](Data_flow.jpeg)

The diagram is organized into six numbered areas:

1. Data Sources
2. Ingestion
3. Azure Data Lake Storage Gen2
4. Spark / Lakehouse
5. Azure Synapse Dedicated SQL Pool
6. dbt

Airflow — Orchestration & Monitoring — is shown beside the source systems, with dotted connections to the pipeline activities.

## Source systems

- **Open-Meteo API:** weather observations.
- **Frankfurter API:** FX rates.
- **ERP Master Data + CDC:** ERP reference/master data and change capture.
- **Online Events / Clickstream:** online activity events.
- **POS Daily CSV:** daily point-of-sale files.

## Ingestion paths

- API Extraction for weather and FX API data.
- CDC Capture for ERP changes.
- Structured Streaming for online clickstream events.
- Python Ingestion for POS daily CSV files.

Airflow coordinates and monitors pipeline execution.

## Storage and lakehouse layers

Azure Data Lake Storage Gen2 is shown with three containers:

- **Raw Container:** landing area for ingested source data.
- **Delta Container:** storage for the Bronze, Silver, and Gold Delta layers.
- **Curated Container:** curated/export area represented in the architecture.

The Spark / Lakehouse sequence is:

**Bronze → Silver → Data Quality Checks → Gold**

## Serving and analytics

The target serving path shown in the diagram is:

**Gold → Azure Synapse Dedicated SQL Pool (COPY INTO) → Star Schema → Fact Tables and Dimension Tables → dbt Staging → Intermediate → Marts → Business KPIs**

The Star Schema is documented in a separate supplied image:

[Open the original Star Schema image](../../docs%20/architecture/Star%20Schema.png)

![Retail Star Schema](../../docs%20/architecture/Star%20Schema.png)

The Dedicated SQL Pool is part of the target design in the diagram. The current Azure environment and cost approval must be checked before provisioning or using it; the diagram alone does not mean the resource is already deployed.

## Processing and orchestration patterns

- **API batch extraction:** weather and FX data.
- **ERP change capture:** CDC ingestion.
- **Streaming:** online clickstream events.
- **File ingestion:** daily POS CSV files through Python ingestion.
- **Lakehouse processing:** Spark-based Bronze, Silver, quality checks, and Gold.
- **Analytics transformation:** dbt staging, intermediate, and marts.
- **Orchestration and monitoring:** Airflow.

## Cost guardrails

The project budget is USD 100. Use the smallest practical Spark configuration, stop sessions when idle, and avoid leaving paid compute running. The Dedicated SQL Pool must not be provisioned or started without a workload justification and explicit cost review.

## Scope of this document

This overview describes the architecture represented by the supplied diagrams. Exact source schemas, keys, paths, file formats, CDC ordering, event contracts, KPI formulas, and operational thresholds belong in the implementation specifications and data contracts; they are not inferred from the diagrams.
