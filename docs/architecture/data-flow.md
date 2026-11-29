# End-to-End Data Flow

## Approved architecture diagram

The image below is the reference Data Flow diagram supplied for this project. It is preserved as the visual source of truth; this document explains the stages shown in that image.

[Open the original Data Flow image](images/data-flow.jpeg)

![Enterprise Retail Data Platform — Data Flow](images/data-flow.jpeg)

## 1. Data sources

The diagram shows five source groups:

- **Open-Meteo API** — weather data.
- **Frankfurter API** — foreign-exchange (FX) rates.
- **ERP Master Data + CDC** — master/reference data and change records.
- **Online Events / Clickstream** — online activity events.
- **POS Daily CSV** — daily point-of-sale files.

**Airflow — Orchestration & Monitoring** is shown alongside the source systems. Its dotted connections represent orchestration and monitoring relationships, not a separate business-data source.

## 2. Ingestion

The diagram identifies four ingestion paths:

- **API Extraction** for the Open-Meteo and Frankfurter APIs.
- **CDC Capture** for ERP change data.
- **Structured Streaming** for online clickstream events.
- **Python Ingestion** for POS daily CSV files.

Airflow coordinates and monitors the ingestion and downstream processing activities shown with dotted lines.

## 3. Azure Data Lake Storage Gen2

The diagram shows three storage containers:

- **Raw Container** — landing area for ingested source data.
- **Delta Container** — storage location for the lakehouse Delta layers.
- **Curated Container** — reserved curated/export area shown in the architecture.

The ingestion paths land source data in Raw. The lakehouse processing path reads Raw and writes its Delta outputs to the Delta container.

## 4. Spark / Lakehouse

The processing sequence shown is:

1. **Bronze Layer** — source-aligned persisted data.
2. **Silver Layer** — cleaned and conformed data.
3. **Data Quality Checks** — validation gate before publication.
4. **Gold Layer** — business-ready datasets.

The diagram also shows the Delta container as the storage destination for the lakehouse layers.

## 5. Azure Synapse Dedicated SQL Pool

The Gold output flows to **COPY INTO**, then to the **Star Schema**, which is organized into:

- Fact Tables
- Dimension Tables

The Dedicated SQL Pool is part of the target architecture shown in the supplied diagram. It is not a statement that the pool has already been provisioned or should be left running. Provisioning and runtime use remain subject to the project's cost review and approval.

## 6. dbt

The diagram shows the analytical transformation sequence:

1. Staging
2. Intermediate
3. Marts
4. Business KPIs

Fact and dimension tables feed the dbt model layers, and the resulting marts support business KPI reporting.

## End-to-end sequence

**Sources → Ingestion → ADLS Gen2 Raw → Spark Bronze → Silver → Data Quality Checks → Gold → Synapse COPY INTO → Star Schema (Facts & Dimensions) → dbt (Staging → Intermediate → Marts) → Business KPIs**

Airflow provides orchestration and monitoring across the pipeline, as represented by the dotted connections in the supplied diagram.

## Diagram fidelity

This document intentionally follows the supplied Data Flow image. It does not replace the image with a different logical flow or change its stages, labels, or relationships. Implementation details such as exact file formats, table schemas, retry policies, and data-quality thresholds must be specified separately before production implementation.
