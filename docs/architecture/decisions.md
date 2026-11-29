# Architecture Decision Log

This log records decisions and open questions related to the architecture shown in the supplied Data Flow and Star Schema diagrams.

A decision is final only when its status is marked **Accepted** and its owner/reviewer and validation evidence are recorded. Diagram elements describe the target design; they do not by themselves prove that a cloud resource has been provisioned.

## Reference diagrams

- [Data Flow diagram](images/data-flow.jpeg)
- [Star Schema diagram](images/star-schema.png)

## Decision template

- ID:
- Title:
- Status: Proposed / Accepted / Superseded
- Date:
- Owner:
- Context:
- Decision:
- Consequences:
- Validation evidence:

## ADR-001: ADLS Gen2 container and lakehouse layout

- **Status:** Proposed
- **Owner:** Mahmoud
- **Context:** The Data Flow diagram shows three ADLS Gen2 containers: Raw, Delta, and Curated. The Spark / Lakehouse stage uses Bronze, Silver, and Gold layers, with Delta shown as their storage container.
- **Decision:** Preserve the three-container architecture shown in the reference diagram. Raw is the ingestion landing area; Delta stores the Bronze, Silver, and Gold lakehouse layers; Curated remains a distinct container as shown.
- **Open items:** Confirm exact directory paths, source subfolder names, table locations, file formats, and whether ERP master data uses a dedicated subfolder.
- **Constraint:** Do not delete or repurpose existing Synapse-managed paths. Do not create a second copy of the Delta tables in Curated without a documented publishing requirement.

## ADR-002: Synapse Dedicated SQL Pool serving layer

- **Status:** Proposed
- **Owner:** Mahmoud
- **Context:** The Data Flow diagram shows Gold flowing through COPY INTO into an Azure Synapse Dedicated SQL Pool, followed by a Star Schema with Fact Tables and Dimension Tables. The project budget is USD 100, and the Dedicated SQL Pool is not currently provisioned.
- **Decision:** Retain the Dedicated SQL Pool as the target serving stage represented in the diagram, but make provisioning and runtime use conditional on workload need and explicit cost approval.
- **Open items:** Determine the initial serving approach, estimate expected query workload and cost, and define the evidence required before enabling a Dedicated SQL Pool.
- **Constraint:** No paid SQL compute should be enabled without explicit cost review. Stop the pool when it is not required.

## ADR-003: ERP CDC processing semantics

- **Status:** Proposed
- **Owner:** Mahmoud
- **Context:** The Data Flow diagram shows ERP Master Data + CDC feeding the CDC Capture ingestion path.
- **Decision:** The architecture reserves a dedicated CDC ingestion path; detailed processing semantics remain to be agreed.
- **Open items:** Define the ordering key, duplicate/replay behavior, transaction boundaries, delete representation, and how the latest valid state is reconstructed.
- **Constraint:** Silver and Gold results must be deterministic when a batch is replayed.

## ADR-004: POS daily CSV ingestion and sales measures

- **Status:** Proposed
- **Owner:** Eman; reviewed by Habiba
- **Context:** The Data Flow diagram shows POS Daily CSV feeding Python Ingestion. The Star Schema diagram includes sales/order quantities, unit prices, discounts, and amount measures.
- **Decision:** Use the Python Ingestion path for POS daily CSV files as shown. The business meaning of price, discount, and revenue measures is not settled by the diagrams.
- **Open items:** Define whether unit price is pre-discount or post-discount, whether discount is an amount or percentage, and approve the revenue formula, tax treatment, and rounding rules.

## ADR-005: FX rate source and convention

- **Status:** Proposed
- **Owner:** Eman; reviewed by Mahmoud
- **Context:** The Data Flow diagram identifies the Frankfurter API as the FX Rates source. The Star Schema diagram includes DimCurrency and FactExchangeRates with base currency, target currency, rate date, and exchange rate.
- **Decision:** Use the Frankfurter API as the named FX source and preserve the base/target currency roles in the exchange-rate fact.
- **Open items:** Confirm the API's quote direction, base currency, effective-date handling, precision, missing-rate behavior, and conversion formula.

## ADR-006: Online clickstream event processing

- **Status:** Proposed
- **Owner:** Habiba and Wedad
- **Context:** The Data Flow diagram shows Online Events / Clickstream feeding Structured Streaming.
- **Decision:** Reserve Structured Streaming as the online event ingestion and processing path.
- **Open items:** Define event types, required fields per event type, event identity, event time, late-arrival policy, checkpoint/restart behavior, and schema evolution.

## ADR-007: Data quality gate and rejected records

- **Status:** Proposed
- **Owner:** Wedad
- **Context:** The Data Flow diagram explicitly places Data Quality Checks between Silver and Gold.
- **Decision:** Treat the quality-check stage as a gate before data is published to Gold.
- **Open items:** Define validation rules, severity levels, thresholds, quarantine schema, and whether each failure blocks downstream processing.
- **Constraint:** Invalid records must be observable and must not silently contaminate Gold outputs.

## ADR-008: Star Schema entities and fact grains

- **Status:** Proposed
- **Owner:** Mahmoud; reviewed by Habiba
- **Context:** The supplied Star Schema diagram shows DimCurrency, DimDate, DimStore, DimProduct, DimCustomer, and DimSalesChannel, together with FactExchangeRates, FactWeather, FactInventory, FactOrderLines, and FactSales.
- **Decision:** Preserve the entities and relationships represented in the supplied Star Schema image as the current design baseline. Do not silently rename or remove tables based only on assumptions.
- **Open items:** Confirm the grain of every fact table, especially the relationship between FactOrderLines and FactSales; define the exact meaning and unit of Discount; confirm the role of currency in sales; and verify the FactOrderLines-to-DimStore relationship because StoreKey is not shown in FactOrderLines in the supplied image.
- **Constraint:** Do not treat the Star Schema as implementation-ready until grains, keys, measure definitions, and relationship cardinalities are confirmed.
