# Architecture Decision Log

This log records decisions and open questions related to the architecture shown in the supplied Data Flow and Star Schema diagrams.

A decision is final only when its status is marked **Accepted** and its owner/reviewer and validation evidence are recorded. Diagram elements describe the target design; they do not by themselves prove that a cloud resource has been provisioned.

## Reference diagrams

- [Data Flow diagram](Data_flow.jpeg)
- [Star Schema diagram](Star%20Schema.png)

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

## ADR-003: ERP inventory CDC processing semantics

- **Status:** Accepted
- **Date:** 2026-11-30
- **Owner:** Mahmoud
- **Context:** ERP inventory changes feed the CDC Capture path. Events may arrive late or be replayed, so event arrival order and event timestamps cannot safely determine the current state.
- **Decision:**
  - Preserve the source CDC event stream append-only in Bronze as the replayable event history.
  - Use `inventory_cdc_change_record` with operation codes `I`, `U`, and `D`. Insert and update events carry a full after-image for `quantity_on_hand`; delete events carry no quantity after-image.
  - `seq` is unique and positive within each `(product_id, store_id)` key. Arrival order is unconstrained; sequence gaps are allowed and are not rejected by themselves.
  - When events are sorted by `seq` for one key, `ts` must be non-decreasing. A higher sequence with an earlier timestamp is quarantined.
  - Apply an event only when `source.seq > target.last_seq`. The same key and sequence with the same payload is a replay/duplicate; a conflicting payload is quarantined.
  - Keep Silver processing deterministic and idempotent under replay.
- **Consequences:** Bronze retains the auditable change history. Current state is reconstructed from the highest valid sequence per product-store key. Older late-arriving events cannot overwrite newer state.
- **Validation evidence:** Contract-level rules are recorded in `contracts/data_contract.yaml`. Runtime tests for out-of-order arrival, timestamp monotonicity, sequence gaps, duplicate replay, and conflicting duplicate payloads remain required before implementation is considered complete.
- **Constraint:** Do not apply destructive retention or aggressive `VACUUM` to Bronze event history without an approved retention and recovery policy.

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
- **Open items:** Confirm the grain of every fact table, especially the distinction between FactOrderLines and FactSales; define the exact meaning and unit of Discount; and confirm whether sales measures need an explicit currency reference.
- **Constraint:** Do not treat the Star Schema as implementation-ready until grains, keys, measure definitions, and relationship cardinalities are confirmed.


## ADR-009: Inventory current-state tombstone handling

- **Status:** Accepted
- **Date:** 2026-11-30
- **Owner:** Mahmoud; reviewed by the project lead
- **Context:** Physically removing a deleted product-store key from Silver would remove the sequence watermark. A late older update could then be interpreted as a new insert and resurrect the deleted key.
- **Decision:**
  - Retain the key in Silver with `is_deleted = true` and its highest applied `last_seq`.
  - Treat `is_deleted` and `last_seq` as Silver-managed processing columns, not source columns in `inventory_cdc_change_record`.
  - Expose active current inventory through a consumer-facing view filtered to `is_deleted = false`.
  - Keep the original delete event in Bronze; do not confuse this row-level CDC tombstone with Delta Lake file tombstones or transaction-log cleanup.
- **Consequences:** Late older events fail the `source.seq > target.last_seq` condition and cannot resurrect deleted keys. Reconciliation compares active Silver state with the source-derived state at the same watermark/cutoff.
- **Validation evidence:** The contract defines the Silver columns and apply condition. A runtime test must apply delete sequence 110, then late update sequence 105, and verify that the key remains deleted.
- **Alternative not selected:** Physically delete from the current-state table and maintain a separate `deleted_keys` table. This adds another state store and more merge/reconciliation logic.

## ADR-010: Inventory periodic snapshot construction

- **Status:** Accepted
- **Date:** 2026-11-30
- **Owner:** Mahmoud; reviewed by the project lead
- **Context:** Inventory reporting needs historical as-of balances, while the source ERP state changes throughout the day. A periodic snapshot is a derived analytical output, not a replacement for the CDC event history or current state.
- **Decision:**
  - Start Phase 1 with weekly inventory snapshots. Keep the frequency as a runtime configuration parameter so it can change to daily without changing the snapshot schema or data contract.
  - Fix the Phase 1 observation window to `[2026-09-01, 2026-11-30)` UTC dates. This produces 13 Sunday snapshot dates, from `2026-09-06` through `2026-11-29`.
  - Use Sunday 23:59:59 UTC as the Phase 1 weekly cutoff.
  - Build each snapshot as-of its cutoff from valid CDC events with `ts <= cutoff`, selecting the highest `seq` for each product-store key. ADR-003's non-decreasing timestamp rule makes the event-time cutoff and sequence ordering consistent.
  - Apply the assortment membership rule defined in ADR-011. A pair introduced after a cutoff has no row in that snapshot; a deleted pair has no row after its effective delete.
  - Make snapshot generation idempotent by replacing the complete affected `snapshot_date` partition with Delta `replaceWhere`. Before writing partition `X`, assert every output row has `snapshot_date = X`; no other partition may be overwritten.
  - Partition `fact_inventory_snapshot` by `snapshot_date` and keep its schema stable across weekly and daily frequencies.
- **Consequences:** Historical snapshots can be safely rerun, and late data can correct affected historical partitions. The Phase 1 window and 13 Sunday cutoffs are explicit and reproducible.
- **Validation evidence:** Runtime tests must cover repeat execution, late-arriving events, zero balances, deletes/reinsertions, post-cutoff introductions, partition predicate validation, and reconciliation at a common cutoff.
- **Alternative not selected:** Store weekly snapshots as the only inventory history. This would lose intraperiod changes and prevent reliable reconstruction at arbitrary cutoffs.


## ADR-011: Inventory assortment derived from the CDC initial load

- **Status:** Accepted
- **Date:** 2026-11-30
- **Owner:** Mahmoud
- **Context:** A missing product-store CDC key is ambiguous unless the platform can distinguish a pair that is not sold by a store from a valid pair that has not yet emitted an event. A separate assortment matrix would introduce another source of truth that could disagree with inventory CDC.
- **Decision:**
  - The generator defines the baseline assortment at the start of the observation window and any later valid product-store introductions.
  - Before the Phase 1 observation window, the initial load emits exactly one `I` event with `seq = 1` for every baseline pair, including pairs whose initial quantity is zero.
  - A pair first introduced during the observation window has no event before its introduction; its first event is `I` with `seq = 1` at the effective introduction timestamp. This supports the same per-key sequence rule without inventing a pre-window row.
  - At cutoff `C`, a pair belongs to the assortment when it has an `I` or `U` event with `ts <= C` and the highest-sequence valid event with `ts <= C` is not `D`.
  - A pair whose first `I` occurs after `C` has no row in that snapshot. A pair whose latest event as of `C` is `D` has no row. A later `I` with a higher sequence reintroduces the pair from its event timestamp onward.
  - Do not create a separate assortment matrix for Phase 1; the first CDC `I` event is the membership record.
- **Consequences:** Zero stock is represented by a row with `quantity_on_hand = 0`; out-of-assortment, not-yet-introduced, and deleted pairs do not become false zero-stock observations.
- **Validation evidence:** Generator tests must prove one pre-window initial `I` for every baseline pair, one first `I` at seq 1 for every mid-window introduction, no events for invalid pairs, and correct snapshot membership before/after introduction, deletion, and reintroduction. Runtime evidence remains pending.
- **Risk:** If the generator omits a baseline pair's initial `I` or a planned mid-window introduction, the platform cannot distinguish that omission from an out-of-assortment pair. The generator's coverage test is therefore a release blocker.
- **Alternative not selected:** A separately maintained assortment table. It creates a second source of truth and requires independent synchronization and reconciliation.
