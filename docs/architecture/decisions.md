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
- **Consequences:** Late older events fail the `source.seq > target.last_seq` condition and cannot resurrect deleted keys. Production reconciliation compares the complete Silver `inventory_current` state—including tombstone rows (`is_deleted`), each key's `last_seq`, and `quantity_on_hand` for active rows—with the independently maintained `inventory_ground_truth` at the same source watermark/cutoff. The consumer-facing active inventory view is validated separately after filtering `is_deleted = false`; it is not the reconciliation comparison set.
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


## ADR-012: Keep the existing cross-region Synapse and ADLS deployment for Phase 1

- **Status:** Accepted
- **Date:** 2026-11-30
- **Owner:** Mahmoud
- **Context:** The existing ADLS Gen2 storage account is in Spain Central while the Synapse workspace is in France Central. The workspace was created with the storage account as its primary storage. Changing that primary storage would require recreating the workspace, and a prior attempt to provision in an alternative region encountered subscription policy restrictions.
- **Decision:** Keep the current Storage and Synapse resources in their existing regions for Phase 1. Do not migrate storage or recreate the workspace solely to align regions.
- **Rationale:** Phase 1 is a small, batch-oriented synthetic workload with MB-scale outputs. The published cross-region transfer estimate used in planning is approximately USD 0.02/GB for the applicable Europe-to-Europe transfer path; at that rate 1 GB is about USD 0.02, 10 GB about USD 0.20, and 100 GB about USD 2.00. These are transfer-only estimates, not a complete Azure bill; actual billing must be checked against the subscription's applicable pricing and usage.
- **Consequences:** Accept potentially higher latency and small transfer charges in Phase 1. Reassess before Phase 2 if measured data volume, transfer frequency, or job latency becomes material. Do not assume a 1000× data increase automatically preserves this decision; measure the actual workload.
- **Validation evidence:** Existing resource regions are recorded in infra/current-environment.md. Reconfirm live resource configuration and actual usage/cost before Phase 2.
- **Constraint:** No resource migration or workspace recreation is authorized by this ADR.

## ADR-013: Independently maintained inventory ground truth for generator validation

- **Status:** Accepted
- **Date:** 2026-11-30
- **Owner:** Mahmoud
- **Context:** A reconciliation result is not meaningful if the expected result is calculated by replaying the same production transformation being tested.
- **Decision:**
  - The synthetic generator maintains an authoritative in-memory state keyed by product_id and store_id.
  - Apply each planned business state transition directly to this state and emit the corresponding CDC event from that transition.
  - Persist the final state as a separate inventory_ground_truth artifact. Do not calculate it by sorting or replaying the generated event file.
  - Generate two delivery variants: a clean baseline and a messy delivery variant containing same-payload duplicates, out-of-order arrival, and delayed delivery. Both variants represent the same logical valid event set and must reconcile to the same ground truth.
  - Keep conflicting duplicate payloads and per-key timestamp regressions in separate quarantine test inputs; they are invalid and must not be applied or included in the ground truth.
  - As a generator self-check only, replay the valid event set independently with Pandas using the contract's per-key sequence semantics and compare that result with the separately maintained ground truth.
- **Consequences:** Production Silver reconciliation compares the complete inventory_current state, including tombstones and last_seq, against the independent ground-truth artifact at a common source cutoff. The consumer-facing active view is checked separately after filtering deleted keys. The Pandas replay is a separate generator test and is not substituted for the ground truth.
- **Validation evidence:** Generator tests must show baseline and messy variants have identical logical final state, duplicate/out-of-order delivery is idempotent, quarantined inputs do not affect expected state, and Pandas self-check matches the independent state.
- **Constraint:** Do not derive the production expected-state artifact from Silver, Delta MERGE output, or a replay of the production pipeline.

## ADR-014: Measure allowed inventory sequence gaps

- **Status:** Accepted
- **Date:** 2026-11-30
- **Owner:** Mahmoud
- **Context:** Sequence gaps are permitted by ADR-003, but unmeasured gaps can hide incomplete source delivery or generator omissions.
- **Decision:** Calculate a per-key gap count as max(seq) - count(distinct seq) when every key is required to begin at seq = 1, then sum the per-key values. Report the metric in generator validation and ingestion/reconciliation monitoring. Same-payload duplicate deliveries do not increase the gap count. A gap alone does not quarantine an event.
- **Consequences:** The platform can distinguish permitted sequence gaps from duplicate delivery and can monitor completeness without incorrectly rejecting valid events.
- **Validation evidence:** Unit tests must cover contiguous sequences, one or more missing values, duplicate delivery, and a key with only its initial seq = 1.
