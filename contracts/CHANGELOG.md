# Data Contract Changelog

## 0.5.0 — 2026-12-05

Status: Draft, pending owner review and validation.

- Improve synthetic Egyptian retail master data with adult-only customer ages (18–75), weighted gender distribution, and category-based EGP price/cost bands.
- Write CSV files as UTF-8 without BOM.
- Add deterministic synthetic POS branch/day files, configurable test issue rates, and a row-level `problems_manifest.csv` covering late/missing/duplicate deliveries, invalid prices/items/dates, orphan returns, cashier cancellation anomalies, price history, promotions, inventory count gaps, duplicate phone formats, missing categories, and CDC delivery disorder.
- Add Black Friday in-window uplift and a Ramadan reference outside the Sep–Nov 2026 Phase 1 window.
- Add isolated schema-change, two-date-file, and 100 MiB large-file failure fixtures.
- Classify customer names and phone as PII requiring masking in Silver/Gold; define branch/date and snapshot-date partition keys.
- Add local row-count and SHA-256 reconciliation for comparing pre-upload files with post-download copies.
- Define customer identity matching on normalized phone and normalized full name only; ignore email, merge same-phone/same-name duplicates, and retain/tag shared-phone customers with different names.


## 0.4.0 — 2026-12-04

- Contract status promoted from `draft` to `approved` for Phase 1 (v0.4.0).
Status: Phase 1 decisions approved.

- Define one dimensional special member, `Unknown / Online`, in the existing `DimStore` for online sales. It is not an ERP store and does not add to or replace the 20 physical stores.
- Define online orders as stream-derived data from the existing Clickstream stream. The same stream must emit explicit `order_status_changed` lifecycle events; do not create a separate order generator or infer delivery from a `purchase` event.
- Keep weather forecasts out of Phase 1. Phase 1 includes historical weather observations only.
- Define online order lifecycle statuses as `pending`, `confirmed`, `shipped`, `delivered`, and `cancelled`. A purchase establishes the initial `pending` state; later transitions require explicit status events ordered by `event_sequence`. `delivered` and `cancelled` are terminal, and only `delivered` orders contribute to sales facts.
- Require a non-empty `order_id` on every `order_status_changed` event. For purchase/order-item data, `discount_amount` is an absolute EGP amount (not a percentage), must be >= 0, and `line_total = round(quantity * unit_price - discount_amount, 2)` must be >= 0.
- Remove EUR from Phase 1. The Phase 1 currency scope is EGP and USD for the approved EGP-to-USD FX flow; Phase 1 sales and the existing Star Schema sales measures remain denominated in EGP.

## 0.3.0 — 2026-11-30

Status: Draft, pending owner review.

- Rename the inventory-specific CDC entity to `inventory_cdc_change_record`.
- Require one pre-window initial `I` event with `seq = 1` for every baseline-assortment pair. A pair introduced during the window starts with its first `I`, `seq = 1`, at its effective introduction time; zero initial quantity is valid.
- Define assortment membership from the latest valid CDC event as of each cutoff; no separate Phase 1 assortment matrix is maintained.
- Clarify that sequence values are unique per product-store key, arrival order is unconstrained, and sequence gaps are allowed.
- Require `ts` to be non-decreasing when events are ordered by `seq` within a key; timestamp regressions are quarantined.
- Fix the Phase 1 90-day window to `[2026-09-01, 2026-11-30)`, with 13 Sunday cutoffs from `2026-09-06` through `2026-11-29`.
- Define snapshot partitioning by `snapshot_date` and require row-level validation before `replaceWhere`.
- Define FX as-of lookup: use the latest rate on or before the sale date; do not use future rates for weekends or holidays.
- Approve ten Egypt city-centre coordinate references (two stores per city) for Phase 1 weather joins; all use Africa/Cairo, while event timestamps remain UTC.
- Specify local Python deterministic generation, independent state-based inventory ground truth, clean and messy delivery variants, quarantined invalid test inputs, and a Pandas replay self-check.
- Require at least one generated product name containing Water for the weather-related product rule.
- Define a monitoring metric for allowed sequence gaps; gaps remain non-quarantining.
- Clarify that production reconciliation compares the complete Silver current state including tombstones and last_seq against the independent ground truth; the active-only consumer view is separate.
- Restore the synthetic product catalog rule `unit_price > unit_cost`; realized sales margin may still be negative after discounts/promotions.

## 0.2.0

- Draft inventory CDC, Silver tombstone, and Gold periodic snapshot contract.
- Defined synthetic Products, Stores, and Customers master entities.
