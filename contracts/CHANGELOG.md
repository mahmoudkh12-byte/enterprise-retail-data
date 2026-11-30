# Data Contract Changelog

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
- Add a city-coordinate reference contract for weather joins; the allowed city list remains pending approval.
- Restore the synthetic product catalog rule `unit_price > unit_cost`; realized sales margin may still be negative after discounts/promotions.

## 0.2.0

- Draft inventory CDC, Silver tombstone, and Gold periodic snapshot contract.
- Defined synthetic Products, Stores, and Customers master entities.
