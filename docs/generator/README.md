# Phase 1 Synthetic Data Generator

The full Phase 1 generator runs locally with standard Python (not Spark) and reads the canonical project contract (v0.5.0).

## Setup

```bash
python -m venv .venv
# Windows PowerShell
.venv\Scripts\Activate.ps1
pip install -r requirements-generator.txt
```

## Generate the full Phase 1 dataset

From the repository root:

```bash
python -m src.generator.generate_phase1 --contract contracts/data_contract.yaml --output-dir local_data/phase1 --seed 20261130
```

All CSV files are written as UTF-8 without a BOM. The same contract and seed produce deterministic outputs.

### Generated outputs

- `master/products.csv`, `master/stores.csv`, and `master/customers.csv`
  - The customer file contains the 10,000 base customers plus 10 deterministic identity-match test rows: five true duplicates and five shared-phone cases.
  - Each test row shares the source customer's normalized mobile number in a different format: national `01x`, international `+20`, or `0020`. True duplicates retain the same normalized full name; shared-phone cases have a different full name.
- `master/customer_duplicate_candidates.csv`: deterministic customer identity-resolution test cases. It includes both true duplicates and shared-phone cases, with the phone variants derived from each customer's own generated mobile number.

### Customer identity matching rule

Ignore email completely. Match customers using exactly two fields:
1. **Normalized phone:** treat Egyptian national `01x...`, international `+20...`, and `0020...` formats as the same phone after removing formatting and normalizing the country prefix.
2. **Normalized full name:** combine first and last name, trim/collapse whitespace, and compare case-insensitively.

Resolution:
- Same normalized phone **and** same normalized full name = `true_duplicate_to_merge`. These records represent one customer and should be merged.
- Same normalized phone but a different normalized full name = `shared_phone_not_duplicate`. Keep both customer records; do not merge them (for example, family members sharing a phone).
- Email is not read, compared, or used as a tie-breaker.

The generated `master/customers.csv` includes five deterministic examples of each case. `problems_manifest.csv` tags every injected candidate row with its classification and expected action.
- `master/missing_categories.csv`: isolated missing-category quality fixture; canonical `products.csv` remains unchanged.
- `inventory/baseline_cdc_events.csv`, `inventory/messy_cdc_events.csv`, `inventory/inventory_ground_truth.csv`, `inventory/quarantined_test_events.csv`, and `inventory/inventory_cdc_test_scenarios.csv`.
- `inventory/physical_count_gaps.csv`: synthetic system-versus-physical count differences.
- `pos/daily/branch_id=.../business_date=.../*.csv`: daily POS branch deliveries partitioned by branch and business date.
- `pos/product_price_history.csv`, `pos/promotions.csv`, `pos/seasonal_events.csv`, and `pos/cashier_cancellation_patterns.csv`.
- `problems_manifest.csv`: row-level and file-level injected data-quality/delivery issues, including each duplicate customer row in `master/customers.csv`.
- `failure_tests/schema_extra_column.csv`, `failure_tests/two_days_one_file.csv`, and `failure_tests/large_file.csv`: isolated parser/load failure fixtures.
- `derived/fact_inventory_snapshot.csv`: local Gold validation output, not an ERP Raw source.
- `generation_summary.json`: counts and reconciliation indicators.

The ground-truth artifact is maintained from direct in-memory state transitions. It is not calculated by replaying the generated event files. A separate Pandas replay is used only as a generator self-check.

The messy CDC delivery variant contains same-payload duplicates, a forced late arrival, and shuffled arrival order while preserving the same logical event set and expected final state as the baseline. Conflicting duplicate payloads and timestamp regressions are separate invalid fixtures and are excluded from both applied variants and ground truth.

## Upload boundary

This command creates local files only. Do not upload `failure_tests/` or `derived/` to the Raw container. Upload only the source files approved for the project's Raw landing plan. The generator does not upload to ADLS, run Spark, or mutate Azure resources.

## Tests

```bash
pytest -q
```

## Scope boundary

The generator does not implement the team's generic ingestion loader. Eman's generic loader owns Raw-to-Bronze ingestion.
