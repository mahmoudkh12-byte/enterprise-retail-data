# Phase 1 sample data (contract 0.5.0)

This directory is a small review fixture, not a full Phase 1 production-ingestion output.

## Contents

- `erp/`: small synthetic ERP master sample. Regenerate it with:
  `python -m src.generator.generate_sample --contract contracts/data_contract.yaml --output-dir data/sample`
  The sample generator accepts contract v0.5.0 and reports that version in `generation_summary.json`. CSV output is UTF-8 without a BOM.
- `pos/`: synthetic POS transaction headers/lines plus explicit delivery-case and ingestion-metadata files.
  - Exact duplicate line: `POS-LINE-004` appears twice with the same payload.
  - Late delivery: `POS-TXN-004` has an earlier business timestamp and a later ingestion timestamp in the metadata.
  - Conflicting duplicate: `POS-TXN-004` has two header payloads with the same transaction ID and different payment methods.
  - Unknown product: `POS-LINE-005` references `PRD-UNKNOWN`.
- `clickstream/`: fixed JSONL reference stream for Habiba. Every event includes `order_id`; purchase creates pending, followed by confirmed, shipped, and delivered transitions.
- `fx/` and `weather/`: static fixtures only. They are NOT Frankfurter or Open-Meteo responses and must not be treated as live API data. Eman owns the real API calls and Raw payload/metadata landing.

## Full Phase 1 generator outputs

The full generator writes to `local_data/phase1` (not this sample directory). In addition to ERP and inventory outputs, it creates partitioned daily POS files under `pos/daily/branch_id=.../business_date=.../`, supporting POS reference files, `master/customer_duplicate_candidates.csv`, customer identity test cases in `master/customers.csv`, and `problems_manifest.csv`.

Customer matching ignores email completely and uses only normalized phone plus normalized full name. Same phone and same name is a true duplicate to merge (`true_duplicate_to_merge`); same phone but different name is a shared phone, so keep both and tag `shared_phone_not_duplicate`. The generated customer cases include both classifications, with phone formats `01x`, `+20`, and `0020`; each candidate row is tagged in the manifest. See [the generator guide](../../docs/generator/README.md) for the exact normalization and resolution rule.

The full output also includes isolated `failure_tests/` fixtures and a local `derived/fact_inventory_snapshot.csv`. Neither directory is part of the Raw upload set. See [the generator guide](../../docs/generator/README.md) for the complete output inventory and upload boundary.

FX values are illustrative test values, not approved market rates. Weather values are illustrative test values, not observed meteorology.

Run checks:

```bash
pytest -q
```
