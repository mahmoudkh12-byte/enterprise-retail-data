# Phase 1 sample data (contract 0.4.0)

This directory is a small review fixture, not a production ingestion output.

## Contents

- `erp/`: generated synthetic ERP master data. Create it with:
  `python -m src.generator.generate_sample --contract contracts/data_contract.yaml --output-dir data/sample`
- `pos/`: synthetic POS transaction headers/lines plus explicit delivery-case and ingestion-metadata files.
  - Exact duplicate line: `POS-LINE-004` appears twice with the same payload.
  - Late delivery: `POS-TXN-004` has an earlier business timestamp and a later ingestion timestamp in the metadata.
  - Conflicting duplicate: `POS-TXN-004` has two header payloads with the same transaction ID and different payment methods.
  - Unknown product: `POS-LINE-005` references `PRD-UNKNOWN`.
- `clickstream/`: fixed JSONL reference stream for Habiba. Every event includes `order_id`; purchase creates pending, followed by confirmed, shipped, and delivered transitions.
- `fx/` and `weather/`: static fixtures only. They are NOT Frankfurter or Open-Meteo responses and must not be treated as live API data. Eman owns the real API calls and Raw payload/metadata landing.

FX values are illustrative test values, not approved market rates. Weather values are illustrative test values, not observed meteorology.

Run checks:
`pytest -q`
