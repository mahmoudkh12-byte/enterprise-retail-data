# Phase 1 Synthetic Data Generator

This generator runs locally with standard Python (not Spark) and reads the canonical project contract.

## Setup

```bash
python -m venv .venv
# Windows PowerShell
.venv\Scripts\Activate.ps1
pip install -r requirements-generator.txt
```

## Generate

From the repository root:

```bash
python -m src.generator.generate_phase1 --contract contracts/data_contract.yaml --output-dir local_data/phase1 --seed 20261130
```

Generated files are local outputs and should not be committed:

- master/products.csv
- master/stores.csv
- master/customers.csv
- inventory/baseline_cdc_events.csv
- inventory/messy_cdc_events.csv
- inventory/inventory_ground_truth.csv
- inventory/quarantined_test_events.csv
- inventory/inventory_cdc_test_scenarios.csv
- generation_summary.json

The ground-truth artifact is maintained from direct in-memory state transitions. It is not calculated by replaying the generated event files. A separate Pandas replay is used only as a generator self-check.

The messy delivery variant contains same-payload duplicates, a forced late arrival, and shuffled arrival order while preserving the same logical event set and expected final state as the baseline. Conflicting duplicate payloads and timestamp regressions are separate invalid fixtures and are excluded from both applied variants and ground truth.

## Tests

```bash
python -m unittest discover -s tests -v
```

## Scope boundary

This generator creates local files only. It does not upload to ADLS, implement the team's generic ingestion loader, run Spark, or mutate Azure resources. Eman's generic loader owns Raw-to-Bronze ingestion.
