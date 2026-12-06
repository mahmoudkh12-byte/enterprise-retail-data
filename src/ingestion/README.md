# Historical API ingestion

Run the Phase 1 historical FX and weather pull from the repository root:

```bash
python -m src.ingestion.api_pull --contract contracts/data_contract.yaml --output-root local_data/phase1 --log-level INFO
```

The date window is read from the approved contract and is half-open:
`2026-09-01 <= date < 2026-11-30`. The FX request therefore ends on
2026-11-29; weather returns one daily observation for each of the 90 dates
for each approved city.

## Raw and normalized outputs

The pull writes beneath `local_data/phase1/raw/api/`:

- `exchange_rates.csv`: normalized Frankfurter V2 rows with the contract
  columns for `fx_rates`.
- `weather_daily.csv`: normalized Open-Meteo Historical rows with the
  contract columns for `weather_observations`.
- `fx_rates/...` and `weather_observations/...`: immutable original API
  response JSON files, partitioned by request window (and city for weather)
  and retrieval timestamp. Each response directory also contains
  `metadata.json` with request parameters, HTTP status, retrieval time,
  and SHA-256 checksum.

Every normalized row is checked against the matching `source_entities`
schema in `contracts/data_contract.yaml` before either CSV is written.
Invalid rows stop the pull and are included in the validation error.

## Reruns and idempotency

The normalized CSVs are complete snapshots, not append targets. Each
successful run writes a temporary file and atomically replaces the previous
normalized CSV, so rerunning the same contract date window does not append
duplicate business keys. Raw responses are retained as immutable timestamped
archives; a rerun creates a new archive rather than overwriting the prior
response.
