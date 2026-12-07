# dbt analytics layer

Built on the approved Phase 1 data contract (`contracts/data_contract.yaml`) and
the Star Schema decision log (`docs/architecture/decisions.md`).

## Layers

| Layer | Materialization | Purpose |
| --- | --- | --- |
| `models/staging` | view | Type, clean and deduplicate the lakehouse tables, and rename every column to its contract name. |
| `models/intermediate` | view | Business joins: unified sales lines, inventory current state replayed from CDC, store-level weather. |
| `models/marts` | delta table | Star schema: `dim_*` dimensions, `fct_*` facts, plus daily and per-product KPI aggregates. |

Staging reads the Silver Delta tables, plus the Gold inventory snapshot that the
Spark layer publishes as of each weekly cutoff.

## Models

**Staging** `stg_products`, `stg_stores`, `stg_customers`,
`stg_inventory_cdc`, `stg_pos_transactions`, `stg_pos_transaction_lines`,
`stg_online_orders`, `stg_online_order_items`, `stg_fx_rates`,
`stg_weather_observations`, `stg_inventory_snapshot`.

**Intermediate** `int_sales_lines`, `int_inventory_current`,
`int_weather_by_store`.

**Dimensions** `dim_date`, `dim_product`, `dim_store`, `dim_customer`.

**Facts** `fct_sales` (one row per sold product line: completed POS lines plus
delivered online items), `fct_daily_sales`, `fct_inventory_snapshot` (one row per
snapshot date, product and store), `fct_inventory_current`.

## Business rules applied

- Only `completed` POS lines and `delivered` online items reach `fct_sales`.
  Cancelled transactions and non-delivered orders are retained upstream and
  excluded here.
- Anonymous POS sales map to the `UNKNOWN` customer member; online sales map to
  the `ONLINE` store member. No extra ERP store or customer is invented.
- `sale_date` is derived from the transaction or order timestamp converted from
  UTC to `Africa/Cairo` by name, not with a fixed offset.
- `total_cost = quantity * products.unit_cost` as a load-time snapshot, and
  `profit = line_total - total_cost`.
- `DimStore.region` is looked up from the `city_coordinates` seed; it is never
  hard-coded in a model.
- FX rates are a reference table only. No sales measure is converted, and no
  currency column is added to the star schema.
- Weather is city-level: every store in a city receives the same observation.
- Inventory current state keeps tombstone rows (`is_deleted = true`) so a late
  older event cannot resurrect a deleted product-store key. `fct_inventory_current`
  is the consumer-facing view that filters them out.
- Inventory `quantity_on_hand` is semi-additive: never sum it across
  `snapshot_date`.

## Run

```bash
cd dbt
dbt seed       # loads seeds/city_coordinates.csv
dbt run
dbt test
```

`dbt deps` is only needed if a model starts using `dbt_utils`; nothing in this
project requires it today, and the only generic test used
(`unique_combo`) is defined in `macros/`.

Connection values come from environment variables, see `profiles.yml`.
`DBT_TARGET` selects the target: `spark` (default) or `synapse`.

## Tests

- `models/staging/schema.yml`: key uniqueness and not-null, accepted values for
  statuses, channels and currencies, and foreign keys to the master entities.
- `models/intermediate/schema.yml`: grain checks for the unified sales lines,
  the inventory current state and the weather expansion.
- `models/marts/schema.yml`: dimension key uniqueness, and foreign keys from
  every fact to its dimensions.
