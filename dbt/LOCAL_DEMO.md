# Local demo target (DuckDB)

The `local` target runs this same dbt project, with the same 22 models and the
same tests, against a local DuckDB file. It needs no cloud connection, no Java
and no Spark. It exists so the analytics layer can be demonstrated and verified
end to end; it does not replace the Spark target.

The `spark` and `synapse` targets in `profiles.yml` are unchanged.

## One-time setup

```bash
pip install dbt-duckdb
python scripts/build_local_demo.py
```

`build_local_demo.py` generates eleven contract-shaped source files into
`local_demo/` (deterministic synthetic data, fixed seed) and loads them into
`local_demo.duckdb` under the `silver` and `gold` schemas. It also writes
`seeds/dates.csv`, the calendar days used by `dim_date`.

## Run

```bash
set DBT_TARGET=local          # PowerShell: $env:DBT_TARGET="local"
dbt seed
dbt run
dbt test
```

Expected: 2 seeds, 22 models built, 141 tests passing.

## What it proves, and what it does not

It proves the models compile and run, the DAG is wired correctly, the column
names match the contract, the joins resolve, and every test passes on real rows.

It does not prove the Spark or Synapse connection, Delta write behaviour, or the
volumes and data of the real lakehouse. Those belong to the Spark target.

## Why the model SQL is engine-neutral

Every model except one line is plain SQL that both Spark and DuckDB accept. The
single exception is the timezone conversion in `int_sales_lines`, which is
guarded:

```
{% if target.type == 'duckdb' %}    timezone(...)      {% else %}    from_utc_timestamp(...)      {% endif %}
```

With `target.type == 'spark'` the guard renders the original Spark SQL byte for
byte; nothing about the Spark path changes.

`dim_date` reads the `dates` seed instead of a date function, so it needs no
adapter-specific SQL at all.

## The real target: dbt on the Synapse Spark pool

A Synapse Spark pool has no HiveServer2 thrift port, so `dbt-spark` cannot
connect to it over the network with `method: thrift`, `odbc` or `http`. The
supported route is to run dbt inside the pool, where a Spark session already
exists, using `method: session`:

1. Open the workspace `syn-retail20` and create or open a notebook on `sparkpool`.
2. In the first cell: `%pip install dbt-spark[PyHive] pandas`
3. Restart the session after the install, then clone the repository into the
   notebook's local storage and `cd` into `dbt/`.
4. Add the `notebook` target to `profiles.yml`:

```yaml
    notebook:
      type: spark
      method: session
      schema: "{{ env_var('DBT_SCHEMA', 'gold') }}"
      threads: 4
```

5. Run `dbt deps`, then `dbt run` with `DBT_TARGET=notebook`. The session in the
   notebook is the one dbt uses, so the workspace identity's ADLS access applies.

This path is documented but untested in this repository: it depends on the pool
accepting the pip install and on the Silver and Gold tables existing.
