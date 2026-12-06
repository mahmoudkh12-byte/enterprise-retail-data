"""Read Phase 1 source files from the immutable Raw container."""

from __future__ import annotations

from typing import Any

from ingestion.schemas import build_spark_schema

CSV_OPTIONS = {
    "header": "true",
    "encoding": "UTF-8",
    "mode": "PERMISSIVE",
    "columnNameOfCorruptRecord": "_corrupt_record",
    "enforceSchema": "false",
}


def _raw_path(raw_root: str, relative_path: str) -> str:
    """Join a container root and relative source path without changing either."""
    return f"{raw_root.rstrip('/')}/{relative_path.lstrip('/')}"


def _read_csv(spark: Any, path: str, schema: Any):
    """Read CSV with a supplied schema; schema inference is deliberately disabled."""
    reader = spark.read.format("csv")
    for key, value in CSV_OPTIONS.items():
        reader = reader.option(key, value)
    return reader.schema(schema).load(path)


def read_master_sources(spark: Any, raw_root: str) -> dict[str, Any]:
    """Read ERP master CSVs using their exact v0.5.0 contract schemas."""
    return {
        entity: _read_csv(
            spark,
            _raw_path(raw_root, f"erp/master/{entity}.csv"),
            build_spark_schema(entity),
        )
        for entity in ("customers", "products", "stores")
    }


def read_inventory_sources(spark: Any, raw_root: str) -> dict[str, Any]:
    """Read both CDC deliveries without sorting or applying inventory state."""
    schema = build_spark_schema("inventory_cdc_change_record")
    return {
        variant: _read_csv(
            spark,
            _raw_path(raw_root, f"erp/inventory/{variant}_cdc_events.csv"),
            schema,
        )
        for variant in ("baseline", "messy")
    }


def _attach_pos_partition_columns(dataframe: Any):
    """Extract directory partition values while retaining the file's business_date."""
    from pyspark.sql import functions as F

    source_path = F.input_file_name()
    return (
        dataframe
        .withColumn("branch_id", F.regexp_extract(source_path, r"branch_id=([^/]+)", 1))
        .withColumn(
            "_partition_business_date",
            F.regexp_extract(source_path, r"business_date=([^/]+)", 1),
        )
    )


def read_pos_daily(spark: Any, raw_root: str):
    """Read all daily POS deliveries and retain branch/date partition lineage.

    recursiveFileLookup avoids Spark's implicit partition inference because
    business_date is present both in the CSV row and in the directory path.
    The path-derived value is kept separately for an explicit consistency check.
    """
    path = _raw_path(raw_root, "pos/daily")
    reader = spark.read.format("csv")
    for key, value in CSV_OPTIONS.items():
        reader = reader.option(key, value)
    reader = (
        reader.option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.csv")
        .schema(build_spark_schema("raw_pos_daily"))
    )
    return _attach_pos_partition_columns(reader.load(path))


def read_metadata_sources(spark: Any, raw_root: str) -> dict[str, Any]:
    """Read the issue manifest with a schema and the JSON summary as raw text."""
    manifest = _read_csv(
        spark,
        _raw_path(raw_root, "meta/problems_manifest.csv"),
        build_spark_schema("problems_manifest"),
    )
    summary = (
        spark.read
        .format("text")
        .load(_raw_path(raw_root, "meta/generation_summary.json"))
    )
    return {"problems_manifest": manifest, "generation_summary_text": summary}


def read_phase1_raw(spark: Any, raw_root: str) -> dict[str, Any]:
    """Read all currently supplied Phase 1 Raw sources; never writes to Raw."""
    return {
        "master": read_master_sources(spark, raw_root),
        "inventory": read_inventory_sources(spark, raw_root),
        "pos_daily": read_pos_daily(spark, raw_root),
        "metadata": read_metadata_sources(spark, raw_root),
    }
