"""Run the inventory CDC structured stream end to end.

Starts the streaming query defined in ``src.streaming.inventory_stream`` so the
inventory pipeline can be demonstrated outside a notebook: it reads the CDC
files from ``--source-path``, merges each micro-batch into the Delta table at
``--target-path``, routes bad or regressed rows to ``--quarantine-path`` and
keeps its streaming state in ``--checkpoint-path``.

Install the streaming dependencies first::

    pip install -r requirements-streaming.txt

Then run from the repository root::

    python run_inventory_stream.py \
        --source-path data/landing/inventory_cdc \
        --target-path data/curated/inventory_current \
        --checkpoint-path data/checkpoints/inventory_stream \
        --quarantine-path data/quarantine/inventory_cdc

Press Ctrl+C to stop the query. When the query stops, the curated table and the
rows written to ``--quarantine-path`` are checked by the inventory quality gate
in ``src.quality.data_quality`` and the result is printed.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.quality.data_quality import evaluate_inventory_quality_gate
from src.streaming.inventory_stream import INVENTORY_CDC_SCHEMA, start_inventory_stream


def build_spark_session(app_name: str = "InventoryStreaming") -> SparkSession:
    """Create a SparkSession with UTC timezone and the Delta Lake extensions."""
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Start the inventory CDC stream and merge it into Delta.",
    )
    parser.add_argument(
        "--source-path",
        default="data/landing/inventory_cdc",
        help="Directory holding the inventory CDC files (default: %(default)s).",
    )
    parser.add_argument(
        "--target-path",
        default="data/curated/inventory_current",
        help="Delta table path holding current inventory (default: %(default)s).",
    )
    parser.add_argument(
        "--checkpoint-path",
        default="data/checkpoints/inventory_stream",
        help="Streaming checkpoint directory (default: %(default)s).",
    )
    parser.add_argument(
        "--quarantine-path",
        default="data/quarantine/inventory_cdc",
        help="Parquet path for quarantined rows (default: %(default)s).",
    )
    parser.add_argument(
        "--file-format",
        default="csv",
        help="Source file format (default: %(default)s).",
    )
    parser.add_argument(
        "--await-seconds",
        type=int,
        default=None,
        help="Stop waiting after this many seconds; omit to wait until Ctrl+C.",
    )
    return parser.parse_args()


def load_curated_table(spark: SparkSession, curated_path: str) -> DataFrame:
    """Read the curated inventory table, as Delta when the path holds a Delta log."""
    if (Path(curated_path) / "_delta_log").is_dir():
        return spark.read.format("delta").load(curated_path)
    return spark.read.format("parquet").load(curated_path)


def load_quarantine(spark: SparkSession, quarantine_path: str) -> DataFrame:
    """Read the quarantine rows the stream wrote, or an empty frame when none were."""
    quarantine_dir = Path(quarantine_path)
    has_rows = quarantine_dir.is_dir() and any(
        path.suffix == ".parquet" for path in quarantine_dir.rglob("*.parquet")
    )
    if not has_rows:
        return spark.createDataFrame([], INVENTORY_CDC_SCHEMA)
    return spark.read.format("parquet").load(quarantine_path)


def print_quality_result(result: dict) -> None:
    """Print the inventory quality gate outcome in a readable form."""
    verdict = "PASSED" if result["passed"] else "FAILED"
    print(f"Inventory quality gate : {verdict}")
    print(f"  violations           : {result['violations'] or 'none'}")
    print(f"  null/empty key rows  : {result['null_key_count']}")
    print(f"  negative qty rows    : {result['negative_qty_count']}")
    print(f"  quarantined rows     : {result['quarantine_count']}")


def evaluate_run_quality(
    spark: SparkSession,
    curated_path: str,
    quarantine_path: str,
) -> dict | None:
    """Run the inventory quality gate over the curated table and the quarantine."""
    if not Path(curated_path).is_dir():
        print(
            "Inventory quality gate : SKIPPED "
            f"(no curated table at {curated_path})"
        )
        return None

    curated_df = load_curated_table(spark, curated_path)
    quarantine_df = load_quarantine(spark, quarantine_path)
    result = evaluate_inventory_quality_gate(curated_df, quarantine_df)
    print_quality_result(result)
    return result


def main() -> None:
    args = parse_args()
    for path in (args.target_path, args.checkpoint_path, args.quarantine_path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    query = start_inventory_stream(
        spark=spark,
        source_path=args.source_path,
        target_delta_path=args.target_path,
        checkpoint_path=args.checkpoint_path,
        quarantine_path=args.quarantine_path,
        file_format=args.file_format,
    )
    print(f"Inventory stream started: {query.id}")
    print(f"  source     : {args.source_path}")
    print(f"  target     : {args.target_path}")
    print(f"  checkpoint : {args.checkpoint_path}")
    print(f"  quarantine : {args.quarantine_path}")

    try:
        if args.await_seconds is None:
            query.awaitTermination()
        else:
            query.awaitTermination(args.await_seconds)
    except KeyboardInterrupt:
        print("Stopping inventory stream...")
    finally:
        if query.isActive:
            query.stop()
        evaluate_run_quality(spark, args.target_path, args.quarantine_path)
        spark.stop()


if __name__ == "__main__":
    main()
