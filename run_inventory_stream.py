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

Press Ctrl+C to stop the query.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import SparkSession

from src.streaming.inventory_stream import start_inventory_stream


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
        spark.stop()


if __name__ == "__main__":
    main()
