from decimal import Decimal

from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from run_inventory_stream import evaluate_run_quality
from src.quality.data_quality import get_spark_session, stop_spark_session
from src.streaming.inventory_stream import INVENTORY_CDC_SCHEMA

CURATED_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), False),
        StructField("store_id", StringType(), False),
        StructField("quantity_on_hand", DecimalType(18, 3), True),
        StructField("is_deleted", BooleanType(), False),
        StructField("last_seq", LongType(), False),
    ]
)


def test_quality_gate_reads_the_quarantine_written_by_the_stream(tmp_path):
    spark_session = get_spark_session("TestInventoryQualityGate")
    try:
        curated_path = str(tmp_path / "inventory_current")
        quarantine_path = str(tmp_path / "inventory_quarantine")

        curated_df = spark_session.createDataFrame(
            [
                ("P_A", "S1", Decimal("100.000"), False, 1),
                ("P_B", "S1", None, True, 5),
            ],
            schema=CURATED_SCHEMA,
        )
        curated_df.write.format("parquet").mode("overwrite").save(curated_path)

        quarantine_df = spark_session.createDataFrame(
            [
                ("P_C", "S1", "U", 3, None, Decimal("99.000")),
                ("P_C", "S1", "U", 3, None, Decimal("88.000")),
            ],
            schema=INVENTORY_CDC_SCHEMA,
        )
        quarantine_df.write.format("parquet").mode("append").save(quarantine_path)

        result = evaluate_run_quality(spark_session, curated_path, quarantine_path)

        assert result is not None
        assert result["quarantine_count"] == 2
        assert result["null_key_count"] == 0
        assert result["negative_qty_count"] == 0
        assert result["passed"] is True
    finally:
        stop_spark_session(spark_session)


def test_quality_gate_flags_bad_rows_when_nothing_was_quarantined(tmp_path):
    spark_session = get_spark_session("TestInventoryQualityGateFail")
    try:
        curated_path = str(tmp_path / "inventory_current")
        quarantine_path = str(tmp_path / "inventory_quarantine")

        curated_df = spark_session.createDataFrame(
            [
                ("P_A", "S1", Decimal("-5.000"), False, 2),
            ],
            schema=CURATED_SCHEMA,
        )
        curated_df.write.format("parquet").mode("overwrite").save(curated_path)

        result = evaluate_run_quality(spark_session, curated_path, quarantine_path)

        assert result is not None
        assert result["quarantine_count"] == 0
        assert result["negative_qty_count"] == 1
        assert result["violations"] == ["negative_quantity_on_hand"]
        assert result["passed"] is False
    finally:
        stop_spark_session(spark_session)
