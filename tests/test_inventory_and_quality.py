from datetime import datetime
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src.quality.data_quality import (
    find_duplicates_by_cols,
    find_shared_phones,
    get_spark_session,
    normalize_phone_and_name,
    run_quality_checks,
    stop_spark_session,
    summarize_manifest_issues,
)
from src.streaming.inventory_stream import (
    clean_and_order_cdc_events,
    compare_with_ground_truth,
    compute_current_inventory,
)


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session("TestCdcMissingScenarios")
    try:
        yield session
    finally:
        stop_spark_session(session)


def _cdc_schema() -> StructType:
    return StructType(
        [
            StructField("product_id", StringType(), True),
            StructField("store_id", StringType(), True),
            StructField("op", StringType(), True),
            StructField("seq", LongType(), True),
            StructField("ts", StringType(), True),
            StructField("quantity_on_hand", DecimalType(18, 3), True),
        ]
    )


def test_inventory_pipeline_and_quality():
    spark_session = get_spark_session("TestInventoryAndQuality")
    try:
        events_data = [
            # seq 1: insert p1 in s1
            ("p1", "s1", "I", "1", "2026-10-01T10:00:00Z", 10.0),
            # seq 1 exact duplicate (same seq & same payload) -> ignored
            ("p1", "s1", "I", "1", "2026-10-01T10:00:00Z", 10.0),
            # seq 2: update p1 in s1
            ("p1", "s1", "U", "2", "2026-10-01T10:05:00Z", 15.0),
            # seq 3: conflicting payload for same seq -> goes to quarantine
            ("p1", "s1", "U", "3", "2026-10-01T10:06:00Z", 99.0),
            ("p1", "s1", "U", "3", "2026-10-01T10:06:00Z", 88.0),
            # seq 4: insert p2 in s1, then seq 5: delete p2 in s1
            ("p2", "s1", "I", "4", "2026-10-01T10:02:00Z", 5.0),
            ("p2", "s1", "D", "5", "2026-10-01T10:10:00Z", 5.0),
        ]
        columns = ["product_id", "store_id", "op", "seq", "ts", "quantity_on_hand"]
        events_df = spark_session.createDataFrame(events_data, columns)

        ordered_df, quarantine_df = clean_and_order_cdc_events(events_df)

        # seq 1 duplicate collapsed to 1 row; seq 3 conflicting rows sent to quarantine
        assert ordered_df.filter(F.col("seq") == "1").count() == 1
        assert ordered_df.filter(F.col("seq") == "3").count() == 0
        assert quarantine_df.filter(F.col("seq") == "3").count() == 2

        inv_df = compute_current_inventory(ordered_df)
        inv_rows = {row["product_id"]: row for row in inv_df.collect()}

        assert inv_rows["p1"]["quantity_on_hand"] == 15.0
        assert inv_rows["p1"]["is_deleted"] is False

        # Deleted row stays present with is_deleted=True and quantity_on_hand=None
        assert "p2" in inv_rows
        assert inv_rows["p2"]["is_deleted"] is True
        assert inv_rows["p2"]["quantity_on_hand"] is None

        truth_schema = (
            "product_id string, store_id string, quantity_on_hand double, "
            "is_deleted boolean, last_seq long"
        )
        truth_df = spark_session.createDataFrame(
            [
                ("p1", "s1", 15.0, False, 2),
                ("p2", "s1", None, True, 5),
            ],
            schema=truth_schema,
        )

        cmp_df = compare_with_ground_truth(inv_df, truth_df)
        assert cmp_df.filter("is_match = false").count() == 0

        curated_df = spark_session.createDataFrame(
            [("r1", "p1", 15.0), ("r2", "p2", None)],
            ["record_id", "product_id", "qty"],
        )
        manifest_df = spark_session.createDataFrame([("r2", "deleted_item")], ["record_id", "issue"])

        checks = run_quality_checks(curated_df, manifest_df, id_col="record_id")
        assert checks["duplicates"].count() == 0
        assert checks["manifest_matches"].count() == 1
    finally:
        stop_spark_session(spark_session)


def test_quality_phone_normalization_shared_phones_and_manifest():
    spark_session = get_spark_session("TestQualityHelpers")
    try:
        customers_data = [
            ("c1", "  Sara   Ali ", "+20 (100) 111-2233"),
            ("c2", "sara ali", "01001112233"),
            ("c3", "Mona Hassan", "+20-100-111-2233"),
            ("c4", "Nour Adel", "0122 333 4455"),
        ]
        customers_df = spark_session.createDataFrame(
            customers_data, ["customer_id", "full_name", "phone_number"]
        )

        norm_df = normalize_phone_and_name(customers_df)
        norm_rows = {
            row["customer_id"]: (row["normalized_name"], row["normalized_phone"])
            for row in norm_df.collect()
        }
        assert norm_rows["c1"] == ("sara ali", "201001112233")
        assert norm_rows["c2"] == ("sara ali", "01001112233")

        shared_df = find_shared_phones(
            customers_df, phone_col="phone_number", entity_id_col="customer_id"
        )
        shared_phones = {
            row["normalized_phone"]: row["shared_count"] for row in shared_df.collect()
        }
        assert shared_phones.get("201001112233") == 2
        assert "01223334455" not in shared_phones

        dup_names_df = find_duplicates_by_cols(norm_df, ["normalized_name"])
        assert dup_names_df.count() == 1
        assert dup_names_df.first()["count"] == 2

        manifest_data = [
            ("m1", "inventory_count_gap"),
            ("m2", "inventory_count_gap"),
            ("m3", "duplicate_phone_format"),
        ]
        manifest_df = spark_session.createDataFrame(manifest_data, ["record_id", "issue"])
        summary_df = summarize_manifest_issues(manifest_df, issue_col="issue")
        summary_map = {row["issue"]: row["count"] for row in summary_df.collect()}
        assert summary_map["inventory_count_gap"] == 2
        assert summary_map["duplicate_phone_format"] == 1
    finally:
        stop_spark_session(spark_session)


def test_cdc_missing_scenarios_and_last_seq_ground_truth(spark: SparkSession):
    rows = [
        ("P_A", "S1", "I", 1, datetime(2026, 10, 1, 9, 0, 0).isoformat(), Decimal("100.000")),
        ("P_B", "S1", "I", 1, datetime(2026, 10, 1, 9, 5, 0).isoformat(), Decimal("50.000")),
        ("P_C", "S1", "D", 50, datetime(2026, 10, 1, 10, 0, 0).isoformat(), None),
        ("P_C", "S1", "U", 45, datetime(2026, 10, 1, 9, 30, 0).isoformat(), Decimal("25.000")),
        ("P_D", "S1", "D", 50, datetime(2026, 10, 1, 10, 0, 0).isoformat(), None),
        ("P_D", "S1", "I", 60, datetime(2026, 10, 1, 10, 15, 0).isoformat(), Decimal("75.000")),
    ]

    raw_df = spark.createDataFrame(rows, schema=_cdc_schema())
    clean_df, _quarantine_df = clean_and_order_cdc_events(raw_df)
    current_df = compute_current_inventory(clean_df)

    state = {
        (r["product_id"], r["store_id"]): r.asDict()
        for r in current_df.collect()
    }

    assert state[("P_A", "S1")]["last_seq"] == 1
    assert state[("P_A", "S1")]["quantity_on_hand"] == Decimal("100.000")
    assert state[("P_B", "S1")]["last_seq"] == 1
    assert state[("P_B", "S1")]["quantity_on_hand"] == Decimal("50.000")

    assert state[("P_C", "S1")]["is_deleted"] is True
    assert state[("P_C", "S1")]["last_seq"] == 50

    assert state[("P_D", "S1")]["is_deleted"] is False
    assert state[("P_D", "S1")]["quantity_on_hand"] == Decimal("75.000")
    assert state[("P_D", "S1")]["last_seq"] == 60

    gt_schema = StructType(
        [
            StructField("product_id", StringType(), True),
            StructField("store_id", StringType(), True),
            StructField("quantity_on_hand", DecimalType(18, 3), True),
            StructField("is_deleted", BooleanType(), True),
            StructField("last_seq", LongType(), True),
        ]
    )

    mismatched_gt = spark.createDataFrame(
        [
            ("P_B", "S1", Decimal("50.000"), False, 999),
        ],
        schema=gt_schema,
    )
    actual_b = current_df.filter(F.col("product_id") == "P_B").select(
        "product_id",
        "store_id",
        "quantity_on_hand",
        "is_deleted",
        "last_seq",
    )
    comparison = compare_with_ground_truth(
        actual_b,
        mismatched_gt
    )
    assert comparison.first()["is_match"] is False
