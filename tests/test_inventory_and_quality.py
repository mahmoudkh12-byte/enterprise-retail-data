from pyspark.sql import functions as F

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


def test_inventory_pipeline_and_quality():
    spark = get_spark_session("TestInventoryAndQuality")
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
        events_df = spark.createDataFrame(events_data, columns)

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
            "product_id string, store_id string, quantity_on_hand double, is_deleted boolean"
        )
        truth_df = spark.createDataFrame(
            [
                ("p1", "s1", 15.0, False),
                ("p2", "s1", None, True),
            ],
            schema=truth_schema,
        )

        cmp_df = compare_with_ground_truth(inv_df, truth_df)
        assert cmp_df.filter("is_match = false").count() == 0

        curated_df = spark.createDataFrame(
            [("r1", "p1", 15.0), ("r2", "p2", None)],
            ["record_id", "product_id", "qty"],
        )
        manifest_df = spark.createDataFrame([("r2", "deleted_item")], ["record_id", "issue"])

        checks = run_quality_checks(curated_df, manifest_df, id_col="record_id")
        assert checks["duplicates"].count() == 0
        assert checks["manifest_matches"].count() == 1
    finally:
        stop_spark_session(spark)


def test_quality_phone_normalization_shared_phones_and_manifest():
    spark = get_spark_session("TestQualityHelpers")
    try:
        customers_data = [
            ("c1", "  Sara   Ali ", "+20 (100) 111-2233"),
            ("c2", "sara ali", "01001112233"),
            ("c3", "Mona Hassan", "+20-100-111-2233"),
            ("c4", "Nour Adel", "0122 333 4455"),
        ]
        customers_df = spark.createDataFrame(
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
        manifest_df = spark.createDataFrame(manifest_data, ["record_id", "issue"])
        summary_df = summarize_manifest_issues(manifest_df, issue_col="issue")
        summary_map = {row["issue"]: row["count"] for row in summary_df.collect()}
        assert summary_map["inventory_count_gap"] == 2
        assert summary_map["duplicate_phone_format"] == 1
    finally:
        stop_spark_session(spark)
   
