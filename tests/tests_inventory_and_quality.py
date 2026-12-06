from src.quality.data_quality import get_spark_session, run_quality_checks, stop_spark_session
from src.streaming.inventory_stream import (
    clean_and_order_cdc_events,
    compare_with_ground_truth,
    compute_current_inventory,
)


def test_inventory_pipeline_and_quality():
    spark = get_spark_session("TestInventoryAndQuality")
    try:
        events_data = [
            ("e1", "p1", "s1", "insert", 10.0, "2026-10-01T10:00:00Z"),
            ("e1", "p1", "s1", "insert", 10.0, "2026-10-01T10:00:00Z"),  # duplicate event_id
            ("e2", "p1", "s1", "update", 15.0, "2026-10-01T10:05:00Z"),
            ("e3", "p2", "s1", "insert", 5.0, "2026-10-01T10:02:00Z"),
            ("e4", "p2", "s1", "delete", 0.0, "2026-10-01T10:10:00Z"),
        ]
        events_df = spark.createDataFrame(
            events_data, ["event_id", "product_id", "store_id", "op", "quantity", "event_time"]
        )

        ordered_df = clean_and_order_cdc_events(events_df)
        assert ordered_df.count() == 4

        inv_df = compute_current_inventory(ordered_df)
        truth_data = [
            ("p1", "s1", 15.0),
            ("p2", "s1", 0.0),
        ]
        truth_df = spark.createDataFrame(truth_data, ["product_id", "store_id", "quantity"])

        cmp_df = compare_with_ground_truth(inv_df, truth_df)
        assert cmp_df.filter("is_match = false").count() == 0

        curated_df = spark.createDataFrame(
            [("r1", "p1", 15.0), ("r2", "p2", 0.0)],
            ["record_id", "product_id", "qty"],
        )
        manifest_df = spark.createDataFrame([("r2", "deleted_item")], ["record_id", "issue"])

        checks = run_quality_checks(curated_df, manifest_df, id_col="record_id")
        assert checks["duplicates"].count() == 0
        assert checks["manifest_matches"].count() == 1
    finally:
        stop_spark_session(spark)

from src.quality.data_quality import (
    find_duplicates_by_cols,
    find_shared_phones,
    get_spark_session,
    normalize_phone_and_name,
    stop_spark_session,
    summarize_manifest_issues,
)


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

 ---------------------------------------

        norm_df = normalize_phone_and_name(customers_df)
        norm_rows = {
            row["customer_id"]: (row["normalized_name"], row["normalized_phone"])
            for row in norm_df.collect()
        }
        assert norm_rows["c1"] == ("sara ali", "201001112233")
        assert norm_rows["c2"] == ("sara ali", "01001112233")

-------------------------------------------------------------------

        shared_df = find_shared_phones(customers_df, phone_col="phone_number", entity_id_col="customer_id")
        shared_phones = {row["normalized_phone"]: row["shared_count"] for row in shared_df.collect()}
        assert shared_phones.get("201001112233") == 2
        assert "01223334455" not in shared_phones
--------------------------------------------------------------

        dup_names_df = find_duplicates_by_cols(norm_df, ["normalized_name"])
        assert dup_names_df.count() == 1
        assert dup_names_df.first()["count"] == 2

        ------------------------------------------------------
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
