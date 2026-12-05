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
