from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from pyspark.sql.window import Window

INVENTORY_CDC_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("store_id", StringType(), True),
        StructField("op", StringType(), True),
        StructField("seq", StringType(), True),
        StructField("ts", StringType(), True),
        StructField("quantity_on_hand", DoubleType(), True),
    ]
)


def read_inventory_cdc_stream(
    spark: SparkSession,
    source_path: str,
    file_format: str = "json",
    schema: StructType = INVENTORY_CDC_SCHEMA,
) -> DataFrame:
    """Read inventory CDC events stream using the contract schema."""
    return (
        spark.readStream.format(file_format)
        .schema(schema)
        .load(source_path)
    )


def clean_and_order_cdc_events(
    events_df: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """
    Separate conflicting duplicates (same seq, different payload) into quarantine_df,
    drop exact duplicates (same seq and same payload), and order valid events by seq and ts.
    """
    if events_df.rdd.isEmpty():
        empty_df = events_df.sparkSession.createDataFrame([], INVENTORY_CDC_SCHEMA)
        return empty_df, empty_df

    normalized_df = (
        events_df.withColumn("op", F.upper(F.trim(F.col("op"))))
        .withColumn("event_ts", F.to_timestamp(F.col("ts")))
        .withColumn("seq_num", F.col("seq").cast("long"))
        .withColumn(
            "payload_sig",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.coalesce(F.col("product_id").cast("string"), F.lit("")),
                    F.coalesce(F.col("store_id").cast("string"), F.lit("")),
                    F.coalesce(F.col("op").cast("string"), F.lit("")),
                    F.coalesce(F.col("ts").cast("string"), F.lit("")),
                    F.coalesce(F.col("quantity_on_hand").cast("string"), F.lit("NULL")),
                ),
                256,
            ),
        )
    )

    distinct_payloads_per_seq = (
        normalized_df.groupBy("seq")
        .agg(F.countDistinct("payload_sig").alias("distinct_payload_count"))
        .filter(F.col("distinct_payload_count") > 1)
        .select("seq")
    )

    quarantine_df = (
        normalized_df.join(F.broadcast(distinct_payloads_per_seq), on="seq", how="inner")
        .drop("event_ts", "seq_num", "payload_sig")
    )

    valid_df = (
        normalized_df.join(F.broadcast(distinct_payloads_per_seq), on="seq", how="left_anti")
        .dropDuplicates(["seq", "payload_sig"])
    )

    ordered_df = (
        valid_df.orderBy(
            F.col("seq_num").asc_nulls_last(),
            F.col("event_ts").asc_nulls_last(),
            F.col("seq").asc_nulls_last(),
        )
        .drop("event_ts", "seq_num", "payload_sig")
    )

    return ordered_df, quarantine_df


def compute_current_inventory(ordered_events_df: DataFrame) -> DataFrame:
    """
    Compute current inventory state per (product_id, store_id).
    Delete ('D') keeps the row with is_deleted=True and quantity_on_hand=None (null).
    """
    out_schema = (
        "product_id string, store_id string, quantity_on_hand double, "
        "is_deleted boolean, last_seq string, last_ts string"
    )
    if ordered_events_df.rdd.isEmpty():
        return ordered_events_df.sparkSession.createDataFrame([], out_schema)

    prepared_df = (
        ordered_events_df.withColumn("op_clean", F.upper(F.trim(F.col("op"))))
        .withColumn("event_ts", F.to_timestamp(F.col("ts")))
        .withColumn("seq_num", F.col("seq").cast("long"))
    )

    latest_window = Window.partitionBy("product_id", "store_id").orderBy(
        F.col("seq_num").desc_nulls_last(),
        F.col("event_ts").desc_nulls_last(),
        F.col("seq").desc_nulls_last(),
    )

    latest_df = (
        prepared_df.withColumn("_rn", F.row_number().over(latest_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    return latest_df.select(
        F.col("product_id"),
        F.col("store_id"),
        F.when(F.col("op_clean") == "D", F.lit(None).cast("double"))
        .otherwise(F.col("quantity_on_hand").cast("double"))
        .alias("quantity_on_hand"),
        F.when(F.col("op_clean") == "D", F.lit(True))
        .otherwise(F.lit(False))
        .alias("is_deleted"),
        F.col("seq").alias("last_seq"),
        F.col("ts").alias("last_ts"),
    )


def compare_with_ground_truth(
    actual_df: DataFrame,
    expected_df: DataFrame,
    tol: float = 1e-6,
) -> DataFrame:
    """
    Compare computed inventory against ground truth per (product_id, store_id),
    handling null quantity_on_hand for deleted items.
    """
    joined_df = (
        actual_df.alias("act")
        .join(
            expected_df.alias("exp"),
            on=["product_id", "store_id"],
            how="full_outer",
        )
        .withColumn("actual_qty", F.col("act.quantity_on_hand").cast("double"))
        .withColumn("expected_qty", F.col("exp.quantity_on_hand").cast("double"))
        .withColumn(
            "actual_deleted",
            F.coalesce(F.col("act.is_deleted"), F.lit(False)),
        )
        .withColumn(
            "expected_deleted",
            F.coalesce(F.col("exp.is_deleted"), F.lit(False)),
        )
        .withColumn(
            "qty_matches",
            F.when(
                F.col("actual_qty").isNull() & F.col("expected_qty").isNull(),
                F.lit(True),
            )
            .when(
                F.col("actual_qty").isNotNull()
                & F.col("expected_qty").isNotNull()
                & (F.abs(F.col("actual_qty") - F.col("expected_qty")) <= F.lit(tol)),
                F.lit(True),
            )
            .otherwise(F.lit(False)),
        )
        .withColumn(
            "is_match",
            F.col("qty_matches") & (F.col("actual_deleted") == F.col("expected_deleted")),
        )
    )

    return joined_df.select(
        "product_id",
        "store_id",
        "actual_qty",
        "expected_qty",
        "actual_deleted",
        "expected_deleted",
        "is_match",
    )
