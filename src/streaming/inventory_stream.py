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




from decimal import Decimal
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window

QTY_TYPE = DecimalType(18, 3)

INVENTORY_CDC_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("store_id", StringType(), True),
        StructField("op", StringType(), True),
        StructField("seq", LongType(), True),
        StructField("ts", TimestampType(), True),
        StructField("quantity_on_hand", QTY_TYPE, True),
    ]
)

INVENTORY_CURRENT_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), False),
        StructField("store_id", StringType(), False),
        StructField("quantity_on_hand", QTY_TYPE, True),
        StructField("is_deleted", BooleanType(), False),
        StructField("last_seq", LongType(), False),
    ]
)


def read_inventory_cdc_stream(
    spark: SparkSession,
    source_path: str,
    file_format: str = "csv",
    schema: StructType = INVENTORY_CDC_SCHEMA,
) -> DataFrame:
    """Read inventory CDC events stream from CSV (with header) or configured format."""
    reader = spark.readStream.format(file_format).schema(schema)
    if file_format.lower() == "csv":
        reader = reader.option("header", "true")
    return reader.load(source_path)


def _cast_contract_events(df: DataFrame) -> DataFrame:
    """Cast incoming raw/batch events to contract types without dropping rows."""
    return (
        df.withColumn("product_id", F.trim(F.col("product_id").cast("string")))
        .withColumn("store_id", F.trim(F.col("store_id").cast("string")))
        .withColumn("op", F.upper(F.trim(F.col("op").cast("string"))))
        .withColumn("seq", F.col("seq").cast(LongType()))
        .withColumn("ts", F.to_timestamp(F.col("ts")))
        .withColumn("quantity_on_hand", F.col("quantity_on_hand").cast(QTY_TYPE))
    )


def clean_and_order_cdc_events(
    events_df: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """
    1) Group/check duplicates by (product_id, store_id, seq):
       - Same (product_id, store_id, seq) & same payload -> drop exact duplicate.
       - Same (product_id, store_id, seq) & different payload -> send to quarantine.
    2) Check timestamp regression per (product_id, store_id) ordered by seq:
       - If a higher seq has an earlier ts than a lower seq -> send to quarantine.
    3) Return (ordered_df, quarantine_df) with contract columns.
    """
    if events_df.rdd.isEmpty():
        empty_df = events_df.sparkSession.createDataFrame([], INVENTORY_CDC_SCHEMA)
        return empty_df, empty_df

    typed_df = _cast_contract_events(events_df).withColumn(
        "payload_sig",
        F.sha2(
            F.concat_ws(
                "||",
                F.coalesce(F.col("product_id"), F.lit("")),
                F.coalesce(F.col("store_id"), F.lit("")),
                F.coalesce(F.col("op"), F.lit("")),
                F.coalesce(F.col("ts").cast("string"), F.lit("NULL")),
                F.coalesce(F.col("quantity_on_hand").cast("string"), F.lit("NULL")),
            ),
            256,
        ),
    )

    # 1. Conflicting payloads for the exact same (product_id, store_id, seq)
    key_seq_conflicts = (
        typed_df.groupBy("product_id", "store_id", "seq")
        .agg(F.countDistinct("payload_sig").alias("payload_variants"))
        .filter(F.col("payload_variants") > 1)
        .select("product_id", "store_id", "seq")
    )

    conflict_rows_df = typed_df.join(
        F.broadcast(key_seq_conflicts),
        on=["product_id", "store_id", "seq"],
        how="inner",
    )

    # Deduplicate exact duplicates on (product_id, store_id, seq, payload_sig)
    dedup_key_seq_df = (
        typed_df.join(
            F.broadcast(key_seq_conflicts),
            on=["product_id", "store_id", "seq"],
            how="left_anti",
        )
        .dropDuplicates(["product_id", "store_id", "seq", "payload_sig"])
    )

    # 2. Timestamp regression check per (product_id, store_id) along increasing seq
    key_seq_order = Window.partitionBy("product_id", "store_id").orderBy(
        F.col("seq").asc_nulls_last(),
        F.col("ts").asc_nulls_last(),
    )
    max_ts_so_far = Window.partitionBy("product_id", "store_id").orderBy(
        F.col("seq").asc_nulls_last()
    ).rowsBetween(Window.unboundedPreceding, -1)

    with_ts_check = dedup_key_seq_df.withColumn(
        "prev_max_ts", F.max("ts").over(max_ts_so_far)
    ).withColumn(
        "ts_regressed",
        F.when(
            F.col("ts").isNotNull()
            & F.col("prev_max_ts").isNotNull()
            & (F.col("ts") < F.col("prev_max_ts")),
            F.lit(True),
        ).otherwise(F.lit(False)),
    )

    ts_regressed_df = with_ts_check.filter(F.col("ts_regressed")).drop(
        "prev_max_ts", "ts_regressed"
    )

    quarantine_df = (
        conflict_rows_df.drop("payload_sig")
        .unionByName(ts_regressed_df.drop("payload_sig"))
        .dropDuplicates(["product_id", "store_id", "op", "seq", "ts", "quantity_on_hand"])
        .select(
            "product_id",
            "store_id",
            "op",
            "seq",
            "ts",
            "quantity_on_hand",
        )
    )

    ordered_df = (
        with_ts_check.filter(~F.col("ts_regressed"))
        .orderBy(
            F.col("product_id").asc_nulls_last(),
            F.col("store_id").asc_nulls_last(),
            F.col("seq").asc_nulls_last(),
            F.col("ts").asc_nulls_last(),
        )
        .withColumn("_order_win", key_seq_order)
        .drop("_order_win", "prev_max_ts", "ts_regressed", "payload_sig")
        .select(
            "product_id",
            "store_id",
            "op",
            "seq",
            "ts",
            "quantity_on_hand",
        )
    )

    return ordered_df, quarantine_df


def compute_current_inventory(ordered_events_df: DataFrame) -> DataFrame:
    """
    Compute current inventory per (product_id, store_id) using highest seq.
    - 'D' keeps the row with is_deleted=True and quantity_on_hand=None (null).
    - Higher seq after 'D' (e.g., 'I' at seq 120 after 'D' at seq 110) brings item back.
    - Lower seq after 'D' (e.g., 'U' at seq 105 after 'D' at seq 110) does not override seq 110.
    - Output columns match contract: product_id, store_id, quantity_on_hand, is_deleted, last_seq.
    """
    if ordered_events_df.rdd.isEmpty():
        return ordered_events_df.sparkSession.createDataFrame([], INVENTORY_CURRENT_SCHEMA)

    typed_events = _cast_contract_events(ordered_events_df)

    latest_window = Window.partitionBy("product_id", "store_id").orderBy(
        F.col("seq").desc_nulls_last(),
        F.col("ts").desc_nulls_last(),
    )

    latest_df = (
        typed_events.withColumn("_rn", F.row_number().over(latest_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    return latest_df.select(
        F.col("product_id"),
        F.col("store_id"),
        F.when(F.col("op") == "D", F.lit(None).cast(QTY_TYPE))
        .otherwise(F.col("quantity_on_hand").cast(QTY_TYPE))
        .alias("quantity_on_hand"),
        F.when(F.col("op") == "D", F.lit(True))
        .otherwise(F.lit(False))
        .cast(BooleanType())
        .alias("is_deleted"),
        F.col("seq").cast(LongType()).alias("last_seq"),
    )


def compare_with_ground_truth(
    actual_df: DataFrame,
    expected_df: DataFrame,
    tol: Decimal = Decimal("0.001"),
) -> DataFrame:
    """
    Compare actual inventory against ground truth on (product_id, store_id)
    checking quantity_on_hand, is_deleted, and last_seq per contract and ADR-009.
    """
    act_norm = (
        actual_df.withColumn("product_id", F.col("product_id").cast("string"))
        .withColumn("store_id", F.col("store_id").cast("string"))
        .withColumn("actual_qty", F.col("quantity_on_hand").cast(QTY_TYPE))
        .withColumn("actual_deleted", F.coalesce(F.col("is_deleted").cast(BooleanType()), F.lit(False)))
        .withColumn("actual_last_seq", F.col("last_seq").cast(LongType()))
    )

    exp_norm = (
        expected_df.withColumn("product_id", F.col("product_id").cast("string"))
        .withColumn("store_id", F.col("store_id").cast("string"))
        .withColumn("expected_qty", F.col("quantity_on_hand").cast(QTY_TYPE))
        .withColumn("expected_deleted", F.coalesce(F.col("is_deleted").cast(BooleanType()), F.lit(False)))
        .withColumn("expected_last_seq", F.col("last_seq").cast(LongType()))
    )

    joined = act_norm.alias("a").join(
        exp_norm.alias("e"),
        on=["product_id", "store_id"],
        how="full_outer",
    )

    qty_ok = (
        F.when(F.col("actual_qty").isNull() & F.col("expected_qty").isNull(), F.lit(True))
        .when(
            F.col("actual_qty").isNotNull()
            & F.col("expected_qty").isNotNull()
            & (F.abs(F.col("actual_qty") - F.col("expected_qty")) <= F.lit(float(tol))),
            F.lit(True),
        )
        .otherwise(F.lit(False))
    )

    deleted_ok = F.col("actual_deleted") == F.col("expected_deleted")
    seq_ok = (
        F.when(
            F.col("actual_last_seq").isNull() & F.col("expected_last_seq").isNull(),
            F.lit(True),
        )
        .otherwise(F.col("actual_last_seq") == F.col("expected_last_seq"))
    )

    return joined.select(
        "product_id",
        "store_id",
        "actual_qty",
        "expected_qty",
        "actual_deleted",
        "expected_deleted",
        "actual_last_seq",
        "expected_last_seq",
        (qty_ok & deleted_ok & seq_ok).alias("is_match"),
    )


def merge_inventory_batch(
    spark: SparkSession,
    batch_df: DataFrame,
    target_delta_path: str,
    quarantine_path: str | None = None,
) -> None:
    """
    foreachBatch handler: clean/order batch, route bad/regressed rows to quarantine,
    and MERGE into Delta table at target_delta_path when source.seq > target.last_seq.
    """
    ordered_df, quarantine_df = clean_and_order_cdc_events(batch_df)

    if quarantine_path is not None and not quarantine_df.rdd.isEmpty():
        quarantine_df.write.format("parquet").mode("append").save(quarantine_path)

    updates_df = compute_current_inventory(ordered_df)
    if updates_df.rdd.isEmpty():
        return

    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, target_delta_path):
        updates_df.write.format("delta").mode("overwrite").save(target_delta_path)
        return

    delta_table = DeltaTable.forPath(spark, target_delta_path)
    (
        delta_table.alias("target")
        .merge(
            updates_df.alias("source"),
            "target.product_id = source.product_id AND target.store_id = source.store_id",
        )
        .whenMatchedUpdate(
            condition="source.last_seq > target.last_seq",
            set={
                "quantity_on_hand": "source.quantity_on_hand",
                "is_deleted": "source.is_deleted",
                "last_seq": "source.last_seq",
            },
        )
        .whenNotMatchedInsert(
            values={
                "product_id": "source.product_id",
                "store_id": "source.store_id",
                "quantity_on_hand": "source.quantity_on_hand",
                "is_deleted": "source.is_deleted",
                "last_seq": "source.last_seq",
            }
        )
        .execute()
    )


def start_inventory_stream(
    spark: SparkSession,
    source_path: str,
    target_delta_path: str,
    checkpoint_path: str,
    quarantine_path: str | None = None,
    file_format: str = "csv",
):
    """Start structured streaming query using foreachBatch + Delta MERGE."""
    stream_df = read_inventory_cdc_stream(spark, source_path, file_format=file_format)
    return (
        stream_df.writeStream.foreachBatch(
            lambda batch_df, batch_id: merge_inventory_batch(
                spark=spark,
                batch_df=batch_df,
                target_delta_path=target_delta_path,
                quarantine_path=quarantine_path,
            )
        )
        .option("checkpointLocation", checkpoint_path)
        .start()
    )



