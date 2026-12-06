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


def _cast_and_flag_contract_events(df: DataFrame) -> DataFrame:
    """
    Cast incoming events to contract types and flag rows with invalid casts
    instead of silently letting bad values become null in valid rows.
    """
    raw_product = F.trim(F.col("product_id").cast("string"))
    raw_store = F.trim(F.col("store_id").cast("string"))
    raw_op = F.upper(F.trim(F.col("op").cast("string")))
    raw_seq_str = F.trim(F.col("seq").cast("string"))
    raw_ts_str = F.trim(F.col("ts").cast("string"))
    raw_qty_str = F.trim(F.col("quantity_on_hand").cast("string"))

    cast_seq = raw_seq_str.cast(LongType())
    cast_ts = F.to_timestamp(F.col("ts"))
    cast_qty = raw_qty_str.cast(QTY_TYPE)

    invalid_seq = (
        raw_seq_str.isNotNull()
        & (raw_seq_str != "")
        & (F.lower(raw_seq_str) != "null")
        & cast_seq.isNull()
    ) | cast_seq.isNull()

    invalid_ts = (
        raw_ts_str.isNotNull()
        & (raw_ts_str != "")
        & (F.lower(raw_ts_str) != "null")
        & cast_ts.isNull()
    )

    invalid_qty = (
        raw_qty_str.isNotNull()
        & (raw_qty_str != "")
        & (F.lower(raw_qty_str) != "null")
        & cast_qty.isNull()
    )

    invalid_keys = (
        raw_product.isNull()
        | (raw_product == "")
        | raw_store.isNull()
        | (raw_store == "")
    )

    invalid_op = ~raw_op.isin("I", "U", "D")

    has_cast_error = (
        invalid_keys | invalid_op | invalid_seq | invalid_ts | invalid_qty
    )

    return (
        df.withColumn("product_id", raw_product)
        .withColumn("store_id", raw_store)
        .withColumn("op", raw_op)
        .withColumn("seq", cast_seq)
        .withColumn("ts", cast_ts)
        .withColumn("quantity_on_hand", cast_qty)
        .withColumn("_has_cast_error", has_cast_error)
    )


def _cast_contract_events(df: DataFrame) -> DataFrame:
    """Cast incoming raw/batch events to contract types."""
    return _cast_and_flag_contract_events(df).drop("_has_cast_error")


def clean_and_order_cdc_events(
    events_df: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """
    1) Route invalid/failed-cast rows to quarantine.
    2) Group/check duplicates by (product_id, store_id, seq):
       - Same (product_id, store_id, seq) & same payload -> drop exact duplicate.
       - Same (product_id, store_id, seq) & different payload -> send to quarantine.
    3) Check timestamp regression per (product_id, store_id) ordered by seq:
       - If a higher seq has an earlier ts than a lower seq -> send to quarantine.
    4) Return (ordered_df, quarantine_df) with contract columns.
    """
    contract_cols = ["product_id", "store_id", "op", "seq", "ts", "quantity_on_hand"]

    if events_df.rdd.isEmpty():
        empty_df = events_df.sparkSession.createDataFrame([], INVENTORY_CDC_SCHEMA)
        return empty_df, empty_df

    flagged_df = _cast_and_flag_contract_events(events_df)
    cast_error_df = flagged_df.filter(F.col("_has_cast_error")).drop("_has_cast_error")

    typed_df = (
        flagged_df.filter(~F.col("_has_cast_error"))
        .drop("_has_cast_error")
        .withColumn(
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
    ).drop("payload_sig")

    # Deduplicate exact duplicates on (product_id, store_id, seq, payload_sig)
    dedup_key_seq_df = (
        typed_df.join(
            F.broadcast(key_seq_conflicts),
            on=["product_id", "store_id", "seq"],
            how="left_anti",
        )
        .dropDuplicates(["product_id", "store_id", "seq", "payload_sig"])
        .drop("payload_sig")
    )

    # 2. Timestamp regression check per (product_id, store_id) along increasing seq
    max_ts_so_far = (
        Window.partitionBy("product_id", "store_id")
        .orderBy(F.col("seq").asc_nulls_last())
        .rowsBetween(Window.unboundedPreceding, -1)
    )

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
        cast_error_df.unionByName(conflict_rows_df)
        .unionByName(ts_regressed_df)
        .dropDuplicates(contract_cols)
        .select(*contract_cols)
    )

    ordered_df = (
        with_ts_check.filter(~F.col("ts_regressed"))
        .drop("prev_max_ts", "ts_regressed")
        .orderBy(
            F.col("product_id").asc_nulls_last(),
            F.col("store_id").asc_nulls_last(),
            F.col("seq").asc_nulls_last(),
            F.col("ts").asc_nulls_last(),
        )
        .select(*contract_cols)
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
        .withColumn(
            "actual_deleted",
            F.coalesce(F.col("is_deleted").cast(BooleanType()), F.lit(False)),
        )
        .withColumn("actual_last_seq", F.col("last_seq").cast(LongType()))
    )

    exp_norm = (
        expected_df.withColumn("product_id", F.col("product_id").cast("string"))
        .withColumn("store_id", F.col("store_id").cast("string"))
        .withColumn("expected_qty", F.col("quantity_on_hand").cast(QTY_TYPE))
        .withColumn(
            "expected_deleted",
            F.coalesce(F.col("is_deleted").cast(BooleanType()), F.lit(False)),
        )
        .withColumn("expected_last_seq", F.col("last_seq").cast(LongType()))
    )

    joined = act_norm.alias("a").join(
        exp_norm.alias("e"),
        on=["product_id", "store_id"],
        how="full_outer",
    )

    qty_ok = (
        F.when(
            F.col("actual_qty").isNull() & F.col("expected_qty").isNull(),
            F.lit(True),
        )
        .when(
            F.col("actual_qty").isNotNull()
            & F.col("expected_qty").isNotNull()
            & (F.abs(F.col("actual_qty") - F.col("expected_qty")) <= F.lit(float(tol))),
            F.lit(True),
        )
        .otherwise(F.lit(False))
    )

    deleted_ok = F.col("actual_deleted") == F.col("expected_deleted")
    seq_ok = F.when(
        F.col("actual_last_seq").isNull() & F.col("expected_last_seq").isNull(),
        F.lit(True),
    ).otherwise(F.col("actual_last_seq") == F.col("expected_last_seq"))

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



