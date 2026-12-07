from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def get_spark_session(app_name: str = "CuratedDataQuality") -> SparkSession:
    """Create a SparkSession with UTC timezone."""
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def stop_spark_session(spark: SparkSession) -> None:
    """Stop SparkSession explicitly."""
    if spark is not None:
        spark.stop()


def load_curated_and_manifest(
    spark: SparkSession,
    curated_path: str,
    manifest_path: str,
    curated_format: str = "parquet",
) -> tuple[DataFrame, DataFrame]:
    """Load curated data and problems manifest CSV."""
    curated_df = spark.read.format(curated_format).load(curated_path)
    manifest_df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .load(manifest_path)
    )
    return curated_df, manifest_df


def evaluate_inventory_quality_gate(
    inventory_df: DataFrame,
    quarantine_df: DataFrame | None = None,
    allow_negative_qty: bool = False,
) -> dict:
    """Evaluate contract and inventory quality rules without requiring record_id."""
    violations: list[str] = []

    required_cols = {"product_id", "store_id"}
    missing_cols = required_cols - set(inventory_df.columns)
    if missing_cols:
        violations.append(f"missing_required_columns:{sorted(missing_cols)}")
        return {
            "passed": False,
            "violations": violations,
            "null_key_count": -1,
            "negative_qty_count": 0,
            "quarantine_count": quarantine_df.count() if quarantine_df is not None else 0,
        }

    null_key_count = inventory_df.filter(
        F.col("product_id").isNull()
        | (F.trim(F.col("product_id").cast("string")) == "")
        | F.col("store_id").isNull()
        | (F.trim(F.col("store_id").cast("string")) == "")
    ).count()
    if null_key_count > 0:
        violations.append("null_or_empty_composite_key")

    negative_qty_count = 0
    if "quantity_on_hand" in inventory_df.columns and not allow_negative_qty:
        active_df = (
            inventory_df.filter(~F.col("is_deleted"))
            if "is_deleted" in inventory_df.columns
            else inventory_df
        )
        negative_qty_count = active_df.filter(
            F.col("quantity_on_hand").isNotNull() & (F.col("quantity_on_hand") < 0)
        ).count()
        if negative_qty_count > 0:
            violations.append("negative_quantity_on_hand")

    quarantine_count = quarantine_df.count() if quarantine_df is not None else 0

    return {
        "passed": len(violations) == 0,
        "violations": violations,
        "null_key_count": null_key_count,
        "negative_qty_count": negative_qty_count,
        "quarantine_count": quarantine_count,
    }


def run_quality_checks(
    curated_df: DataFrame,
    manifest_df: DataFrame,
    id_col: str = "record_id",
) -> dict[str, DataFrame]:
    """
    Run basic data quality checks on curated data and reconcile
    against known issues listed in problems_manifest.csv.
    """
    null_counts = curated_df.select(
        [F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in curated_df.columns]
    )

    if id_col in curated_df.columns:
        duplicates_df = (
            curated_df.groupBy(id_col)
            .count()
            .filter(F.col("count") > 1)
        )
    else:
        duplicates_df = curated_df.sparkSession.createDataFrame(
            [], f"{id_col} string, count long"
        )

    if id_col in curated_df.columns and id_col in manifest_df.columns:
        manifest_matches = (
            curated_df.alias("cur")
            .join(manifest_df.alias("man"), on=id_col, how="inner")
        )
    else:
        manifest_matches = manifest_df

    return {
        "null_counts": null_counts,
        "duplicates": duplicates_df,
        "manifest_matches": manifest_matches,
    }


def normalize_phone_and_name(
    df: DataFrame,
    phone_col: str = "phone_number",
    name_col: str = "full_name",
) -> DataFrame:
    """Normalize phone numbers (digits only) and names (lowercase, trimmed) if present."""
    result_df = df

    if phone_col in result_df.columns:
        result_df = result_df.withColumn(
            "normalized_phone",
            F.regexp_replace(
                F.coalesce(F.col(phone_col).cast("string"), F.lit("")),
                r"\D+",
                "",
            ),
        )

    if name_col in result_df.columns:
        result_df = result_df.withColumn(
            "normalized_name",
            F.lower(
                F.trim(
                    F.regexp_replace(
                        F.coalesce(F.col(name_col).cast("string"), F.lit("")),
                        r"\s+",
                        " ",
                    )
                )
            ),
        )

    return result_df


def find_shared_phones(
    df: DataFrame,
    phone_col: str = "phone_number",
    entity_id_col: str = "customer_id",
) -> DataFrame:
    """Detect normalized phone numbers shared across multiple distinct entities/records."""
    if phone_col not in df.columns:
        return df.sparkSession.createDataFrame(
            [], "normalized_phone string, shared_count long"
        )

    norm_df = normalize_phone_and_name(df, phone_col=phone_col)
    valid_phones_df = norm_df.filter(F.col("normalized_phone") != "")

    if entity_id_col in valid_phones_df.columns:
        grouped_df = valid_phones_df.groupBy("normalized_phone").agg(
            F.countDistinct(F.col(entity_id_col)).alias("shared_count"),
            F.collect_set(F.col(entity_id_col)).alias("entity_ids"),
        )
    else:
        grouped_df = valid_phones_df.groupBy("normalized_phone").agg(
            F.count("*").alias("shared_count")
        )

    return grouped_df.filter(F.col("shared_count") > 1)


def find_duplicates_by_cols(df: DataFrame, subset_cols: list[str]) -> DataFrame:
    """Find duplicate rows/groups based on a given list of columns."""
    existing_cols = [c for c in subset_cols if c in df.columns]
    if not existing_cols:
        return df.sparkSession.createDataFrame([], "count long")

    return (
        df.groupBy(*existing_cols)
        .count()
        .filter(F.col("count") > 1)
    )


def summarize_manifest_issues(
    manifest_df: DataFrame,
    issue_col: str = "issue",
) -> DataFrame:
    """Summarize row-level problems manifest counts by issue type."""
    if issue_col not in manifest_df.columns:
        return manifest_df.groupBy().count()

    return (
        manifest_df.groupBy(F.col(issue_col))
        .count()
        .orderBy(F.desc("count"))
    )
