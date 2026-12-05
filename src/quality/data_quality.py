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


def run_quality_checks(
 curated_df: DataFrame,
 manifest_df: DataFrame,
 id_col: str = "record_id",
) -> dict[str, DataFrame]:
 """
 Run basic data quality checks on curated data and reconcile
 against known issues listed in problems_manifest.csv.
 """
 # 1. Basic completeness & uniqueness checks
 null_counts = curated_df.select(
 [F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in curated_df.columns]
 )

 duplicates_df = (
 curated_df.groupBy(id_col)
 .count()
 .filter(F.col("count") > 1)
 )

 # 2. Match curated records against known manifest problems if id_col exists in both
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



Maximize
