"""
Silver Layer — Cleansing, Validation, and SCD Type 2
Reads from Bronze Delta tables, applies data quality checks,
deduplication, type casting, and SCD Type 2 logic. Writes to Silver.
"""

import json
import logging
from datetime import date

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.spark_utils import get_spark_session, cache_if_reused
from src.utils.delta_utils import upsert_to_delta, apply_scd_type2
from src.utils.logger import get_logger

logger = get_logger(__name__)


def deduplicate(df: DataFrame, pk_cols: list, order_col: str = "_ingested_at") -> DataFrame:
    """
    Removes duplicate rows, keeping the latest record per primary key.

    Args:
        df: Input DataFrame.
        pk_cols: List of primary key column names.
        order_col: Column to determine the latest record (timestamp).

    Returns:
        Deduplicated DataFrame.
    """
    window = Window.partitionBy(*pk_cols).orderBy(F.col(order_col).desc())
    deduped = (
        df.withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )
    original_count = df.count()
    deduped_count = deduped.count()
    logger.info(f"Deduplicated: {original_count:,} → {deduped_count:,} rows (removed {original_count - deduped_count:,} duplicates)")
    return deduped


def apply_data_quality(df: DataFrame, rules: list) -> tuple[DataFrame, DataFrame]:
    """
    Applies a list of data quality rules. Returns (passed_df, quarantine_df).

    Args:
        df: Input DataFrame.
        rules: List of dicts with 'name' and 'condition' (SQL expression string).
               Example: [{"name": "not_null_id", "condition": "customer_id IS NOT NULL"}]

    Returns:
        Tuple of (clean DataFrame, quarantine DataFrame with failed rows).
    """
    if not rules:
        return df, df.filter("1=0")  # Empty quarantine

    # Build a combined failure flag column
    fail_conditions = [
        F.when(~F.expr(rule["condition"]), F.lit(rule["name"])) for rule in rules
    ]
    df = df.withColumn("_dq_failures", F.array_remove(F.array(*fail_conditions), None))
    df = df.withColumn("_dq_passed", F.size(F.col("_dq_failures")) == 0)

    passed_df = df.filter(F.col("_dq_passed")).drop("_dq_failures", "_dq_passed")
    quarantine_df = df.filter(~F.col("_dq_passed"))

    passed_count = passed_df.count()
    failed_count = quarantine_df.count()
    logger.info(f"Data quality: {passed_count:,} passed | {failed_count:,} quarantined")

    return passed_df, quarantine_df


def standardize_columns(df: DataFrame) -> DataFrame:
    """
    Standardizes column names to snake_case and trims string columns.
    Drops internal Bronze metadata columns before Silver write.
    """
    bronze_meta_cols = {"_ingested_at", "_source_path", "_table_name"}

    # Trim all string columns
    string_cols = [c for c, t in df.dtypes if t == "string"]
    for col in string_cols:
        df = df.withColumn(col, F.trim(F.col(col)))

    # Drop Bronze-only metadata
    cols_to_drop = [c for c in df.columns if c in bronze_meta_cols]
    df = df.drop(*cols_to_drop)

    # Add Silver audit columns
    df = (
        df
        .withColumn("_silver_processed_at", F.current_timestamp())
        .withColumn("_silver_date", F.current_date())
    )
    return df


def transform_table(
    spark: SparkSession,
    bronze_path: str,
    silver_path: str,
    quarantine_path: str,
    table_config: dict,
) -> None:
    """
    Full Silver transformation for a single table.

    Args:
        spark: Active SparkSession.
        bronze_path: Delta path to the Bronze source table.
        silver_path: Delta path for the Silver output table.
        quarantine_path: Delta path for quarantined records.
        table_config: Dict with table-specific settings (pk_cols, dq_rules, scd_type, etc.)
    """
    table_name = table_config["name"]
    pk_cols = table_config["pk_cols"]
    dq_rules = table_config.get("dq_rules", [])
    scd_type = table_config.get("scd_type", 1)  # 1 = upsert, 2 = full versioning
    tracked_cols = table_config.get("tracked_cols", [])

    logger.info(f"Processing Silver table: {table_name}")

    raw_df = spark.read.format("delta").load(bronze_path)
    raw_df = cache_if_reused(raw_df, f"bronze_{table_name}")

    # Step 1: Deduplicate
    deduped_df = deduplicate(raw_df, pk_cols)

    # Step 2: Data Quality
    clean_df, quarantine_df = apply_data_quality(deduped_df, dq_rules)

    # Step 3: Standardize
    clean_df = standardize_columns(clean_df)

    # Step 4: Write quarantine records
    if quarantine_df.count() > 0:
        quarantine_df.write.format("delta").mode("append").option("mergeSchema", "true").save(quarantine_path)
        logger.warning(f"Quarantined records written to: {quarantine_path}")

    # Step 5: Write Silver (SCD Type 1 upsert or Type 2 versioning)
    if scd_type == 2 and tracked_cols:
        apply_scd_type2(
            spark=spark,
            source_df=clean_df,
            target_path=silver_path,
            business_key=pk_cols[0],
            tracked_cols=tracked_cols,
        )
    else:
        upsert_to_delta(
            spark=spark,
            source_df=clean_df,
            target_path=silver_path,
            merge_keys=pk_cols,
        )

    logger.info(f"Silver table complete: {table_name}")
