"""
Delta Lake utility functions for merge (upsert), optimize, vacuum, and time travel.
"""

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
import logging

logger = logging.getLogger(__name__)


def upsert_to_delta(
    spark: SparkSession,
    source_df: DataFrame,
    target_path: str,
    merge_keys: list,
    update_cols: list = None,
) -> None:
    """
    Merge (upsert) source data into a Delta table.
    Inserts new rows; updates existing rows matched on merge_keys.

    Args:
        spark: Active SparkSession.
        source_df: Incoming DataFrame with new/changed records.
        target_path: Delta table path (ADLS / S3 / local).
        merge_keys: List of columns to match on (e.g., ['customer_id', 'date']).
        update_cols: Columns to update on match. If None, updates all columns.
    """
    if not DeltaTable.isDeltaTable(spark, target_path):
        logger.info(f"Target does not exist — creating new Delta table at: {target_path}")
        source_df.write.format("delta").mode("overwrite").save(target_path)
        return

    delta_table = DeltaTable.forPath(spark, target_path)
    merge_condition = " AND ".join([f"target.{k} = source.{k}" for k in merge_keys])

    if update_cols:
        update_set = {col: F.col(f"source.{col}") for col in update_cols}
    else:
        update_set = {col: F.col(f"source.{col}") for col in source_df.columns}

    (
        delta_table.alias("target")
        .merge(source_df.alias("source"), merge_condition)
        .whenMatchedUpdate(set=update_set)
        .whenNotMatchedInsertAll()
        .execute()
    )
    logger.info(f"Upsert complete — target: {target_path}, merge keys: {merge_keys}")


def apply_scd_type2(
    spark: SparkSession,
    source_df: DataFrame,
    target_path: str,
    business_key: str,
    tracked_cols: list,
    effective_date_col: str = "effective_date",
    expiry_date_col: str = "expiry_date",
    is_current_col: str = "is_current",
) -> None:
    """
    Applies SCD Type 2 logic to a Delta table.
    Expires old records and inserts new versions when tracked columns change.

    Args:
        spark: Active SparkSession.
        source_df: New/changed records.
        target_path: Delta table path.
        business_key: Natural key column (e.g., 'customer_id').
        tracked_cols: Columns that trigger a new version when changed.
        effective_date_col: Column name for record start date.
        expiry_date_col: Column name for record end date.
        is_current_col: Boolean column marking the active record.
    """
    today = F.current_date()

    if not DeltaTable.isDeltaTable(spark, target_path):
        logger.info(f"Initializing SCD Type 2 Delta table at: {target_path}")
        source_df = (
            source_df
            .withColumn(effective_date_col, today)
            .withColumn(expiry_date_col, F.lit("9999-12-31").cast("date"))
            .withColumn(is_current_col, F.lit(True))
        )
        source_df.write.format("delta").mode("overwrite").save(target_path)
        return

    delta_table = DeltaTable.forPath(spark, target_path)
    current_df = delta_table.toDF().filter(F.col(is_current_col) == True)

    # Detect changed records by comparing tracked columns
    change_condition = " OR ".join(
        [f"source.{col} != current.{col}" for col in tracked_cols]
    )
    changed_df = (
        source_df.alias("source")
        .join(current_df.alias("current"), business_key, "inner")
        .where(change_condition)
        .select("source.*")
        .withColumn(effective_date_col, today)
        .withColumn(expiry_date_col, F.lit("9999-12-31").cast("date"))
        .withColumn(is_current_col, F.lit(True))
    )

    # Expire old records
    (
        delta_table.alias("target")
        .merge(
            changed_df.alias("source"),
            f"target.{business_key} = source.{business_key} AND target.{is_current_col} = true"
        )
        .whenMatchedUpdate(set={
            expiry_date_col: F.date_sub(today, 1),
            is_current_col: F.lit(False),
        })
        .execute()
    )

    # Insert new versions
    changed_df.write.format("delta").mode("append").save(target_path)
    logger.info(f"SCD Type 2 applied — {changed_df.count()} records versioned at {target_path}")


def optimize_delta_table(spark: SparkSession, table_path: str, z_order_cols: list = None) -> None:
    """
    Runs OPTIMIZE on a Delta table to compact small files.
    Optionally applies Z-ordering for query acceleration.

    Args:
        spark: Active SparkSession.
        table_path: Delta table path.
        z_order_cols: Columns to Z-order by (e.g., frequently filtered columns).
    """
    if z_order_cols:
        z_order_clause = ", ".join(z_order_cols)
        spark.sql(f"OPTIMIZE delta.`{table_path}` ZORDER BY ({z_order_clause})")
        logger.info(f"OPTIMIZE + ZORDER({z_order_clause}) applied to {table_path}")
    else:
        spark.sql(f"OPTIMIZE delta.`{table_path}`")
        logger.info(f"OPTIMIZE applied to {table_path}")


def vacuum_delta_table(spark: SparkSession, table_path: str, retention_hours: int = 168) -> None:
    """
    Runs VACUUM to remove files older than retention_hours (default 7 days).

    Args:
        spark: Active SparkSession.
        table_path: Delta table path.
        retention_hours: Hours of history to retain (minimum 168 for production).
    """
    spark.sql(f"VACUUM delta.`{table_path}` RETAIN {retention_hours} HOURS")
    logger.info(f"VACUUM complete — {table_path}, retention={retention_hours}h")
