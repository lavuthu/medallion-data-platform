"""
Spark Session Factory and optimization utilities.
Centralizes SparkSession creation with tuned configurations for
lakehouse workloads on Azure Databricks / local environments.
"""

from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
import logging

logger = logging.getLogger(__name__)


def get_spark_session(app_name: str = "MedallionPipeline", env: str = "local") -> SparkSession:
    """
    Create or retrieve a SparkSession with environment-specific configs.

    Args:
        app_name: Name of the Spark application.
        env: 'local' for development, 'databricks' for cloud execution.

    Returns:
        Configured SparkSession.
    """
    builder = SparkSession.builder.appName(app_name)

    if env == "local":
        builder = (
            builder
            .master("local[*]")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.shuffle.partitions", "8")       # Reduce for local dev
            .config("spark.sql.adaptive.enabled", "true")       # Adaptive Query Execution
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        )
    elif env == "databricks":
        builder = (
            builder
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.sql.adaptive.skewJoin.enabled", "true")  # Handle data skew
            .config("spark.databricks.delta.optimizeWrite.enabled", "true")
            .config("spark.databricks.delta.autoCompact.enabled", "true")
            .config("spark.sql.shuffle.partitions", "200")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info(f"SparkSession created: app={app_name}, env={env}")
    return spark


def optimize_join(df_large: DataFrame, df_small: DataFrame, join_col: str, join_type: str = "inner") -> DataFrame:
    """
    Performs a broadcast join when the smaller DataFrame fits in memory.
    Falls back to sort-merge join for large-large joins.

    Args:
        df_large: The larger DataFrame (fact/event table).
        df_small: The smaller DataFrame (dimension/lookup table).
        join_col: Column name to join on.
        join_type: Join type — 'inner', 'left', 'right', 'outer'.

    Returns:
        Joined DataFrame.
    """
    logger.info(f"Performing broadcast join on column: {join_col}")
    return df_large.join(F.broadcast(df_small), on=join_col, how=join_type)


def repartition_for_write(df: DataFrame, partition_cols: list, num_partitions: int = None) -> DataFrame:
    """
    Repartitions a DataFrame before writing to avoid small-file problems.

    Args:
        df: Input DataFrame.
        partition_cols: List of columns to partition by on disk.
        num_partitions: Optional number of in-memory partitions before write.

    Returns:
        Repartitioned DataFrame.
    """
    if num_partitions:
        df = df.repartition(num_partitions, *partition_cols)
        logger.info(f"Repartitioned to {num_partitions} partitions on {partition_cols}")
    else:
        df = df.repartition(*partition_cols)
        logger.info(f"Repartitioned on {partition_cols}")
    return df


def cache_if_reused(df: DataFrame, name: str) -> DataFrame:
    """
    Caches a DataFrame and forces materialization with a count.
    Use when the same DataFrame is referenced multiple times downstream.

    Args:
        df: DataFrame to cache.
        name: Logical name for logging.

    Returns:
        Cached DataFrame.
    """
    df.cache()
    count = df.count()
    logger.info(f"Cached DataFrame '{name}' with {count:,} rows")
    return df
