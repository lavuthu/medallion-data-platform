"""
Bronze Layer — Raw Ingestion
Ingests raw data from ADLS Gen2 using Databricks Auto Loader (streaming)
or batch mode depending on configuration. Writes immutable, schema-preserved
records to Delta Lake Bronze tables.
"""

import argparse
import json
import logging
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from src.utils.spark_utils import get_spark_session
from src.utils.logger import get_logger

logger = get_logger(__name__)


def load_config(config_path: str) -> dict:
    with open(config_path) as f:
        return json.load(f)


def ingest_with_auto_loader(
    spark: SparkSession,
    source_path: str,
    target_path: str,
    table_name: str,
    file_format: str = "json",
    checkpoint_path: str = None,
    schema_hints: str = None,
) -> None:
    """
    Incremental ingestion using Databricks Auto Loader (cloudFiles).
    Handles schema inference, evolution, and exactly-once delivery.

    Args:
        spark: Active SparkSession.
        source_path: Cloud storage path to source files.
        target_path: Delta Lake path for Bronze table.
        table_name: Logical name of the table (for logging/auditing).
        file_format: Source file format — 'json', 'csv', 'parquet', 'avro'.
        checkpoint_path: Path for Auto Loader checkpoint (stream state).
        schema_hints: Optional schema hints string for Auto Loader.
    """
    checkpoint_path = checkpoint_path or f"{target_path}/_checkpoints/{table_name}"
    logger.info(f"Starting Auto Loader ingestion: {table_name} | source={source_path}")

    reader_options = {
        "cloudFiles.format": file_format,
        "cloudFiles.inferColumnTypes": "true",
        "cloudFiles.schemaEvolutionMode": "addNewColumns",  # Auto-evolve schema
    }
    if schema_hints:
        reader_options["cloudFiles.schemaHints"] = schema_hints

    stream_df = (
        spark.readStream
        .format("cloudFiles")
        .options(**reader_options)
        .load(source_path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_path", F.input_file_name())
        .withColumn("_table_name", F.lit(table_name))
    )

    query = (
        stream_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)        # Process all available files, then stop
        .start(target_path)
    )
    query.awaitTermination()
    logger.info(f"Auto Loader ingestion complete: {table_name}")


def ingest_batch(
    spark: SparkSession,
    source_path: str,
    target_path: str,
    table_name: str,
    file_format: str = "parquet",
    schema: StructType = None,
) -> None:
    """
    Batch ingestion for full-load or historical backfill scenarios.

    Args:
        spark: Active SparkSession.
        source_path: Path to source data.
        target_path: Delta Lake target path.
        table_name: Logical table name.
        file_format: Source file format.
        schema: Optional explicit schema (StructType).
    """
    logger.info(f"Starting batch ingestion: {table_name} | format={file_format}")

    reader = spark.read.format(file_format).option("mergeSchema", "true")
    if schema:
        reader = reader.schema(schema)

    raw_df = (
        reader
        .load(source_path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_path", F.input_file_name())
        .withColumn("_table_name", F.lit(table_name))
    )

    row_count = raw_df.count()
    logger.info(f"Loaded {row_count:,} rows for {table_name}")

    (
        raw_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(target_path)
    )
    logger.info(f"Batch ingestion complete: {table_name} → {target_path}")


def run(config_path: str, table_name: str = None) -> None:
    """
    Entry point — reads pipeline config and ingests specified tables to Bronze.
    """
    config = load_config(config_path)
    spark = get_spark_session(app_name="Bronze_Ingestion", env=config.get("env", "databricks"))

    tables = config.get("bronze_tables", [])
    if table_name:
        tables = [t for t in tables if t["name"] == table_name]

    for table in tables:
        name = table["name"]
        mode = table.get("mode", "auto_loader")  # 'auto_loader' or 'batch'

        try:
            if mode == "auto_loader":
                ingest_with_auto_loader(
                    spark=spark,
                    source_path=table["source_path"],
                    target_path=table["bronze_path"],
                    table_name=name,
                    file_format=table.get("format", "json"),
                    checkpoint_path=table.get("checkpoint_path"),
                )
            elif mode == "batch":
                ingest_batch(
                    spark=spark,
                    source_path=table["source_path"],
                    target_path=table["bronze_path"],
                    table_name=name,
                    file_format=table.get("format", "parquet"),
                )
            else:
                logger.warning(f"Unknown mode '{mode}' for table {name} — skipping.")

        except Exception as e:
            logger.error(f"Ingestion failed for {name}: {e}", exc_info=True)
            raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Bronze Layer Ingestion")
    parser.add_argument("--config", required=True, help="Path to pipeline config JSON")
    parser.add_argument("--table", required=False, help="Specific table to ingest (optional)")
    args = parser.parse_args()

    run(config_path=args.config, table_name=args.table)
