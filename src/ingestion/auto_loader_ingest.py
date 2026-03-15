from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType
import logging
import sys
sys.path.append("/home/claude/financial-data-pipeline")

from configs.pipeline_config import (
    RAW_CSV_SOURCE_PATH, BRONZE_TXN_PATH, CHECKPOINT_TXN
)
from src.utils.schema_definitions import BRONZE_TRANSACTION_SCHEMA

logger = logging.getLogger(__name__)

# =============================================================================
# Bronze Layer — Batch Transaction Ingestion via Auto Loader
# =============================================================================
#
# WHY AUTO LOADER OVER spark.read.csv?
# -------------------------------------
# Auto Loader uses Databricks' file notification service to detect new files
# incrementally — it does NOT scan the entire directory on every run.
# This means:
#   - Idempotent: re-running never duplicates records
#   - Scalable: handles millions of files without listing overhead
#   - Schema evolution: cloudFiles.schemaEvolutionMode handles new columns
#
# In production (BoA), this pattern processed 10+ GB/day across 50+ countries
# with a 1-hour SLA. The same architecture applies here.
# =============================================================================


def ingest_transactions_autoloader(spark: SparkSession, trigger_once: bool = True):
    """
    Ingest raw transaction CSV files into Bronze Delta table using Auto Loader.

    Args:
        spark:        Active SparkSession
        trigger_once: If True, processes all available files and stops.
                      Set False for continuous streaming in production.
    """
    logger.info(f"Starting Auto Loader ingestion from: {RAW_CSV_SOURCE_PATH}")

    raw_df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_TXN}/schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("header", "true")
        .option("inferSchema", "false")       # Explicit schema at Bronze = safer
        .schema(BRONZE_TRANSACTION_SCHEMA)
        .load(RAW_CSV_SOURCE_PATH)
    )

    # Add pipeline metadata columns — critical for auditability and debugging
    enriched_df = raw_df.withColumns({
        "source_file": F.col("_metadata.file_path"),    # Which file did this row come from?
        "ingested_at": F.current_timestamp(),           # When did we ingest it?
    })

    writer = (
        enriched_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_TXN}/data")
        .partitionBy("region")                          # Partition at Bronze for query efficiency
    )

    if trigger_once:
        # Process all currently available files, then stop
        # Ideal for scheduled batch pipelines (e.g. Databricks Workflow)
        query = writer.trigger(once=True).start(BRONZE_TXN_PATH)
        query.awaitTermination()
    else:
        # Continuous streaming — for near-real-time ingestion
        query = writer.trigger(processingTime="10 minutes").start(BRONZE_TXN_PATH)
        query.awaitTermination()

    logger.info(f"Auto Loader ingestion complete. Bronze written to: {BRONZE_TXN_PATH}")
    return BRONZE_TXN_PATH


def ingest_transactions_batch(spark: SparkSession):
    """
    Fallback batch ingestion for Databricks Community Edition
    (Auto Loader streaming requires Databricks Runtime — batch works everywhere).

    Reads all CSVs in the source path and appends to Bronze Delta table.
    Adds source file metadata manually since _metadata is not available in batch.
    """
    logger.info(f"Starting batch ingestion from: {RAW_CSV_SOURCE_PATH}")

    raw_df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .schema(BRONZE_TRANSACTION_SCHEMA)
        .load(RAW_CSV_SOURCE_PATH)
    )

    enriched_df = raw_df.withColumns({
        "source_file": F.lit(RAW_CSV_SOURCE_PATH),
        "ingested_at": F.current_timestamp(),
    })

    # Write to Delta — append mode preserves existing Bronze records
    (
        enriched_df.write
        .format("delta")
        .mode("append")
        .partitionBy("region")
        .save(BRONZE_TXN_PATH)
    )

    count = spark.read.format("delta").load(BRONZE_TXN_PATH).count()
    logger.info(f"Batch ingestion complete. Total Bronze records: {count:,}")
    return BRONZE_TXN_PATH


def validate_bronze_quality(spark: SparkSession) -> dict:
    """
    Basic data quality check on Bronze layer after ingestion.
    Returns a quality report dict — fail the pipeline if thresholds are breached.
    """
    df = spark.read.format("delta").load(BRONZE_TXN_PATH)
    total = df.count()

    if total == 0:
        raise ValueError("Bronze layer is empty after ingestion — pipeline halted.")

    null_txn_id_rate  = df.filter(F.col("transaction_id").isNull()).count() / total
    null_date_rate    = df.filter(F.col("transaction_date").isNull()).count() / total
    null_close_rate   = df.filter(F.col("close").isNull()).count() / total

    report = {
        "total_records":       total,
        "null_txn_id_rate":    round(null_txn_id_rate, 4),
        "null_date_rate":      round(null_date_rate, 4),
        "null_close_rate":     round(null_close_rate, 4),
        "quality_passed":      all([
            null_txn_id_rate  < 0.02,
            null_date_rate    < 0.02,
            null_close_rate   < 0.02,
        ])
    }

    logger.info(f"Bronze quality report: {report}")
    if not report["quality_passed"]:
        raise ValueError(f"Bronze quality thresholds breached: {report}")

    return report
