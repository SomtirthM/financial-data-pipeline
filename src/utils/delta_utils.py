from delta.tables import DeltaTable
from pyspark.sql import SparkSession
import logging

logger = logging.getLogger(__name__)

# =============================================================================
# Delta Lake Utilities — Global Payments Analytics Pipeline
# =============================================================================

def optimize_delta_table(spark: SparkSession, path: str, zorder_cols: list = None):
    """
    Run OPTIMIZE on a Delta table to compact small files.
    Optionally apply Z-ordering on specified columns.

    Z-ordering collocates related data in the same set of files — dramatically
    reduces the amount of data scanned for selective queries (e.g. date range filters).
    This is the primary access pattern for financial reporting workloads.

    Args:
        spark:       Active SparkSession
        path:        Delta table path
        zorder_cols: Columns to Z-order on (typically date/region for finance tables)
    """
    try:
        if zorder_cols:
            cols = ", ".join(zorder_cols)
            spark.sql(f"OPTIMIZE delta.`{path}` ZORDER BY ({cols})")
            logger.info(f"OPTIMIZE with ZORDER BY ({cols}) completed on: {path}")
        else:
            spark.sql(f"OPTIMIZE delta.`{path}`")
            logger.info(f"OPTIMIZE completed on: {path}")
    except Exception as e:
        logger.error(f"OPTIMIZE failed on {path}: {e}")
        raise


def vacuum_delta_table(spark: SparkSession, path: str, retention_hours: int = 168):
    """
    Run VACUUM to remove old files no longer referenced by Delta.
    Default retention is 7 days (168 hours) — Delta's safety minimum.

    Args:
        spark:            Active SparkSession
        path:             Delta table path
        retention_hours:  Files older than this are removed. Never go below 168.
    """
    if retention_hours < 168:
        raise ValueError("Retention hours must be >= 168 (7 days) to avoid data loss.")
    try:
        spark.sql(f"VACUUM delta.`{path}` RETAIN {retention_hours} HOURS")
        logger.info(f"VACUUM completed on: {path} | Retention: {retention_hours}h")
    except Exception as e:
        logger.error(f"VACUUM failed on {path}: {e}")
        raise


def upsert_to_delta(spark: SparkSession, updates_df, target_path: str, merge_keys: list):
    """
    Perform a Delta MERGE (upsert) — insert new records, update existing ones.
    Used for FX rates table where rates update daily but keys remain stable.

    Args:
        spark:       Active SparkSession
        updates_df:  DataFrame containing new/updated records
        target_path: Path to target Delta table
        merge_keys:  Columns that uniquely identify a record (e.g. ['from_currency', 'to_currency'])
    """
    try:
        target = DeltaTable.forPath(spark, target_path)
        merge_condition = " AND ".join(
            [f"target.{k} = source.{k}" for k in merge_keys]
        )
        (
            target.alias("target")
            .merge(updates_df.alias("source"), merge_condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info(f"MERGE completed on {target_path} | Keys: {merge_keys}")
    except Exception as e:
        logger.error(f"MERGE failed on {target_path}: {e}")
        raise


def get_table_row_count(spark: SparkSession, path: str) -> int:
    """Quick row count check — useful for data quality assertions after writes."""
    return spark.read.format("delta").load(path).count()


def table_exists(spark: SparkSession, path: str) -> bool:
    """Check if a Delta table exists at the given path."""
    try:
        DeltaTable.forPath(spark, path)
        return True
    except Exception:
        return False


def show_table_history(spark: SparkSession, path: str, limit: int = 10):
    """
    Display Delta transaction log history.
    Useful for auditing — shows every write, schema change, and optimise operation.
    Delta's time travel capability is built on this log.
    """
    spark.sql(f"DESCRIBE HISTORY delta.`{path}`").show(limit, truncate=False)
