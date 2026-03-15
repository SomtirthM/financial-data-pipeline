from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import logging
import sys
sys.path.append("/home/claude/financial-data-pipeline")

from configs.pipeline_config import (
    GOLD_DAILY_PATH, GOLD_ROLLING_PATH, GOLD_ANOMALY_PATH,
    ROLLING_WINDOW_SHORT, ROLLING_WINDOW_LONG, ANOMALY_STD_THRESHOLD,
    GOLD_ZORDER_COLS
)
from src.utils.delta_utils import optimize_delta_table

logger = logging.getLogger(__name__)

# =============================================================================
# Gold Layer — Business Metric Aggregations
# Global Payments Analytics Pipeline
#
# Gold tables are the direct input to dashboards and regulatory reports.
# Every metric here maps to a real analytical question a BFSI team would ask.
#
# Three Gold tables:
#   1. daily_metrics    — transaction volumes, values, VWAP per day/region/symbol
#   2. rolling_metrics  — 7-day and 30-day rolling averages
#   3. anomaly_flags    — statistical outlier detection (z-score based)
# =============================================================================


def build_daily_metrics(silver_df: DataFrame) -> DataFrame:
    """
    Compute daily transaction metrics per symbol and region.

    Metrics:
    - daily_txn_count:     Number of records per day/symbol/region
    - daily_close_sum_usd: Sum of close prices in USD
    - daily_volume_sum:    Total trading volume
    - vwap:                Volume-Weighted Average Price
                           = sum(close_price_usd * volume) / sum(volume)
                           Standard metric in trading systems — more meaningful
                           than simple average as it weights by activity
    - avg_close_usd:       Simple average close price (for comparison to VWAP)
    """
    logger.info("Building daily metrics Gold table...")

    daily_df = (
        silver_df
        .groupBy("transaction_date", "symbol", "region")
        .agg(
            F.count("transaction_id")                          .alias("daily_txn_count"),
            F.sum("close_price_usd")                          .alias("daily_close_sum_usd"),
            F.sum("volume")                                    .alias("daily_volume_sum"),
            F.round(
                F.sum(F.col("close_price_usd") * F.col("volume")) /
                F.nullif(F.sum("volume"), F.lit(0)),
                4
            )                                                  .alias("vwap"),
            F.round(F.avg("close_price_usd"), 4)              .alias("avg_close_usd"),
        )
        .withColumn("aggregated_at", F.current_timestamp())
        .orderBy("transaction_date", "region", "symbol")
    )

    count = daily_df.count()
    logger.info(f"Daily metrics computed: {count:,} rows")
    return daily_df


def build_rolling_metrics(daily_df: DataFrame) -> DataFrame:
    """
    Compute rolling window averages over the daily metrics.

    Uses PySpark Window functions with rangeBetween to define
    rolling windows in days (not rows) — more correct for financial data
    where trading days are not contiguous (weekends, holidays).

    Window specification:
    - Partition by symbol + region (independent rolling calc per stock per region)
    - Order by transaction_date cast to unix timestamp (required for rangeBetween)
    - Range: last N days relative to current row
    """
    logger.info("Building rolling metrics Gold table...")

    # Convert date to unix timestamp for rangeBetween (works in days)
    df = daily_df.withColumn(
        "date_ts",
        F.unix_timestamp(F.col("transaction_date"))
    )

    seconds_per_day = 86400

    window_7d = (
        Window.partitionBy("symbol", "region")
              .orderBy("date_ts")
              .rangeBetween(-(ROLLING_WINDOW_SHORT * seconds_per_day), 0)
    )

    window_30d = (
        Window.partitionBy("symbol", "region")
              .orderBy("date_ts")
              .rangeBetween(-(ROLLING_WINDOW_LONG * seconds_per_day), 0)
    )

    rolling_df = (
        df
        .withColumns({
            "rolling_7d_avg":  F.round(F.avg("avg_close_usd").over(window_7d),  4),
            "rolling_30d_avg": F.round(F.avg("avg_close_usd").over(window_30d), 4),
            "rolling_7d_vol":  F.round(F.avg("daily_volume_sum").over(window_7d), 2),
            "computed_at":     F.current_timestamp(),
        })
        .select(
            "transaction_date", "symbol", "region",
            "rolling_7d_avg", "rolling_30d_avg", "rolling_7d_vol",
            "computed_at"
        )
    )

    count = rolling_df.count()
    logger.info(f"Rolling metrics computed: {count:,} rows")
    return rolling_df


def build_anomaly_flags(daily_df: DataFrame) -> DataFrame:
    """
    Flag statistically anomalous trading days using z-score method.

    Method:
    - Compute rolling 30-day mean and standard deviation per symbol/region
    - Z-score = (today's value - rolling mean) / rolling std deviation
    - Flag if |z_score| > ANOMALY_STD_THRESHOLD (default: 2.0)

    A z-score of 2.0 means the day's price movement is more than 2 standard
    deviations from the 30-day norm — statistically unusual and worth flagging
    for operational review or regulatory attention.

    This is a simplified version of anomaly detection used in production
    transaction monitoring systems at BFSI institutions.
    """
    logger.info("Building anomaly flags Gold table...")

    seconds_per_day = 86400

    df = daily_df.withColumn(
        "date_ts",
        F.unix_timestamp(F.col("transaction_date"))
    )

    window_30d = (
        Window.partitionBy("symbol", "region")
              .orderBy("date_ts")
              .rangeBetween(-(30 * seconds_per_day), 0)
    )

    anomaly_df = (
        df
        .withColumns({
            "rolling_mean": F.round(F.avg("avg_close_usd").over(window_30d), 4),
            "rolling_std":  F.round(F.stddev("avg_close_usd").over(window_30d), 4),
        })
        .withColumn(
            "z_score",
            F.round(
                F.when(
                    F.col("rolling_std") > 0,
                    (F.col("avg_close_usd") - F.col("rolling_mean")) / F.col("rolling_std")
                ).otherwise(F.lit(0.0)),
                4
            )
        )
        .withColumn(
            "anomaly_flag",
            F.when(F.abs(F.col("z_score")) > ANOMALY_STD_THRESHOLD, 1).otherwise(0)
        )
        .withColumn("flagged_at", F.current_timestamp())
        .select(
            "transaction_date", "symbol", "region",
            "avg_close_usd", "rolling_mean", "rolling_std",
            "z_score", "anomaly_flag", "flagged_at"
        )
    )

    flagged_count = anomaly_df.filter(F.col("anomaly_flag") == 1).count()
    total_count   = anomaly_df.count()
    logger.info(f"Anomaly detection complete: {flagged_count} flags / {total_count:,} total rows")
    return anomaly_df


def write_gold_tables(
    spark: SparkSession,
    daily_df: DataFrame,
    rolling_df: DataFrame,
    anomaly_df: DataFrame
):
    """
    Write all three Gold DataFrames to Delta Lake and run OPTIMIZE.

    OPTIMIZE with Z-ordering collocates data by transaction_date in the
    underlying Parquet files — minimises file reads for date-range queries,
    the dominant access pattern for financial reporting.
    """
    tables = [
        (daily_df,   GOLD_DAILY_PATH,   "daily_metrics"),
        (rolling_df, GOLD_ROLLING_PATH, "rolling_metrics"),
        (anomaly_df, GOLD_ANOMALY_PATH, "anomaly_flags"),
    ]

    for df, path, name in tables:
        logger.info(f"Writing Gold table: {name}...")
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(path)
        )

        # OPTIMIZE + Z-ORDER after every write
        optimize_delta_table(spark, path, zorder_cols=GOLD_ZORDER_COLS)
        logger.info(f"Gold table written and optimised: {name} → {path}")


def run_gold_pipeline(spark: SparkSession, silver_df: DataFrame):
    """
    Orchestrator — builds all Gold tables from the (cached) Silver DataFrame.
    Silver is read multiple times here — caching in the Silver layer ensures
    this is cheap (memory reads, not full recomputation).
    """
    daily_df   = build_daily_metrics(silver_df)
    rolling_df = build_rolling_metrics(daily_df)
    anomaly_df = build_anomaly_flags(daily_df)

    write_gold_tables(spark, daily_df, rolling_df, anomaly_df)

    logger.info("Gold pipeline complete. All three tables written.")
    return {
        "daily_path":   GOLD_DAILY_PATH,
        "rolling_path": GOLD_ROLLING_PATH,
        "anomaly_path": GOLD_ANOMALY_PATH,
    }
