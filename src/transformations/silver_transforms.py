from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import logging
import sys
sys.path.append("/home/claude/financial-data-pipeline")

from configs.pipeline_config import (
    BRONZE_TXN_PATH, BRONZE_FX_PATH,
    SILVER_TXN_PATH, SILVER_PARTITION_COLS,
    BROADCAST_JOIN_THRESHOLD_MB, SHUFFLE_PARTITIONS, DEFAULT_PARTITIONS,
    MAX_AMOUNT_USD
)

logger = logging.getLogger(__name__)

# =============================================================================
# Silver Layer — Transformations
# Global Payments Analytics Pipeline
#
# This layer applies 4 key Spark optimisation techniques:
#   1. Broadcast Join   — FX rates is a small lookup table (~10 rows); broadcasting
#                         avoids a full shuffle join across the transaction dataset
#   2. Caching/Persist  — Silver DF is read by multiple Gold jobs; caching avoids
#                         recomputing the full transformation chain each time
#   3. Partitioning     — Output partitioned on transaction_date + region to match
#                         the primary query pattern of downstream analytics
#   4. Parallelism      — shuffle.partitions tuned to cluster size; repartition
#                         applied before heavy transformations
# =============================================================================


def configure_spark_optimisations(spark: SparkSession):
    """
    Apply Spark session-level optimisation settings.
    Call once at the start of the Silver job.

    shuffle.partitions:
        Default is 200 — far too many for small/medium data on a single-node
        cluster (Community Edition). Reducing to 8 eliminates thousands of
        tiny shuffle files and speeds up joins & aggregations dramatically.

    adaptive query execution (AQE):
        Allows Spark to re-optimise the query plan at runtime based on
        actual data statistics. Handles skew automatically.
    """
    spark.conf.set("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set(
        "spark.sql.autoBroadcastJoinThreshold",
        f"{BROADCAST_JOIN_THRESHOLD_MB}m"
    )
    logger.info(
        f"Spark optimisations set: shuffle_partitions={SHUFFLE_PARTITIONS}, "
        f"AQE=true, broadcast_threshold={BROADCAST_JOIN_THRESHOLD_MB}MB"
    )


def load_and_clean_transactions(spark: SparkSession) -> DataFrame:
    """
    Load Bronze transaction data, apply type casting and cleaning.

    Cleaning steps:
    - Cast string columns to correct types (Bronze stores everything as string)
    - Drop rows with null transaction_id or transaction_date (cannot be fixed)
    - Deduplicate on transaction_id — keeps the latest record if duplicates exist
    - Filter out records with negative or zero close prices (data integrity)
    - Standardise region to uppercase
    """
    logger.info("Loading Bronze transactions...")

    df = spark.read.format("delta").load(BRONZE_TXN_PATH)

    # ── OPTIMISATION: Repartition before heavy transformations ──────────────
    # Repartition on transaction_date to collocate same-date records
    # on the same partition — reduces shuffle in downstream date-based joins
    df = df.repartition(DEFAULT_PARTITIONS, F.col("transaction_date"))
    logger.info(f"Repartitioned to {DEFAULT_PARTITIONS} partitions on transaction_date")

    cleaned = (
        df
        # Type casting — Bronze stores raw strings
        .withColumns({
            "transaction_date": F.to_date(F.col("transaction_date"), "yyyy-MM-dd"),
            "open_price":       F.col("open").cast("double"),
            "high_price":       F.col("high").cast("double"),
            "low_price":        F.col("low").cast("double"),
            "close_price":      F.col("close").cast("double"),
            "volume":           F.col("volume").cast("long"),
            "region":           F.upper(F.trim(F.col("region"))),
            "currency":         F.upper(F.trim(F.col("currency"))),
            "transformed_at":   F.current_timestamp(),
        })

        # Drop unfixable nulls — transaction_id and date are mandatory
        .filter(
            F.col("transaction_id").isNotNull() &
            F.col("transaction_date").isNotNull() &
            F.col("close_price").isNotNull()
        )

        # Remove nonsensical prices
        .filter(F.col("close_price") > 0)

        # Deduplication — keep latest ingested record per transaction_id
        # Window function: rank by ingested_at descending, keep rank=1
        .withColumn(
            "dedup_rank",
            F.row_number().over(
                Window.partitionBy("transaction_id")
                      .orderBy(F.col("ingested_at").desc())
            )
        )
        .filter(F.col("dedup_rank") == 1)
        .drop("dedup_rank", "open", "high", "low", "close")
    )

    count = cleaned.count()
    logger.info(f"Cleaned transaction count: {count:,}")
    return cleaned


def load_latest_fx_rates(spark: SparkSession) -> DataFrame:
    """
    Load the most recent FX rate per currency pair from Bronze FX table.
    Returns a small DataFrame (~10 rows) — exactly what we want to broadcast.
    """
    logger.info("Loading latest FX rates from Bronze...")

    fx_df = spark.read.format("delta").load(BRONZE_FX_PATH)

    # Keep only the most recently fetched rate per currency pair
    latest_fx = (
        fx_df
        .withColumn(
            "fx_rank",
            F.row_number().over(
                Window.partitionBy("from_currency", "to_currency")
                      .orderBy(F.col("fetched_at").desc())
            )
        )
        .filter(F.col("fx_rank") == 1)
        .drop("fx_rank")
        .select("from_currency", "to_currency", "exchange_rate", "last_refreshed")
    )

    rate_count = latest_fx.count()
    logger.info(f"FX rate pairs loaded: {rate_count}")
    return latest_fx


def enrich_with_fx_rates(
    transactions_df: DataFrame,
    fx_df: DataFrame,
    spark: SparkSession
) -> DataFrame:
    """
    Enrich transaction data with FX rates to normalise all amounts to USD.

    ── OPTIMISATION: BROADCAST JOIN ────────────────────────────────────────
    The FX rates table is tiny (~10 rows for major currency pairs).
    Broadcasting it sends a full copy to every executor, eliminating the need
    for a shuffle join across the large transaction dataset.

    Without broadcast:  both DataFrames shuffled → O(N) network transfer
    With broadcast:     FX table pushed to all nodes once → O(small) transfer

    This is the same technique applied at BoA to reduce transformation runtime
    by 20% on 1M+ record/day workloads.

    F.broadcast() makes the intent explicit even if AQE would auto-detect it.
    Always be explicit in production code — it's self-documenting.
    ────────────────────────────────────────────────────────────────────────
    """
    logger.info("Enriching transactions with FX rates (broadcast join)...")

    enriched = (
        transactions_df
        .join(
            F.broadcast(fx_df),                               # << BROADCAST here
            on=(transactions_df.currency == fx_df.from_currency),
            how="left"
        )
        .withColumns({
            "fx_rate": F.col("exchange_rate"),

            # Normalise close price to USD
            # If currency is already USD or FX rate not found, keep original
            "close_price_usd": F.when(
                F.col("exchange_rate").isNotNull(),
                F.round(F.col("close_price") * F.col("exchange_rate"), 4)
            ).otherwise(F.col("close_price")),
        })
        # Sanity cap — flag extreme values (possible data quality issues)
        .withColumn(
            "close_price_usd",
            F.when(F.col("close_price_usd") > MAX_AMOUNT_USD, None)
             .otherwise(F.col("close_price_usd"))
        )
        .drop("from_currency", "to_currency", "exchange_rate", "last_refreshed")
    )

    logger.info("FX enrichment complete.")
    return enriched


def write_silver(spark: SparkSession, df: DataFrame, cache: bool = True) -> DataFrame:
    """
    Write transformed DataFrame to Silver Delta table.
    Optionally cache the Silver DF for reuse by multiple Gold jobs.

    ── OPTIMISATION: CACHING / PERSIST ─────────────────────────────────────
    The Silver dataset is read by 3 separate Gold aggregation jobs in the
    same pipeline run (daily metrics, rolling metrics, anomaly detection).

    Without caching: Spark re-reads Bronze + re-applies all Silver transforms
                     3 separate times = 3x the compute cost
    With caching:    Silver computed once, held in memory, read 3 times
                     = 1x compute + cheap memory reads

    cache() stores in memory (deserialized) — fast but uses more RAM
    persist(StorageLevel.MEMORY_AND_DISK) is safer for larger datasets
    ─────────────────────────────────────────────────────────────────────────
    """
    # ── OPTIMISATION: PARTITIONING ──────────────────────────────────────────
    # Partition Silver output on transaction_date + region
    # Matches the primary access pattern: "give me all APAC data for Q1 2024"
    # Partition pruning means Spark only reads the relevant partition files
    # rather than scanning the full table — critical for regulatory reporting
    # ────────────────────────────────────────────────────────────────────────
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy(*SILVER_PARTITION_COLS)
        .save(SILVER_TXN_PATH)
    )

    # Reload from Delta and cache for Gold layer consumption
    silver_df = spark.read.format("delta").load(SILVER_TXN_PATH)

    if cache:
        silver_df.cache()
        silver_df.count()  # Materialise the cache
        logger.info("Silver DataFrame cached in memory for Gold layer reuse.")

    count = silver_df.count()
    logger.info(f"Silver write complete. Records: {count:,} | Path: {SILVER_TXN_PATH}")
    return silver_df


def run_silver_pipeline(spark: SparkSession) -> DataFrame:
    """
    Orchestrator function — runs the full Silver transformation pipeline.
    Returns the cached Silver DataFrame for immediate Gold layer use.
    """
    configure_spark_optimisations(spark)

    transactions_df = load_and_clean_transactions(spark)
    fx_df           = load_latest_fx_rates(spark)
    enriched_df     = enrich_with_fx_rates(transactions_df, fx_df, spark)
    silver_df       = write_silver(spark, enriched_df, cache=True)

    return silver_df
