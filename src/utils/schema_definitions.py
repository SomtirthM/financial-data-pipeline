from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, LongType, DateType, TimestampType, IntegerType
)

# =============================================================================
# Schema Definitions — Global Payments Analytics Pipeline
# Centralising schemas avoids silent drift between pipeline stages
# =============================================================================

# ----------------------------------------------------------------------------
# Bronze Schemas — match source exactly, nullable=True throughout
# Never enforce strict types at Bronze; capture everything as-is
# ----------------------------------------------------------------------------

BRONZE_TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id",   StringType(),    True),
    StructField("transaction_date", StringType(),    True),  # kept as string at Bronze
    StructField("symbol",           StringType(),    True),
    StructField("open",             StringType(),    True),
    StructField("high",             StringType(),    True),
    StructField("low",              StringType(),    True),
    StructField("close",            StringType(),    True),
    StructField("volume",           StringType(),    True),
    StructField("currency",         StringType(),    True),
    StructField("region",           StringType(),    True),
    StructField("source_file",      StringType(),    True),  # Auto Loader metadata
    StructField("ingested_at",      TimestampType(), True),
])

BRONZE_FX_SCHEMA = StructType([
    StructField("from_currency",    StringType(),    True),
    StructField("to_currency",      StringType(),    True),
    StructField("exchange_rate",    StringType(),    True),  # string at Bronze
    StructField("last_refreshed",   StringType(),    True),
    StructField("fetched_at",       TimestampType(), True),
])

# ----------------------------------------------------------------------------
# Silver Schemas — typed, cleaned, enriched
# Nullability tightened on key business columns
# ----------------------------------------------------------------------------

SILVER_TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id",    StringType(),    False),  # not nullable after dedup
    StructField("transaction_date",  DateType(),      False),
    StructField("symbol",            StringType(),    False),
    StructField("open_price",        DoubleType(),    True),
    StructField("high_price",        DoubleType(),    True),
    StructField("low_price",         DoubleType(),    True),
    StructField("close_price",       DoubleType(),    False),
    StructField("volume",            LongType(),      True),
    StructField("currency",          StringType(),    True),
    StructField("region",            StringType(),    True),
    StructField("close_price_usd",   DoubleType(),    True),   # FX-enriched
    StructField("fx_rate",           DoubleType(),    True),
    StructField("ingested_at",       TimestampType(), True),
    StructField("transformed_at",    TimestampType(), True),
])

SILVER_FX_SCHEMA = StructType([
    StructField("from_currency",     StringType(),    False),
    StructField("to_currency",       StringType(),    False),
    StructField("exchange_rate",     DoubleType(),    False),
    StructField("last_refreshed",    DateType(),      True),
    StructField("fetched_at",        TimestampType(), True),
])

# ----------------------------------------------------------------------------
# Gold Schemas — aggregated business metrics, fully typed
# ----------------------------------------------------------------------------

GOLD_DAILY_METRICS_SCHEMA = StructType([
    StructField("transaction_date",    DateType(),    False),
    StructField("region",              StringType(),  False),
    StructField("symbol",              StringType(),  False),
    StructField("daily_txn_count",     LongType(),    True),
    StructField("daily_close_sum_usd", DoubleType(),  True),
    StructField("daily_volume_sum",    LongType(),    True),
    StructField("vwap",                DoubleType(),  True),
    StructField("avg_close_usd",       DoubleType(),  True),
    StructField("aggregated_at",       TimestampType(), True),
])

GOLD_ROLLING_METRICS_SCHEMA = StructType([
    StructField("transaction_date",    DateType(),    False),
    StructField("symbol",              StringType(),  False),
    StructField("region",              StringType(),  False),
    StructField("rolling_7d_avg",      DoubleType(),  True),
    StructField("rolling_30d_avg",     DoubleType(),  True),
    StructField("rolling_7d_vol",      DoubleType(),  True),
    StructField("computed_at",         TimestampType(), True),
])

GOLD_ANOMALY_SCHEMA = StructType([
    StructField("transaction_date",    DateType(),    False),
    StructField("symbol",              StringType(),  False),
    StructField("region",              StringType(),  False),
    StructField("daily_close_usd",     DoubleType(),  True),
    StructField("rolling_mean",        DoubleType(),  True),
    StructField("rolling_std",         DoubleType(),  True),
    StructField("z_score",             DoubleType(),  True),
    StructField("anomaly_flag",        IntegerType(), True),  # 0 or 1
    StructField("flagged_at",          TimestampType(), True),
])
