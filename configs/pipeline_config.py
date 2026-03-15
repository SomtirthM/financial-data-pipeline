# =============================================================================
# Pipeline Configuration
# Global Payments Analytics Pipeline
# =============================================================================

# ----------------------------------------------------------------------------
# API Configuration
# ----------------------------------------------------------------------------
ALPHA_VANTAGE_API_KEY = "your_api_key_here"  # Replace with your free key from alphavantage.co
ALPHA_VANTAGE_BASE_URL = "https://www.alphavantage.co/query"

# FX currency pairs to fetch — covers major payment corridors
FX_CURRENCY_PAIRS = [
    ("EUR", "USD"),
    ("GBP", "USD"),
    ("INR", "USD"),
    ("JPY", "USD"),
    ("AUD", "USD"),
    ("SGD", "USD"),
    ("HKD", "USD"),
    ("CAD", "USD"),
]

# ----------------------------------------------------------------------------
# Storage Paths (DBFS — works on Databricks Community Edition)
# ----------------------------------------------------------------------------
BASE_PATH = "/FileStore/financial-pipeline"

# Raw landing zone
BRONZE_PATH       = f"{BASE_PATH}/bronze"
BRONZE_TXN_PATH   = f"{BRONZE_PATH}/transactions"
BRONZE_FX_PATH    = f"{BRONZE_PATH}/fx_rates"

# Cleaned & enriched
SILVER_PATH       = f"{BASE_PATH}/silver"
SILVER_TXN_PATH   = f"{SILVER_PATH}/transactions_enriched"

# Business metrics
GOLD_PATH         = f"{BASE_PATH}/gold"
GOLD_DAILY_PATH   = f"{GOLD_PATH}/daily_metrics"
GOLD_ROLLING_PATH = f"{GOLD_PATH}/rolling_metrics"
GOLD_ANOMALY_PATH = f"{GOLD_PATH}/anomaly_flags"

# Source data (upload Kaggle CSV here in DBFS)
RAW_CSV_SOURCE_PATH = f"{BASE_PATH}/source/raw_transactions"

# Checkpoint locations for Auto Loader
CHECKPOINT_TXN = f"{BASE_PATH}/checkpoints/transactions"
CHECKPOINT_FX  = f"{BASE_PATH}/checkpoints/fx_rates"

# ----------------------------------------------------------------------------
# Pipeline Parameters
# ----------------------------------------------------------------------------

# SLA target in hours (mirrors production constraint)
SLA_HOURS = 1

# Anomaly detection threshold (std deviations)
ANOMALY_STD_THRESHOLD = 2.0

# Rolling window sizes (days)
ROLLING_WINDOW_SHORT = 7
ROLLING_WINDOW_LONG  = 30

# Spark optimisation settings
BROADCAST_JOIN_THRESHOLD_MB = 10   # Tables below this size will be broadcast
SHUFFLE_PARTITIONS           = 8   # Tuned for Community Edition cluster size
DEFAULT_PARTITIONS           = 4

# Partitioning columns for Silver layer
SILVER_PARTITION_COLS = ["transaction_date", "region"]

# Z-ordering columns for Gold Delta tables
GOLD_ZORDER_COLS = ["transaction_date"]

# ----------------------------------------------------------------------------
# Data Quality Thresholds
# ----------------------------------------------------------------------------
MAX_NULL_RATE_ALLOWED    = 0.02   # 2% — fail pipeline if exceeded
MIN_RECORDS_PER_RUN      = 100    # Alert if ingestion seems suspiciously low
MAX_AMOUNT_USD           = 1_000_000  # Sanity cap — flag transactions above this
