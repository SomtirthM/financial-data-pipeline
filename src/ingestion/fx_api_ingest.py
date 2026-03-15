import requests
import time
import logging
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
sys.path.append("/home/claude/financial-data-pipeline")

from configs.pipeline_config import (
    ALPHA_VANTAGE_API_KEY, ALPHA_VANTAGE_BASE_URL,
    FX_CURRENCY_PAIRS, BRONZE_FX_PATH
)

logger = logging.getLogger(__name__)

# =============================================================================
# Bronze Layer — FX Rates Ingestion via Alpha Vantage API
# =============================================================================
#
# WHY A LIVE API SOURCE?
# ----------------------
# A real production pipeline never relies solely on static files.
# Pulling FX rates from an external API demonstrates:
#   1. REST API integration — a core DE skill
#   2. Multi-source ingestion — the pipeline handles heterogeneous sources
#   3. Rate handling & retry logic — production-grade thinking
#
# Alpha Vantage free tier: 25 API calls/day, 5 calls/minute
# We fetch one rate per currency pair — 8 pairs = 8 calls, well within limits.
# =============================================================================


def fetch_fx_rate(from_currency: str, to_currency: str) -> dict:
    """
    Fetch current FX exchange rate from Alpha Vantage.

    Args:
        from_currency: Base currency code (e.g. 'EUR')
        to_currency:   Quote currency code (e.g. 'USD')

    Returns:
        Dict with rate details, or None if the call fails
    """
    params = {
        "function":      "CURRENCY_EXCHANGE_RATE",
        "from_currency": from_currency,
        "to_currency":   to_currency,
        "apikey":        ALPHA_VANTAGE_API_KEY,
    }

    try:
        response = requests.get(ALPHA_VANTAGE_BASE_URL, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()

        rate_data = data.get("Realtime Currency Exchange Rate", {})
        if not rate_data:
            logger.warning(f"No rate data returned for {from_currency}/{to_currency}")
            return None

        return {
            "from_currency": rate_data.get("1. From_Currency Code"),
            "to_currency":   rate_data.get("3. To_Currency Code"),
            "exchange_rate": rate_data.get("5. Exchange Rate"),
            "last_refreshed": rate_data.get("6. Last Refreshed"),
            "fetched_at":    datetime.utcnow().isoformat(),
        }

    except requests.exceptions.RequestException as e:
        logger.error(f"API call failed for {from_currency}/{to_currency}: {e}")
        return None


def fetch_all_fx_rates(rate_limit_delay: float = 12.5) -> list:
    """
    Fetch FX rates for all configured currency pairs.
    Applies a delay between calls to respect Alpha Vantage's 5 calls/minute limit.

    Args:
        rate_limit_delay: Seconds to wait between API calls (12.5s = safe for free tier)

    Returns:
        List of rate dicts
    """
    rates = []

    for i, (from_ccy, to_ccy) in enumerate(FX_CURRENCY_PAIRS):
        logger.info(f"Fetching FX rate: {from_ccy}/{to_ccy} ({i+1}/{len(FX_CURRENCY_PAIRS)})")
        rate = fetch_fx_rate(from_ccy, to_ccy)

        if rate:
            rates.append(rate)
            logger.info(f"  Rate: 1 {from_ccy} = {rate['exchange_rate']} {to_ccy}")
        else:
            logger.warning(f"  Skipped {from_ccy}/{to_ccy} — no data returned")

        # Respect rate limit — pause between calls
        if i < len(FX_CURRENCY_PAIRS) - 1:
            time.sleep(rate_limit_delay)

    logger.info(f"FX fetch complete. {len(rates)}/{len(FX_CURRENCY_PAIRS)} rates retrieved.")
    return rates


def write_fx_rates_to_bronze(spark: SparkSession, rates: list) -> str:
    """
    Write fetched FX rates to Bronze Delta table.
    Appends each run — historical rates are preserved for time-travel queries.

    Args:
        spark: Active SparkSession
        rates: List of rate dicts from fetch_all_fx_rates()

    Returns:
        Path to Bronze FX Delta table
    """
    if not rates:
        raise ValueError("No FX rates to write — check API key and connectivity.")

    fx_df = spark.createDataFrame(rates)

    # Cast types before writing (all values arrive as strings from JSON)
    fx_df = fx_df.withColumns({
        "exchange_rate":  F.col("exchange_rate").cast("double"),
        "last_refreshed": F.to_date(F.col("last_refreshed"), "yyyy-MM-dd HH:mm:ss"),
        "fetched_at":     F.to_timestamp(F.col("fetched_at")),
    })

    (
        fx_df.write
        .format("delta")
        .mode("append")          # Append — keeps full rate history
        .save(BRONZE_FX_PATH)
    )

    count = spark.read.format("delta").load(BRONZE_FX_PATH).count()
    logger.info(f"FX rates written to Bronze. Total records: {count}")
    return BRONZE_FX_PATH


def get_fx_rates_mock(spark: SparkSession) -> str:
    """
    Mock FX rates for local testing when API key is not available.
    Uses approximate real-world rates — replace with live fetch in production.

    This lets you develop and test the full pipeline without burning API calls.
    """
    mock_rates = [
        {"from_currency": "EUR", "to_currency": "USD", "exchange_rate": 1.08,  "last_refreshed": "2024-01-15", "fetched_at": datetime.utcnow().isoformat()},
        {"from_currency": "GBP", "to_currency": "USD", "exchange_rate": 1.27,  "last_refreshed": "2024-01-15", "fetched_at": datetime.utcnow().isoformat()},
        {"from_currency": "INR", "to_currency": "USD", "exchange_rate": 0.012, "last_refreshed": "2024-01-15", "fetched_at": datetime.utcnow().isoformat()},
        {"from_currency": "JPY", "to_currency": "USD", "exchange_rate": 0.0067,"last_refreshed": "2024-01-15", "fetched_at": datetime.utcnow().isoformat()},
        {"from_currency": "AUD", "to_currency": "USD", "exchange_rate": 0.65,  "last_refreshed": "2024-01-15", "fetched_at": datetime.utcnow().isoformat()},
        {"from_currency": "SGD", "to_currency": "USD", "exchange_rate": 0.74,  "last_refreshed": "2024-01-15", "fetched_at": datetime.utcnow().isoformat()},
        {"from_currency": "HKD", "to_currency": "USD", "exchange_rate": 0.128, "last_refreshed": "2024-01-15", "fetched_at": datetime.utcnow().isoformat()},
        {"from_currency": "CAD", "to_currency": "USD", "exchange_rate": 0.74,  "last_refreshed": "2024-01-15", "fetched_at": datetime.utcnow().isoformat()},
        {"from_currency": "USD", "to_currency": "USD", "exchange_rate": 1.0,   "last_refreshed": "2024-01-15", "fetched_at": datetime.utcnow().isoformat()},
    ]
    logger.info("Using mock FX rates for testing.")
    return write_fx_rates_to_bronze(spark, mock_rates)
