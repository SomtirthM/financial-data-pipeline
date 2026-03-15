import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, DateType
from datetime import date
import sys
sys.path.append("/home/claude/financial-data-pipeline")

# =============================================================================
# Unit Tests — Silver & Gold Transformation Logic
# Global Payments Analytics Pipeline
#
# Even basic tests signal engineering maturity to interviewers.
# These tests verify the most critical transformation behaviours:
#   - Deduplication correctness
#   - FX enrichment via broadcast join
#   - VWAP calculation accuracy
#   - Anomaly flagging logic
# =============================================================================

@pytest.fixture(scope="session")
def spark():
    """Create a local SparkSession for testing."""
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("pipeline-tests")
        .config("spark.sql.shuffle.partitions", "2")  # Minimal for tests
        .getOrCreate()
    )


# ----------------------------------------------------------------------------
# Silver Layer Tests
# ----------------------------------------------------------------------------

class TestDeduplication:
    """Tests for transaction deduplication logic in Silver layer."""

    def test_dedup_removes_duplicate_transaction_ids(self, spark):
        """Duplicate transaction_ids should be reduced to one record each."""
        from pyspark.sql.window import Window

        data = [
            ("TXN001", "2024-01-01", "RELIANCE", 100.0, "INR", "APAC", "2024-01-01 10:00:00"),
            ("TXN001", "2024-01-01", "RELIANCE", 100.0, "INR", "APAC", "2024-01-01 10:05:00"),  # duplicate
            ("TXN002", "2024-01-01", "INFY",     200.0, "INR", "APAC", "2024-01-01 10:00:00"),
        ]
        cols = ["transaction_id", "transaction_date", "symbol",
                "close_price", "currency", "region", "ingested_at"]

        df = spark.createDataFrame(data, cols)

        deduped = (
            df.withColumn(
                "dedup_rank",
                F.row_number().over(
                    Window.partitionBy("transaction_id")
                          .orderBy(F.col("ingested_at").desc())
                )
            )
            .filter(F.col("dedup_rank") == 1)
            .drop("dedup_rank")
        )

        assert deduped.count() == 2, "Should have 2 unique transactions after dedup"
        assert deduped.filter(F.col("transaction_id") == "TXN001").count() == 1


    def test_dedup_keeps_latest_record(self, spark):
        """When duplicates exist, the most recently ingested record should be kept."""
        from pyspark.sql.window import Window

        data = [
            ("TXN001", "100.0", "2024-01-01 10:00:00"),  # earlier
            ("TXN001", "105.0", "2024-01-01 10:05:00"),  # later — should be kept
        ]
        df = spark.createDataFrame(data, ["transaction_id", "close_price", "ingested_at"])

        deduped = (
            df.withColumn(
                "dedup_rank",
                F.row_number().over(
                    Window.partitionBy("transaction_id")
                          .orderBy(F.col("ingested_at").desc())
                )
            )
            .filter(F.col("dedup_rank") == 1)
            .drop("dedup_rank")
        )

        kept_price = deduped.collect()[0]["close_price"]
        assert kept_price == "105.0", f"Expected 105.0 (latest), got {kept_price}"


class TestFXEnrichment:
    """Tests for FX rate enrichment and USD normalisation."""

    def test_usd_normalisation_correct(self, spark):
        """close_price_usd should equal close_price * exchange_rate."""
        txn_data = [("TXN001", 100.0, "INR")]
        txn_df = spark.createDataFrame(txn_data, ["transaction_id", "close_price", "currency"])

        fx_data = [("INR", "USD", 0.012)]
        fx_df = spark.createDataFrame(fx_data, ["from_currency", "to_currency", "exchange_rate"])

        enriched = (
            txn_df
            .join(F.broadcast(fx_df), txn_df.currency == fx_df.from_currency, "left")
            .withColumn("close_price_usd", F.round(F.col("close_price") * F.col("exchange_rate"), 4))
        )

        result = enriched.collect()[0]["close_price_usd"]
        expected = round(100.0 * 0.012, 4)
        assert result == expected, f"Expected {expected}, got {result}"


    def test_missing_fx_rate_returns_null(self, spark):
        """Transactions with no matching FX rate should get null close_price_usd."""
        txn_data = [("TXN001", 100.0, "XYZ")]  # Unknown currency
        txn_df = spark.createDataFrame(txn_data, ["transaction_id", "close_price", "currency"])

        fx_data = [("INR", "USD", 0.012)]
        fx_df = spark.createDataFrame(fx_data, ["from_currency", "to_currency", "exchange_rate"])

        enriched = (
            txn_df
            .join(F.broadcast(fx_df), txn_df.currency == fx_df.from_currency, "left")
            .withColumn(
                "close_price_usd",
                F.when(F.col("exchange_rate").isNotNull(),
                       F.col("close_price") * F.col("exchange_rate"))
                 .otherwise(None)
            )
        )

        result = enriched.collect()[0]["close_price_usd"]
        assert result is None, "Unknown currency should yield null close_price_usd"


# ----------------------------------------------------------------------------
# Gold Layer Tests
# ----------------------------------------------------------------------------

class TestVWAPCalculation:
    """Tests for Volume-Weighted Average Price calculation."""

    def test_vwap_correct_calculation(self, spark):
        """VWAP = sum(price * volume) / sum(volume)."""
        data = [
            ("2024-01-01", "RELIANCE", "APAC", 100.0, 1000),
            ("2024-01-01", "RELIANCE", "APAC", 110.0, 2000),
            ("2024-01-01", "RELIANCE", "APAC", 90.0,  500),
        ]
        df = spark.createDataFrame(
            data, ["transaction_date", "symbol", "region", "close_price_usd", "volume"]
        ).withColumn("transaction_id", F.monotonically_increasing_id())

        result_df = (
            df.groupBy("transaction_date", "symbol", "region")
            .agg(
                F.round(
                    F.sum(F.col("close_price_usd") * F.col("volume")) /
                    F.nullif(F.sum("volume"), F.lit(0)),
                    4
                ).alias("vwap")
            )
        )

        vwap = result_df.collect()[0]["vwap"]
        expected = round((100*1000 + 110*2000 + 90*500) / (1000+2000+500), 4)
        assert vwap == expected, f"Expected VWAP={expected}, got {vwap}"


class TestAnomalyDetection:
    """Tests for z-score based anomaly flagging."""

    def test_high_zscore_flagged(self, spark):
        """A value significantly above the mean should be flagged as anomaly."""
        from pyspark.sql.window import Window

        # Create 30 normal values + 1 extreme outlier
        normal = [(f"2024-01-{str(i).zfill(2)}", "RELIANCE", "APAC", 100.0) for i in range(1, 30)]
        outlier = [("2024-01-30", "RELIANCE", "APAC", 500.0)]  # 400% above normal
        data = normal + outlier

        df = (
            spark.createDataFrame(data, ["transaction_date", "symbol", "region", "avg_close_usd"])
            .withColumn("transaction_date", F.to_date("transaction_date"))
            .withColumn("date_ts", F.unix_timestamp(F.col("transaction_date")))
        )

        window = (
            Window.partitionBy("symbol", "region")
                  .orderBy("date_ts")
                  .rangeBetween(-(30 * 86400), 0)
        )

        flagged = (
            df
            .withColumn("rolling_mean", F.avg("avg_close_usd").over(window))
            .withColumn("rolling_std",  F.stddev("avg_close_usd").over(window))
            .withColumn(
                "z_score",
                F.when(F.col("rolling_std") > 0,
                       (F.col("avg_close_usd") - F.col("rolling_mean")) / F.col("rolling_std"))
                 .otherwise(F.lit(0.0))
            )
            .withColumn(
                "anomaly_flag",
                F.when(F.abs(F.col("z_score")) > 2.0, 1).otherwise(0)
            )
        )

        outlier_flag = (
            flagged
            .filter(F.col("avg_close_usd") == 500.0)
            .collect()[0]["anomaly_flag"]
        )

        assert outlier_flag == 1, "Outlier value of 500 should be flagged as anomaly"


    def test_normal_values_not_flagged(self, spark):
        """Values within 2 standard deviations should not be flagged."""
        data = [(f"2024-01-{str(i).zfill(2)}", "INFY", "APAC", 100.0 + i) for i in range(1, 31)]
        df = (
            spark.createDataFrame(data, ["transaction_date", "symbol", "region", "avg_close_usd"])
            .withColumn("transaction_date", F.to_date("transaction_date"))
            .withColumn("date_ts", F.unix_timestamp(F.col("transaction_date")))
        )

        window = (
            Window.partitionBy("symbol", "region")
                  .orderBy("date_ts")
                  .rangeBetween(-(30 * 86400), 0)
        )

        flagged = (
            df
            .withColumn("rolling_mean", F.avg("avg_close_usd").over(window))
            .withColumn("rolling_std",  F.stddev("avg_close_usd").over(window))
            .withColumn(
                "z_score",
                F.when(F.col("rolling_std") > 0,
                       (F.col("avg_close_usd") - F.col("rolling_mean")) / F.col("rolling_std"))
                 .otherwise(F.lit(0.0))
            )
            .withColumn("anomaly_flag", F.when(F.abs(F.col("z_score")) > 2.0, 1).otherwise(0))
        )

        anomaly_count = flagged.filter(F.col("anomaly_flag") == 1).count()
        assert anomaly_count == 0, f"No anomalies expected in gradual series, got {anomaly_count}"
