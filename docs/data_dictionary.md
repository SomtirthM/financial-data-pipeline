# Data Dictionary — Global Payments Analytics Pipeline

## Bronze Layer

### `bronze/transactions`
Raw transaction data as ingested from source CSV files. No transformations applied.

| Column | Type | Description |
|---|---|---|
| transaction_id | string | Unique identifier for each transaction record |
| transaction_date | string | Date of transaction (raw string — typed in Silver) |
| symbol | string | Stock/instrument ticker symbol |
| open | string | Opening price (raw string) |
| high | string | Daily high price (raw string) |
| low | string | Daily low price (raw string) |
| close | string | Closing price (raw string) |
| volume | string | Trading volume (raw string) |
| currency | string | Currency of the price values |
| region | string | Geographic region (APAC, EMEA, NA) |
| source_file | string | Path of the source file this record came from |
| ingested_at | timestamp | When this record was written to Bronze |

### `bronze/fx_rates`
Raw FX exchange rates fetched from Alpha Vantage API.

| Column | Type | Description |
|---|---|---|
| from_currency | string | Base currency code (e.g. INR) |
| to_currency | string | Quote currency code (always USD) |
| exchange_rate | string | Exchange rate (raw string) |
| last_refreshed | string | Timestamp of last rate update from API |
| fetched_at | timestamp | When this rate was fetched by the pipeline |

---

## Silver Layer

### `silver/transactions_enriched`
Cleaned, typed, deduplicated, and FX-enriched transaction data.

| Column | Type | Nullable | Description |
|---|---|---|---|
| transaction_id | string | No | Unique transaction identifier (deduplicated) |
| transaction_date | date | No | Typed transaction date |
| symbol | string | No | Stock/instrument ticker |
| open_price | double | Yes | Opening price (typed) |
| high_price | double | Yes | Daily high price (typed) |
| low_price | double | Yes | Daily low price (typed) |
| close_price | double | No | Closing price (typed) |
| volume | long | Yes | Trading volume (typed) |
| currency | string | Yes | Normalised currency code (uppercase) |
| region | string | Yes | Normalised region (uppercase) |
| close_price_usd | double | Yes | Close price normalised to USD via FX rate |
| fx_rate | double | Yes | FX rate applied for USD normalisation |
| ingested_at | timestamp | Yes | Original Bronze ingestion timestamp |
| transformed_at | timestamp | Yes | When Silver transformation was applied |

**Partition columns:** `transaction_date`, `region`

**Business rules applied:**
- Records with null `transaction_id`, `transaction_date`, or `close_price` are dropped
- Records with `close_price <= 0` are dropped
- Duplicates on `transaction_id` are resolved by keeping the most recently ingested record
- `close_price_usd` is null if no matching FX rate is found for the transaction currency
- `close_price_usd` is null if the computed USD value exceeds $1,000,000 (sanity cap)

---

## Gold Layer

### `gold/daily_metrics`
Daily aggregated transaction metrics per symbol and region.

| Column | Type | Description |
|---|---|---|
| transaction_date | date | The trading date |
| symbol | string | Stock/instrument ticker |
| region | string | Geographic region |
| daily_txn_count | long | Number of transaction records for this date/symbol/region |
| daily_close_sum_usd | double | Sum of all close prices in USD |
| daily_volume_sum | long | Total trading volume |
| vwap | double | Volume-Weighted Average Price = Σ(close_usd × volume) / Σ(volume) |
| avg_close_usd | double | Simple average close price in USD |
| aggregated_at | timestamp | When this aggregation was computed |

**Z-order columns:** `transaction_date`

### `gold/rolling_metrics`
Rolling window averages computed over daily metrics.

| Column | Type | Description |
|---|---|---|
| transaction_date | date | The trading date |
| symbol | string | Stock/instrument ticker |
| region | string | Geographic region |
| rolling_7d_avg | double | 7-day rolling average close price in USD |
| rolling_30d_avg | double | 30-day rolling average close price in USD |
| rolling_7d_vol | double | 7-day rolling average daily trading volume |
| computed_at | timestamp | When this computation was run |

**Window logic:** Rolling windows use `rangeBetween` in seconds (not row-based) to correctly handle non-contiguous trading days.

### `gold/anomaly_flags`
Statistical anomaly detection results per symbol and region.

| Column | Type | Description |
|---|---|---|
| transaction_date | date | The trading date |
| symbol | string | Stock/instrument ticker |
| region | string | Geographic region |
| avg_close_usd | double | That day's average close price in USD |
| rolling_mean | double | 30-day rolling mean close price |
| rolling_std | double | 30-day rolling standard deviation |
| z_score | double | (avg_close_usd - rolling_mean) / rolling_std |
| anomaly_flag | integer | 1 if abs(z_score) > 2.0, else 0 |
| flagged_at | timestamp | When the anomaly detection was run |

**Anomaly logic:** A record is flagged if its `z_score` magnitude exceeds 2.0 standard deviations from the 30-day rolling mean. This is a simplified form of the statistical monitoring used in production transaction surveillance systems at BFSI institutions.
