# Global Payments Analytics Pipeline

A production-grade, cloud-native data pipeline that ingests multi-source payments transaction data, applies Spark optimisation techniques, and delivers business-ready analytical metrics via a **Medallion Architecture** on Databricks.

---

## Problem Statement

Financial institutions processing cross-border payment transactions face two core challenges:

1. **Volume & velocity** — high-throughput transaction data arrives from multiple sources (batch files + real-time API feeds) with strict SLA requirements
2. **Analytical reliability** — downstream teams need clean, auditable, business-ready datasets for regulatory reporting and operational dashboards

This pipeline addresses both: it ingests raw transaction data from a Kaggle batch source and an Alpha Vantage FX rates API, processes it through a three-layer medallion architecture, and surfaces key payment metrics into Delta Lake Gold tables with a lightweight visualisation layer.

---

## Architecture

```
[Kaggle Batch CSV]         [Alpha Vantage FX API]
        |                           |
        └──────────┬────────────────┘
                   ▼
          ┌─────────────────┐
          │  BRONZE LAYER   │  Raw ingestion, Delta Lake format,
          │  (Auto Loader)  │  schema evolution, no transformations
          └────────┬────────┘
                   │  PySpark
                   ▼
          ┌─────────────────┐
          │  SILVER LAYER   │  Cleaning, deduplication, enrichment,
          │  (PySpark)      │  FX normalisation to USD, partitioning
          └────────┬────────┘
                   │  Aggregation
                   ▼
          ┌─────────────────┐
          │   GOLD LAYER    │  Business metrics, VWAP, anomaly flags,
          │  (Delta Lake)   │  regional summaries, visualisation-ready
          └─────────────────┘
                   │
                   ▼
        ┌──────────────────────┐
        │  Databricks Workflows │  Scheduled orchestration
        └──────────────────────┘
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Compute | Databricks (Community Edition) |
| Processing | Apache Spark / PySpark |
| Storage | Delta Lake (ADLS Gen2 / DBFS) |
| Ingestion | Auto Loader, REST API (Alpha Vantage) |
| Orchestration | Databricks Workflows |
| Language | Python 3.x, SQL |
| Visualisation | Databricks built-in display / matplotlib |

---

## Medallion Layer Breakdown

### Bronze — Raw Ingestion
The Bronze layer is append-only and contains data exactly as received from source systems. Auto Loader is used for incremental file ingestion from the batch CSV source, detecting new files automatically without full directory scans. The Alpha Vantage FX API is called via a Python REST client and raw responses are written directly to Delta as JSON-structured records. No business logic is applied here — the goal is a faithful, auditable record of every raw event.

**Key design decision:** Chose Auto Loader over a standard `spark.read` batch load because it handles schema evolution automatically and is idempotent — re-running the ingestion job does not create duplicate records. This mirrors production behaviour where new files land continuously.

### Silver — Cleaned & Enriched
The Silver layer applies PySpark transformations to produce a clean, conformed dataset. This includes null handling, deduplication on transaction ID, schema enforcement, and FX rate enrichment — joining transaction amounts to the FX rates table to normalise all values to USD. Partitioning is applied on `transaction_date` and `region` to optimise downstream query performance.

**Key design decision:** Applied broadcast join when enriching with the FX rates lookup table (small dimension, ~200 rows) to avoid a shuffle join across the full transaction dataset. This reduced transformation runtime significantly on larger data runs — the same technique applied at BoA on 1M+ record/day workloads.

### Gold — Business Metrics
The Gold layer contains aggregated, business-ready datasets built directly from Silver. Metrics include daily transaction volume and value by region, 7-day and 30-day rolling averages, volume-weighted average payment value (VWAP equivalent), and a simple anomaly flag for transactions exceeding 2 standard deviations from the rolling mean. These tables are the direct input to the visualisation layer.

**Key design decision:** Used Delta Lake's `OPTIMIZE` with Z-ordering on `transaction_date` for the Gold tables, as the primary access pattern for downstream analytics is date-range queries. This collocates related data in the same files and reduces scan costs.

---

## Key Design Decisions

- **Auto Loader over batch read** — idempotent incremental ingestion, handles schema evolution, production-realistic
- **Broadcast join for FX enrichment** — FX rates table is a small dimension (~200 rows); broadcasting avoids expensive shuffle, mirrors optimisation applied on 1M+ record/day workloads
- **Partition on `transaction_date` + `region`** — matches the primary query patterns of downstream analytics and regulatory reporting use cases
- **Delta Lake Z-ordering on Gold tables** — optimises date-range scans, the dominant access pattern for financial reporting
- **Caching of Silver dataset** — Silver data is read by multiple Gold aggregation jobs in the same pipeline run; persisting to memory avoids recomputation of the full transformation chain

---

## How to Run

### Prerequisites
- [Databricks Community Edition](https://community.databricks.com) account (free)
- [Kaggle account](https://kaggle.com) for dataset download
- [Alpha Vantage API key](https://alphavantage.co) (free tier)

### Setup Steps

**Step 1 — Clone the repo**
```bash
git clone https://github.com/YOUR_USERNAME/financial-data-pipeline.git
```

**Step 2 — Download the dataset**
Download the [Nifty 50 Stock Market Data](https://www.kaggle.com/datasets/rohanrao/nifty50-stock-market-data) from Kaggle and place CSVs in `data/sample_raw/`

**Step 3 — Configure credentials**
```python
# In configs/pipeline_config.py
ALPHA_VANTAGE_API_KEY = "your_key_here"
BASE_PATH = "/FileStore/financial-pipeline"  # DBFS path in Community Edition
```

**Step 4 — Run notebooks in sequence**
```
notebooks/01_bronze_ingestion.ipynb
notebooks/02_silver_transformation.ipynb
notebooks/03_gold_aggregation.ipynb
notebooks/04_visualisation.ipynb
```

**Step 5 — (Optional) Set up Databricks Workflow**
Import `orchestration/pipeline_workflow.yml` into your Databricks Workflows UI to schedule the full pipeline.

---

## Project Structure

```
financial-data-pipeline/
├── README.md
├── configs/
│   └── pipeline_config.py          # Centralised config & paths
├── data/
│   └── sample_raw/                 # Sample CSVs for demo
├── notebooks/
│   ├── 01_bronze_ingestion.ipynb
│   ├── 02_silver_transformation.ipynb
│   ├── 03_gold_aggregation.ipynb
│   └── 04_visualisation.ipynb
├── src/
│   ├── ingestion/
│   │   ├── auto_loader_ingest.py   # Batch CSV ingestion
│   │   └── fx_api_ingest.py        # Alpha Vantage API client
│   ├── transformations/
│   │   ├── silver_transforms.py    # PySpark cleaning logic
│   │   └── gold_aggregations.py    # Business metric calculations
│   └── utils/
│       ├── schema_definitions.py   # Centralised schema management
│       └── delta_utils.py          # Delta Lake helpers (optimize, vacuum)
├── orchestration/
│   └── pipeline_workflow.yml       # Databricks Workflow definition
├── tests/
│   └── test_transformations.py     # Unit tests for transformation logic
└── docs/
    └── data_dictionary.md          # Column definitions & business logic
```

---

## Sample Output Metrics (Gold Layer)

| Metric | Description |
|---|---|
| `daily_txn_volume` | Count of transactions per day per region |
| `daily_txn_value_usd` | Sum of transaction amounts normalised to USD |
| `rolling_7d_avg_value` | 7-day rolling average transaction value |
| `rolling_30d_avg_value` | 30-day rolling average transaction value |
| `vwap` | Volume-weighted average payment value |
| `anomaly_flag` | 1 if daily value > 2 std deviations from rolling mean |

---

## Author

**Somtirtha Mukherjee**
Senior Data Engineer | Databricks | PySpark | Snowflake | Azure
[LinkedIn](https://linkedin.com/in/YOUR_PROFILE) | [YouTube: The Data Couple](https://youtube.com/@thedatacouple)
