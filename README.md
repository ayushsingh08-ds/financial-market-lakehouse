# Financial Market Medallion Lakehouse

An end-to-end financial market data lakehouse implementing the **Bronze → Silver → Gold** Medallion Architecture with **PySpark**, **Delta Lake**, **Databricks** notebooks, **Apache Airflow**, **dbt-core**, **DuckDB**, **Great Expectations**, **PostgreSQL**, **FastAPI**, **MinIO (S3)**, **Prometheus**, and **Grafana**.

![CI Pipeline](https://github.com/ayushsingh08-ds/financial-market-lakehouse/actions/workflows/ci.yml/badge.svg)
![Daily Pipeline](https://github.com/ayushsingh08-ds/financial-market-lakehouse/actions/workflows/daily_pipeline.yml/badge.svg)

---

## System Architecture

```mermaid
flowchart LR
    A["yfinance / Alpha Vantage API\n(Circuit-Breaker Fallback)"] --> B["Bronze Layer\nImmutable Raw JSON\n(Local / MinIO S3)"]
    B --> C["Data Quality Gate\nGE Suite + Explicit StructType"]
    C -- "Invalid / Corrupt Rows" --> Q["Quarantine / DLQ\nParquet & Delta DLQ\n(error_reasons + batch_id)"]
    C -- "Valid Rows" --> S1["Silver Layer (Parquet)\nUTC Timestamps + Dedup"]
    C -- "Valid Rows" --> S2["Silver Layer (Delta Lake)\nMERGE INTO (symbol, date)\nSchema Evolution + Z-Order"]
    S1 --> G1["Gold Marts (dbt + DuckDB)\nIncremental Facts · SCD2 Snapshot\nFK & Singular SQL Tests"]
    S2 --> G2["Gold Marts (PySpark / Databricks)\nfct_daily_metrics · SCD2 dim_symbols\nTime Travel (versionAsOf)"]
    G1 --> PG["Serving DB (PostgreSQL)\nIdempotent ON CONFLICT Upsert"]
    PG --> API["FastAPI REST Layer\npostgres | duckdb | auto"]
    G1 -.-> API
    G1 -.-> AI["AI Explanation Service\nllm (strict) | auto | rule-based"]
    G1 -.-> M["DuckDB Audit Tables\n-> Prometheus Exporter (:9100)\n-> Grafana"]
```

---

## Execution Modes

| Mode | Stack | Entrypoint |
| :--- | :--- | :--- |
| **1. Local PySpark + Delta Lake** | PySpark 3.5, Delta Lake 3.2 | `python -m src.spark.bronze_ingest` → `bronze_to_silver` → `silver_to_gold` |
| **2. Databricks Free Edition** | Databricks Notebooks + Workflows | `databricks/01_bronze_ingestion.py` → `02_silver_merge_and_dq.py` → `03_gold_analytics_and_scd2.py` |
| **3. Airflow + dbt + DuckDB** | Airflow 2.8, dbt-core 1.7, DuckDB, MinIO | `docker compose up -d` (DAG: `market_pipeline`) |
| **4. GitHub Actions Daily Batch** | Python 3.12, GE, dbt, DuckDB, Postgres | `.github/workflows/daily_pipeline.yml` (01:00 UTC Mon–Fri) |

---

## Technology Stack

| Domain | Technology | Purpose |
| :--- | :--- | :--- |
| **Language** | Python 3.11 / 3.12 | Ingestion, validation, transformations, API, tests |
| **Distributed Compute** | Apache Spark / PySpark 3.5.3 | Explicit `StructType` ingestion, Window analytics, batch ETL |
| **Table Format** | Delta Lake 3.2.1 | ACID transactions, `MERGE INTO`, schema evolution, `OPTIMIZE`/`ZORDER`, time travel |
| **Cloud Lakehouse** | Databricks Notebooks | Parameterized Workflow notebooks (`dbutils.widgets` + `taskValues`) |
| **Orchestration** | Apache Airflow 2.8.1 | Branching (backfill vs incremental), retries, XCom row counts, SLA/failure callbacks |
| **SQL Transformations** | dbt-core 1.7.4 + dbt-duckdb | Incremental fact models, SCD Type 2 snapshot, Jinja macros, FK & singular tests |
| **Analytical / Serving DB** | DuckDB & PostgreSQL | Local warehouse + metadata store; Postgres idempotent serving export |
| **Data Quality & DLQ** | Great Expectations 0.18 + Quarantine | Strict non-null/OHLC contracts + Parquet/Delta Dead Letter Queue |
| **Object Storage** | MinIO (S3 API) | Opt-in S3-compatible storage (`USE_MINIO=true`) for Bronze/Silver |
| **API Serving** | FastAPI + Uvicorn | Configurable `API_DATA_BACKEND=postgres\|duckdb\|auto` |
| **Observability** | Prometheus + Grafana | Real DuckDB-backed metrics exporter on port `9100` |

---

## Repository Structure

```text
financial-market-lakehouse/
├── airflow/dags/market_pipeline.py     # Daily Airflow DAG (branching, XCom, retries, callbacks)
├── analytics/queries.sql               # 15 DuckDB analytical SQL queries (fixed Query 11 window)
├── databricks/                         # Databricks notebook source files + Workflow guide
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_merge_and_dq.py
│   ├── 03_gold_analytics_and_scd2.py
│   └── README.md
├── dbt/                                # dbt-core + DuckDB project
│   ├── models/staging/stg_prices.sql   # Configurable SILVER_PATH reader + dedup
│   ├── models/intermediate/            # Returns, moving averages, rolling volatility
│   ├── models/marts/                   # Incremental fct_daily_prices, dim_symbols, snapshots
│   ├── snapshots/dim_symbols_snapshot.sql  # SCD Type 2 snapshot (strategy='check')
│   └── tests/                          # Singular SQL data quality tests
├── infrastructure/
│   ├── exporter.py                     # Real read-only DuckDB Prometheus exporter (:9100)
│   ├── prometheus/prometheus.yml       # Scrapes exporter (:9100) and Airflow
│   ├── grafana/                        # Provisioned dashboard & datasources
│   └── minio/bucket_init.sh            # S3 bucket setup
├── src/
│   ├── common/                         # config, logger, schemas, storage (USE_MINIO flag)
│   ├── ingestion/                      # yfinance backfill, AV circuit-breaker incremental, metadata
│   ├── validation/                     # GE runner (batch-scoped) + quarantine.py (DLQ)
│   ├── transformations/                # Pandas/Parquet Bronze-to-Silver + DLQ wiring
│   ├── spark/                          # PySpark + Delta Lake Medallion modules
│   │   ├── session.py
│   │   ├── bronze_ingest.py
│   │   ├── bronze_to_silver.py
│   │   ├── silver_to_gold.py
│   │   └── delta_maintenance.py
│   ├── export/publish_to_postgres.py   # Validated schema, NULL-safe upserts, RETURNING counts
│   ├── api/                            # FastAPI serving layer (postgres | duckdb | auto)
│   ├── ai/explanation_service.py       # OpenRouter summaries (strict llm | auto | rule-based)
│   └── monitoring/                     # Prometheus helpers & Slack/SMTP alerts
├── tests/
│   ├── unit/                           # Unit tests incl. test_spark_delta.py
│   ├── integration/test_pipeline.py
│   └── data_quality/test_expectations.py
├── requirements.txt                    # Core runtime, dbt, GE, API, pytest
├── requirements-spark.txt              # Optional PySpark 3.5.3 + Delta Lake 3.2.1
├── docker-compose.yml                  # Airflow, Postgres, MinIO, Prometheus, Grafana
└── .github/workflows/                  # ci.yml & daily_pipeline.yml
```

---

## Data Model

| Layer | Table / Model | Grain / Key | Notes |
| :--- | :--- | :--- | :--- |
| **Bronze** | `storage/bronze/year=YYYY/month=MM/day=DD/*.json` | Immutable batch | Replay-safe raw JSON; unique batch token per write |
| **DLQ** | `storage/quarantine/` & `storage/delta/quarantine` | Rejected row | `error_reasons`, `batch_id`, `quarantined_at` (or `_corrupt_record`) |
| **Silver** | `storage/silver/` & `storage/delta/silver` | `(symbol, date)` | UTC `TimestampType`, deduplicated, Delta `MERGE INTO` + schema evolution |
| **Gold (dbt)** | `fct_daily_prices` | `(symbol, date)` | Incremental model with 5-day late-arriving lookback window |
| **Gold (dbt)** | `dim_symbols_snapshot` | `(symbol, dbt_valid_from)` | SCD Type 2 tracking `data_source` changes |
| **Gold (Delta)** | `dim_symbols` | `(symbol, effective_from)` | SCD Type 2 using SHA-256 `row_hash` (`is_current`, `effective_to`) |
| **Gold (Both)** | `fct_stock_snapshot` | `(symbol)` | Latest price, SMAs (7/20/50d), 20d volatility, 52w high/low, crossover signal |
| **Gold (Both)** | `agg_monthly_summary` | `(symbol, month_start)` | Monthly OHLC, avg return, total volume, trading days |

---

## Setup & Quickstart

### 1. Core Python Environment (DuckDB, dbt, GE, FastAPI)
```bash
python -m venv venv
source venv/bin/activate  # Windows: .\venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env
```

### 2. Optional PySpark + Delta Lake Environment (Requires Java 17+)
```bash
pip install -r requirements-spark.txt
```

### 3. Run the Pipeline

**A. Ingestion → Validation → Silver (Parquet + DLQ) → Gold (dbt + DuckDB):**
```bash
python -m src.ingestion.yfinance_backfill
python -m src.validation.ge_runner --batch-date 2026-12-22
python -m src.transformations.bronze_to_silver
dbt run --project-dir ./dbt --profiles-dir ./dbt
dbt snapshot --project-dir ./dbt --profiles-dir ./dbt
dbt test --project-dir ./dbt --profiles-dir ./dbt
```

**B. PySpark + Delta Lake Medallion Pipeline:**
```bash
python -m src.spark.bronze_ingest
python -m src.spark.bronze_to_silver
python -m src.spark.silver_to_gold
python -m src.spark.delta_maintenance --optimize --show-history
```

**C. Serving API & Real Prometheus Exporter:**
```bash
# API supports API_DATA_BACKEND=postgres|duckdb|auto
API_DATA_BACKEND=duckdb uvicorn src.api.main:app --host 0.0.0.0 --port 8000 --reload

# Real DuckDB-backed Prometheus exporter on port 9100
python -m infrastructure.exporter
```

---

## Key Environment Variables

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `DEFAULT_SYMBOLS` | `AAPL,MSFT,GOOGL,AMZN,META,NVDA,TSLA` | Unified symbol list for backfill & incremental runs |
| `ALPHA_VANTAGE_API_KEY` | `""` | Optional; falls back to `yfinance` via circuit breaker on quota/rate notices |
| `ALPHA_VANTAGE_PACING_SECONDS` | `12.5` | Inter-request delay when calling Alpha Vantage |
| `USE_MINIO` | `false` (`true` in Docker) | Enables S3/MinIO uploads in `src/common/storage.py` |
| `API_DATA_BACKEND` | `postgres` | `postgres` (strict), `duckdb` (read-only local), or `auto` (fallback) |
| `AI_EXPLANATION_MODE` | `llm` | `llm` (strict, exits `1` on error), `auto` (explicit `rule_based` fallback), or `rule-based` |
| `SILVER_PATH` | `storage/silver` | Overrides Silver Parquet root path in `dbt/models/staging/stg_prices.sql` |
| `DUCKDB_PATH` | `metadata/pipeline.duckdb` | DuckDB warehouse & audit database path |
| `POSTGRES_URL` | `""` | Target PostgreSQL URI for serving export |
| `METRICS_EXPORTER_PORT` | `9100` | Port for real DuckDB Prometheus exporter |

---

## Testing & Verification

```bash
# Core unit, integration & data quality tests (57 passed, 1 skipped without Airflow)
python -m pytest tests/ -v

# PySpark + Delta Lake tests (automatically skipped if pyspark/delta are not installed)
python -m pytest tests/unit/test_spark_delta.py -v

# SQL formatting & Python lint
sqlfluff lint dbt/models --dialect duckdb
flake8 src tests
```

---

## Limitations & Future Work

- **Local Spark execution:** `src/spark/` runs in `local[*]` mode by default; cloud cluster execution uses the exported notebooks in `databricks/` on Databricks Free Edition.
- **No streaming broker yet:** Ingestion is batch/scheduled (daily after market close); Kafka/Event Hubs + Spark Structured Streaming is a planned extension.
- **Alpha Vantage free-tier limits:** When the daily quota is hit, the per-run circuit breaker falls back to `yfinance` immediately to avoid workflow timeouts.
- **Screenshots:** Add `docs/screenshots/databricks-workflow.png`, `delta-history.png`, and `grafana-real-metrics.png` after running your Databricks Workflow Job and local Docker stack.
