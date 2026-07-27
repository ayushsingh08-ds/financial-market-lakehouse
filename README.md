# Financial Market Lakehouse

An end-to-end, production-grade financial market data lakehouse platform built with Python, Apache Airflow, DuckDB, dbt, Great Expectations, MinIO, Prometheus, and Grafana.

This repository demonstrates industry-standard data engineering practices using a **Medallion Architecture** (Bronze $\rightarrow$ Silver $\rightarrow$ Gold) designed to be free, local-first, modular, observable, and beginner-friendly.

---

##  System Architecture

```
+-----------------------------------------------------------------------------------+
|                               DATA SOURCES                                        |
|  - yfinance (5-Year Historical Backfill)                                         |
|  - Alpha Vantage (Daily Incremental Updates)                                      |
+-----------------------------------------+-----------------------------------------+
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|                             BRONZE LAYER (Raw JSON)                               |
|  storage/bronze/year=YYYY/month=MM/day=DD/yfinance_raw_YYYY-MM-DD.json            |
+-----------------------------------------+-----------------------------------------+
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|                        DATA QUALITY GATE (Great Expectations)                     |
|  Validates schema, nullability, price bounds (>0), and (symbol, date) uniqueness  |
+-----------------------------------------+-----------------------------------------+
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|                          SILVER LAYER (Parquet Partitioned)                       |
|  storage/silver/year=YYYY/month=MM/day=DD/silver_YYYY-MM-DD_batch.parquet         |
|  - Normalized UTC timestamps & canonical schema                                   |
|  - Deduplicated by (symbol, date) with latest ingestion_timestamp winning          |
+-----------------------------------------+-----------------------------------------+
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|                          GOLD LAYER (dbt + DuckDB Data Marts)                     |
|  metadata/pipeline.duckdb                                                         |
|  - Staging: stg_prices                                                            |
|  - Intermediate: int_daily_returns, int_moving_averages, int_rolling_volatility   |
|  - Marts: dim_symbols, fct_daily_prices, fct_daily_returns, agg_monthly_summary    |
+-----------------------------------------+-----------------------------------------+
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|                         OBSERVABILITY & MONITORING                                 |
|  - Airflow Orchestration DAG with Branching & Failure Callbacks                   |
|  - DuckDB Watermark & Audit Log (pipeline_metadata, pipeline_audit)               |
|  - Prometheus Metrics (Duration, Rows, Validation Errors, Latency, Retries)       |
|  - Grafana Pre-Provisioned Dashboards                                             |
|  - Slack Webhook & SMTP Email Failure Alerting                                    |
+-----------------------------------------------------------------------------------+
```

---

##  Technology Stack

| Domain | Technology | Purpose |
| :--- | :--- | :--- |
| **Language & Environment** | Python 3.11 / 3.12 | Core data pipelines, ingestion, and validation scripts |
| **Orchestration** | Apache Airflow 2.8.1 | DAG scheduling, branching, retries, and failure callbacks |
| **Object Storage** | MinIO (S3 API) | Local S3-compatible object store for Bronze/Silver data |
| **Data Quality** | Great Expectations | Data contract verification before Silver layer storage |
| **Transformations** | dbt-core & dbt-duckdb | Composable SQL modeling (Staging, Intermediate, Marts) |
| **Database Engine** | DuckDB 1.0+ | Fast in-process analytical engine and metadata store |
| **Metrics & Monitoring** | Prometheus | Exporter collecting pipeline duration, rows, and latency |
| **Visualization** | Grafana 10.x | Pre-configured dashboard for pipeline monitoring |
| **Containerization** | Docker Compose | Local-only container stack for Airflow, MinIO, Prometheus, Grafana |

---

##  Repository Structure

```
financial-market-lakehouse/
│
├── README.md                           # Comprehensive documentation & runbook
├── LICENSE                             # MIT License
├── .gitignore                          # Ignores bytecode, venv, secrets, DuckDB WAL
├── .env.example                        # Template environment configuration
├── requirements.txt                    # Pinned Python dependencies for local dev/testing
├── docker-compose.yml                  # 8-service local infrastructure stack
├── Makefile                            # Shortcuts for container, testing, and pipeline commands
├── .sqlfluff                           # SQLFluff formatting configuration for DuckDB
│
├── airflow/                            # Airflow orchestration configuration
│   ├── Dockerfile                      # Custom Airflow image based on Python 3.11
│   ├── requirements.txt                # Airflow container dependencies (synchronized)
│   └── dags/
│       └── market_pipeline.py          # Daily DAG with Branching, Retries, SLAs, Callbacks
│
├── src/                                # Core Python source modules
│   ├── __init__.py
│   ├── common/                         # Shared utility functions & data contracts
│   │   ├── config.py                   # Typed Settings dataclass from environment
│   │   ├── logger.py                   # Centralized logger factory with timestamp formatting
│   │   ├── schemas.py                  # Canonical market schema & contract validators
│   │   └── storage.py                  # Partition path generators & Parquet/JSON readers
│   │
│   ├── ingestion/                      # Data extraction modules
│   │   ├── yfinance_backfill.py        # 5-year historical backfill pipeline
│   │   ├── alpha_vantage_incremental.py# Incremental daily API fetch with watermark filter
│   │   └── metadata.py                 # DuckDB watermark & audit log manager
│   │
│   ├── validation/                     # Data quality verification
│   │   ├── ge_runner.py                # Great Expectations suite execution runner
│   │   └── expectations/
│   │       └── market_data_suite.json  # Great Expectations contract suite
│   │
│   ├── transformations/                # Medallion data cleaning & storage
│   │   ├── bronze_to_silver.py         # UTC normalization, deduplication & transformation
│   │   └── parquet_writer.py           # Partitioned Parquet writer
│   │
│   └── monitoring/                     # Observability & alerting
│       ├── metrics.py                  # Prometheus counters and histograms
│       └── alerts.py                   # Slack Webhook & SMTP Email failure alerting
│
├── dbt/                                # dbt SQL transformation project
│   ├── dbt_project.yml                 # dbt project configuration
│   ├── profiles.yml                    # DuckDB database profile connection
│   ├── macros/                         # Reusable Jinja macros
│   │   ├── calculate_returns.sql       # LAG() daily percentage return macro
│   │   ├── moving_average.sql          # Windowed moving average macro
│   │   └── rolling_volatility.sql      # STDDEV_SAMP rolling volatility macro
│   ├── models/                         # Modular SQL models
│   │   ├── sources.yml                 # Silver Parquet source definition
│   │   ├── staging/                    # stg_prices.sql & staging.yml
│   │   ├── intermediate/               # int_daily_returns, int_moving_averages, int_rolling_volatility
│   │   └── marts/                      # dim_symbols, fct_daily_prices, fct_daily_returns, fct_moving_averages, agg_monthly_summary
│   └── tests/                          # Custom singular SQL tests
│       ├── test_duplicate_symbol_date.sql
│       ├── test_future_dates.sql
│       ├── test_negative_prices.sql
│       └── test_volume_positive.sql
│
├── infrastructure/                     # Monitoring & storage configs
│   ├── prometheus/prometheus.yml       # Prometheus scraper configuration
│   ├── grafana/                        # Pre-provisioned Grafana dashboards
│   └── minio/bucket_init.sh            # Idempotent S3 bucket initialization script
│
├── metadata/                           # Persistent state & database
│   ├── migrations.sql                  # DDL migrations for DuckDB audit tables
│   └── pipeline.duckdb                 # DuckDB database metastore
│
├── storage/                            # Local Medallion Data Storage
│   ├── bronze/                         # Raw JSON partitions (year=YYYY/month=MM/day=DD/)
│   ├── silver/                         # Partitioned Parquet files
│   └── gold/                           # dbt Gold output marts
│
├── analytics/                          # Analytical queries & notebooks
│   └── queries.sql                     # 15 interview-ready DuckDB analytical SQL queries
│
├── tests/                              # Complete Pytest test suite
│   ├── unit/                           # Unit tests (common, ingestion, metadata, validation, transformations, monitoring, dag)
│   ├── integration/test_pipeline.py    # End-to-end integration test pipeline
│   └── data_quality/test_expectations.py # Data contract verification tests
│
├── scripts/
│   └── bootstrap.sh                    # One-command environment setup script
│
└── .github/workflows/
    └── ci.yml                          # GitHub Actions CI build, test & lint workflow
```

---

##  Prerequisites

- **Python**: Version `3.11` or `3.12`
- **Docker & Docker Compose**: Version `2.0+`
- **Make**: (Optional) for convenient single-word terminal commands

---

##  Quickstart & Setup Instructions

### One-Command Setup

Run the bootstrap script to create `.env`, initialize storage folders, set script permissions, and build containers:

```bash
sh scripts/bootstrap.sh --up
```

Alternatively, set up your Python virtual environment manually:

```bash
# 1. Create and activate virtual environment
python -m venv venv
source venv/bin/activate  # Linux/macOS
# On Windows: .\venv\Scripts\activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. Initialize configuration
cp .env.example .env

# 4. Launch Docker infrastructure
make up
```

---

##  Environment Variables

Key configuration variables defined in `.env.example`:

| Environment Variable | Default Value | Description |
| :--- | :--- | :--- |
| `PIPELINE_NAME` | `financial_market_lakehouse` | Unique pipeline name identifier |
| `AIRFLOW_WEBSERVER_PORT` | `8080` | Airflow Web UI port |
| `MINIO_PORT` | `9000` | MinIO S3 API port |
| `MINIO_CONSOLE_PORT` | `9001` | MinIO Web Console port |
| `PROMETHEUS_PORT` | `9090` | Prometheus UI port |
| `GRAFANA_PORT` | `3000` | Grafana Dashboard UI port |
| `ALPHA_VANTAGE_API_KEY` | `your_api_key` | Free Alpha Vantage API key |
| `SLACK_WEBHOOK_URL` | `""` | Incoming Slack Webhook URL for alerts |
| `SMTP_HOST` | `smtp.gmail.com` | SMTP host server for failure emails |

---

##  Execution Workflows

### 1. First-Run Historical Backfill

Fetches 5 years of daily market history for core tickers (`AAPL`, `MSFT`, `GOOG`, `AMZN`, `META`, `NVDA`, `TSLA`) via yfinance and partitions raw JSON under `storage/bronze/`:

```bash
make backfill
```

### 2. Daily Incremental Run

Queries Alpha Vantage for latest market data, reads DuckDB `last_processed_timestamp` watermark, filters out existing dates, and ingests incremental records:

```bash
make daily
```

### 3. Data Quality Validation, Silver Transformation & dbt Build

Execute the transformation and dbt modeling suite manually or inside Airflow:

```bash
# 1. Run Great Expectations quality checks
python -m src.validation.ge_runner

# 2. Execute Bronze-to-Silver Parquet transformation & deduplication
python -m src.transformations.bronze_to_silver

# 3. Build and test dbt Gold models
dbt run --project-dir ./dbt --profiles-dir ./dbt
dbt test --project-dir ./dbt --profiles-dir ./dbt
```

---

##  Airflow DAG Workflow Topology

The Airflow DAG (`market_pipeline`) runs on a daily schedule (`0 0 * * *`) with the following workflow topology:

```
                          [ decide_first_run ] (Branching)
                                 /        \
                                v          v
            [ yfinance_backfill ]          [ alpha_vantage_incremental ]
                                \          /
                                 v        v
                   [ great_expectations_validate ] (NONE_FAILED_MIN_ONE_SUCCESS)
                                     |
                                     v
                       [ bronze_to_silver_transform ]
                                     |
                                     v
                                [ dbt_run ]
                                     |
                                     v
                                [ dbt_test ]
                                     |
                                     v
                       [ update_metadata_success ]
```

---

##  Observability & Monitoring

Access local monitoring services:

- **Airflow UI**: [`http://localhost:8080`](http://localhost:8080) (`admin` / `admin`)
- **Grafana Dashboard**: [`http://localhost:3000`](http://localhost:3000) (`admin` / `admin`)
- **Prometheus UI**: [`http://localhost:9090`](http://localhost:9090)
- **MinIO Console**: [`http://localhost:9001`](http://localhost:9001) (`minioadmin` / `minioadmin`)

### Prometheus Metrics Tracked

- `pipeline_duration_seconds`: Histogram of total execution time.
- `ingestion_rows_total`: Counter of records ingested per symbol and source.
- `validation_failures_total`: Counter of data quality validation breaches.
- `api_latency_seconds`: Histogram of external API request response times.
- `task_retry_count`: Counter of task retries.

---

##  Sample Analytical Queries

The repository includes 15 interview-ready DuckDB analytical SQL queries in [`analytics/queries.sql`](file:///c:/Users/AYUSH%20SINGH/Documents/GitHub/financial-market-lakehouse/analytics/queries.sql):

- **Golden & Death Cross Signals**: Moving average crossover technical indicators (`7-day MA` vs. `20-day MA`).
- **Peak-to-Trough Drawdowns**: Windowed running-peak drawdown analysis per symbol.
- **Volatility Ranking**: Dense-ranking tickers by 20-day rolling standard deviation of daily returns.
- **Monthly Growth Rate**: Month-open to month-close price appreciation percentages.
- **Direct Parquet Lakehouse Queries**: Direct serverless DuckDB queries scanning Silver Parquet files (`read_parquet('storage/silver/*/*/*/*.parquet')`).

Run all analytical queries against DuckDB:

```bash
python -c "import duckdb; conn = duckdb.connect('metadata/pipeline.duckdb'); [conn.execute(q) for q in open('analytics/queries.sql').read().split(';') if q.strip()]; print('Executed successfully!')"
```

---

## 🐘 PostgreSQL Export & Serving Layer

The lakehouse includes an automated, production-grade export module (`src/export/publish_to_postgres.py`) to publish compiled Gold data marts from DuckDB into a target PostgreSQL database (e.g. Supabase, Neon, Render, or Local Docker Postgres) for low-latency widget and REST API serving.

### Published Gold Tables
- **`fct_stock_snapshot`**: Single latest record per ticker symbol containing price, 1d return, SMAs (7d, 20d, 50d), 20-day volatility, crossover signals, and 52-week high/low. Keyed by `(symbol)`.
- **`agg_monthly_summary`**: Monthly aggregate trading metrics by ticker symbol. Keyed by `(symbol, month_start)`.

### Setup & Usage

1. Configure `POSTGRES_URL` in your `.env` file:
   ```env
   POSTGRES_URL=postgresql://user:password@hostname:5432/dbname
   POSTGRES_SCHEMA=public
   ```

2. Run the exporter:
   ```bash
   # Export all Gold marts (uses DuckDB postgres extension with psycopg2 fallback)
   python -m src.export.publish_to_postgres

   # Dry-run preview without mutating destination database
   python -m src.export.publish_to_postgres --dry-run

   # Export specific table to custom schema
   python -m src.export.publish_to_postgres --table fct_stock_snapshot --schema analytics
   ```

3. **Idempotency Note**: The exporter uses upsert semantics (`ON CONFLICT (key) DO UPDATE`) via staging tables to guarantee safe, idempotent repeated runs without creating duplicate records. If `POSTGRES_URL` is unconfigured, the script fails gracefully into DuckDB-only mode.

---

## 🚀 FastAPI REST API Serving Layer

A production-grade, lightweight FastAPI REST web service (`src/api/main.py`) exposes high-performance API endpoints for web widgets, mobile apps, and external applications.

### Key API Endpoints
- **`GET /api/v1/health`**: API uptime check and active database backend reporter (`postgres` / `duckdb`).
- **`GET /api/v1/snapshot`**: Returns paginated ticker snapshots (supports `limit`, `offset`, and symbol `search`).
- **`GET /api/v1/snapshot/{symbol}`**: Returns single ticker snapshot (e.g. `/api/v1/snapshot/AAPL`) with 404 error handling for unknown symbols.
- **`GET /api/v1/signals`**: Returns current technical moving average crossover signals (`GOLDEN_CROSS_BULLISH` / `DEATH_CROSS_BEARISH`).

### Data Backend Strategy
- **Configurable Backend**: Set `API_DATA_BACKEND=postgres|duckdb|auto` in `.env`.
- **Hybrid Auto-Fallback**: Prefers PostgreSQL if `POSTGRES_URL` is configured and reachable; falls back to local read-only DuckDB (`metadata/pipeline.duckdb`) automatically if PostgreSQL is offline.

### Local Development Entrypoint
```bash
# Run API server locally with hot-reloading
uvicorn src.api.main:app --host 0.0.0.0 --port 8000 --reload
```
- Interactive Swagger UI: 👉 [**http://localhost:8000/docs**](http://localhost:8000/docs)
- Interactive ReDoc: 👉 [**http://localhost:8000/redoc**](http://localhost:8000/redoc)

### Free Cloud Deployment Alternatives
3. **Local Docker Compose**: Add container service to `docker-compose.yml` for unified local stack.

---

## 🤖 AI Market Explanation Service

An AI explanation generator (`src/ai/explanation_service.py`) generates concise 1–2 sentence plain-English technical market summaries for stock snapshot cards using OpenRouter Chat Completions API.

### Required Environment Variables
```env
LLM_PROVIDER=openrouter
OPENROUTER_API_KEY=sk-or-v1-...
MODEL_NAME=openrouter/free
AI_EXPLANATION_MODE=llm
OPENROUTER_SITE_URL=https://financiallakehouse.com
OPENROUTER_APP_NAME=Financial Market Lakehouse
```

### Strict Rules & No-Fallback Design
- **Real Data Only**: Summaries are built strictly from `fct_stock_snapshot` metrics (close price, daily return, 20d MA, volatility, technical signals).
- **Zero Dummy Data**: No synthetic or hardcoded template fallbacks.
- **Strict Error Handling**: If `OPENROUTER_API_KEY` is missing, database is unavailable, or LLM API fails, the service logs error details and exits with non-zero code `1`.

### Database Caching
Generated summaries are saved to table `snapshot_explanations` keyed by `(symbol, date)`. Subsequent runs skip LLM API calls for cached dates unless `--force-refresh` is passed.

### CLI Usage
```bash
# Generate explanations for all available stock symbols
python -m src.ai.explanation_service --all-symbols

# Process single symbol
python -m src.ai.explanation_service --symbol AAPL

# Force regenerate ignoring database cache
python -m src.ai.explanation_service --all-symbols --force-refresh
```

---

## 🔄 Automated Free GitHub Actions Daily Workflow

The repository includes a 100% free, automated GitHub Actions workflow (`.github/workflows/daily_pipeline.yml`) that runs daily at **01:00 UTC** (Monday-Friday after market close) to perform all ingestion, validation, transformation, dbt build, PostgreSQL export, and AI summary generation steps.

### Setup Instructions

1. Push your repository to GitHub.
2. Navigate to **Settings** $\rightarrow$ **Secrets and variables** $\rightarrow$ **Actions** $\rightarrow$ **New repository secret**.
3. Add the following secrets:

| Secret Name | Description / Value |
| :--- | :--- |
| **`POSTGRES_URL`** | `postgresql://postgres.YOUR_REF:YOUR_PASSWORD@aws-0-region.pooler.supabase.com:6543/postgres` |
| **`OPENROUTER_API_KEY`** | `sk-or-v1-YOUR_OPENROUTER_API_KEY` |
| **`ALPHA_VANTAGE_API_KEY`** | `YOUR_ALPHA_VANTAGE_API_KEY` |

4. Trigger manually anytime under **Actions** tab $\rightarrow$ **Daily Financial Market Lakehouse Pipeline** $\rightarrow$ **Run workflow**.





---

##  Testing & Validation

Run unit, integration, and data quality test suites:

```bash
# Run pytest across all test categories
make test

# Run linter style check
make lint
```

---

##  Troubleshooting

1. **duckdb.IOException (Invalid Database File)**:
   - If `metadata/pipeline.duckdb` was created as an empty 0-byte file during folder initialization, remove it (`rm metadata/pipeline.duckdb`) and re-run python scripts to allow DuckDB to initialize the database cleanly.
2. **Missing `distutils` on Python 3.12**:
   - Ensure `setuptools>=69.0.0` is installed (`pip install setuptools`).
3. **Port Conflicts**:
   - Update host port numbers inside `.env` before executing `make up`.

---

##  Future Improvements

- Add Apache Iceberg / Delta Lake table format integration for ACID transactions and time-travel querying.
- Expand dbt models with exponential moving averages (EMA) and MACD technical indicators.
- Implement automated Slack alert notifications for dbt test breaches.

---
