# Financial Market Lakehouse

A production-style starter for building local-free data lakehouses. It demonstrates ETL/ELT pipelines, data orchestration, data validation, transformations (dbt + DuckDB), containerized services, and performance monitoring.

## 🏗️ Architecture

```mermaid
graph TD
    A[Yahoo Finance / Alpha Vantage] -->|Ingestion| B(Bronze Layer - JSON)
    B -->|Great Expectations| C{Data Validation}
    C -->|Success| D(Silver Layer - Clean Parquet)
    C -->|Failure| E[Alert / Fail Pipeline]
    D -->|dbt runs| F(Gold Layer - DuckDB Marts)
    F -->|Analysis| G[Grafana / Prometheus / Notebooks]
```

## 🛠️ Prerequisites
- Python 3.10+
- Docker & Docker Compose
- Make (optional, but recommended for automation commands)

## 🚀 One-Command Startup
To set up your python virtual environment, install requirements, copy environment variables, and build/launch Docker container services (Airflow, Prometheus, Grafana), simply run:
```bash
chmod +x scripts/bootstrap.sh
./scripts/bootstrap.sh
```
Or use the Makefile:
```bash
make up
```

## 🔐 Environment Variables
A `.env.example` file is included at the root level. Ensure a `.env` exists with appropriate settings:
- `ALPHA_VANTAGE_API_KEY`: API Key for incremental daily updates.
- `MINIO_ROOT_USER` & `MINIO_ROOT_PASSWORD`: Root logins for local MinIO S3 simulation.
- `AIRFLOW_WEBSERVER_PORT`: Local port for Airflow UI (default: `8080`).

## 🔄 First-Run Backfill & Daily Ingestion
1. **First Run (Backfill)**: Download 5 years of historical stock data for Yahoo Finance.
   ```bash
   make backfill
   ```
2. **Daily Incremental Run**: Fetch the latest daily prices from Alpha Vantage.
   ```bash
   make daily
   ```

## 📊 Sample Analytical Queries
15 interview-ready analytical SQL queries for Gold models can be found in `analytics/duckdb_queries.sql`. These cover:
- Daily returns & 30-day rolling volatility
- Golden Cross & Death Cross moving average indicators
- Maximum peak-to-trough drawdowns
- Monthly growth rate of close prices (MoM)

## 🩺 Monitoring and Alerting
- **Prometheus Exporter**: Runs on port `8000` to track `pipeline_duration_seconds`, `ingestion_rows_total`, `validation_failures_total`, and others.
- **Grafana Dashboard**: Accessible at `http://localhost:3000` (User: `admin` / Password: `admin`), provisioned with the pipeline metrics dashboard.
- **Slack & Email Alerts**: Alert hooks are integrated inside Airflow DAG tasks to post details to a Slack webhook or SMTP relay on failures.

## 🔧 Troubleshooting
- **No data in silver/gold layers?** Run the demo seeding utility `sh scripts/seed_demo_data.sh` to generate local mock JSON data.
- **Port Conflict?** Change the mapped port inside the `.env` file before executing `make up`.

## 💼 Resume Bullet Points
- **Designed and built** an end-to-end financial data lakehouse using a Medallion Architecture (Bronze/Silver/Gold) on a DuckDB database.
- **Implemented automated data quality validations** using Great Expectations, preventing corrupt data ingestion and keeping validation failures logged under Prometheus metrics.
- **Orchestrated complex daily ELT processing** using Apache Airflow, integrating Slack webhook and email alerts for task failures.
- **Engineered modular dbt transform pipelines** for rolling volatility, drawdown analysis, and SMA indicators to serve interview-ready analytics queries.
