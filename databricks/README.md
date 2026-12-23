# Databricks Medallion Notebooks

These notebooks mirror the local PySpark + Delta Lake pipeline in `src/spark/` using the standard Databricks `.py` notebook source format (`# Databricks notebook source`).

## Import into Databricks Free Edition
1. Open your Databricks workspace → **Workspace** → **Import**.
2. Upload all three notebooks:
   - `01_bronze_ingestion.py`
   - `02_silver_merge_and_dq.py`
   - `03_gold_analytics_and_scd2.py`
3. Create a Unity Catalog Volume (e.g., `/Volumes/main/market_lakehouse/raw/bronze/`) and upload sample raw JSON files from `storage/bronze/`.

## Configure a 3-Task Databricks Workflow Job
1. **Task 1 (`bronze_ingest`)** → `01_bronze_ingestion.py`
   - Parameters: `raw_input_path`, `bronze_table_path`, `quarantine_table_path`, `run_id={{job.run_id}}`
2. **Task 2 (`silver_merge_dq`)** → `02_silver_merge_and_dq.py` (depends on `bronze_ingest`)
   - Parameters: `bronze_table_path`, `silver_table_path`, `quarantine_table_path`
3. **Task 3 (`gold_marts_scd2`)** → `03_gold_analytics_and_scd2.py` (depends on `silver_merge_dq`)
   - Parameters: `silver_table_path`, `gold_root_path`

## Recommended Screenshots for Portfolio
Save screenshots from your Databricks run under `docs/screenshots/`:
- `databricks-workflow.png` — completed 3-task Job DAG run
- `delta-history.png` — `DESCRIBE HISTORY` output from notebook 02 showing `WRITE`, `MERGE`, and `OPTIMIZE`
- `spark-ui.png` — Spark SQL / DAG execution graph
