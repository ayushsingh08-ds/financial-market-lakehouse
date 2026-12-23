"""Prometheus metrics exporter backed by real DuckDB pipeline_audit and pipeline_metadata tables.

Exposes live operational metrics on port 9100 (avoiding collision with FastAPI on port 8000):
- lakehouse_last_run_rows_ingested
- lakehouse_last_run_duration_seconds
- lakehouse_last_run_timestamp_seconds
- lakehouse_total_runs{status}
- lakehouse_total_rows_ingested_cumulative
- lakehouse_watermark_timestamp_seconds
"""

import os
import time
from pathlib import Path

import duckdb
from prometheus_client import Gauge, start_http_server

from src.common.config import settings
from src.common.logger import get_logger

logger = get_logger(__name__)

LAST_RUN_ROWS = Gauge(
    "lakehouse_last_run_rows_ingested",
    "Rows ingested during the most recent pipeline run",
    ["pipeline_name"],
)
LAST_RUN_DURATION = Gauge(
    "lakehouse_last_run_duration_seconds",
    "Wall-clock duration of the most recent completed pipeline run in seconds",
    ["pipeline_name"],
)
LAST_RUN_TIMESTAMP = Gauge(
    "lakehouse_last_run_timestamp_seconds",
    "Unix epoch timestamp of the most recent completed pipeline run",
    ["pipeline_name"],
)
TOTAL_RUNS = Gauge(
    "lakehouse_total_runs",
    "Total pipeline runs recorded in DuckDB pipeline_audit by status",
    ["pipeline_name", "status"],
)
TOTAL_ROWS_CUMULATIVE = Gauge(
    "lakehouse_total_rows_ingested_cumulative",
    "Cumulative rows ingested across all recorded runs",
    ["pipeline_name"],
)
WATERMARK_TIMESTAMP = Gauge(
    "lakehouse_watermark_timestamp_seconds",
    "High-watermark timestamp recorded in DuckDB pipeline_metadata",
    ["pipeline_name"],
)


def refresh_metrics_from_duckdb(db_path: Path) -> bool:
    """Query DuckDB metadata tables (read-only) and update Prometheus gauges."""
    if not db_path.exists():
        logger.warning(f"DuckDB metadata file not found at '{db_path}'; skipping scrape refresh.")
        return False

    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        tables = {row[0] for row in conn.execute("SHOW TABLES").fetchall()}

        if "pipeline_audit" in tables:
            run_counts = conn.execute(
                """
                SELECT pipeline_name, status, COUNT(*), COALESCE(SUM(rows_ingested), 0)
                FROM pipeline_audit
                GROUP BY pipeline_name, status
                """
            ).fetchall()
            cumulative_by_pipeline = {}
            for pipeline_name, status, count_val, rows_sum in run_counts:
                TOTAL_RUNS.labels(pipeline_name=pipeline_name, status=status).set(count_val)
                cumulative_by_pipeline[pipeline_name] = (
                    cumulative_by_pipeline.get(pipeline_name, 0) + rows_sum
                )
            for pipeline_name, total_rows in cumulative_by_pipeline.items():
                TOTAL_ROWS_CUMULATIVE.labels(pipeline_name=pipeline_name).set(total_rows)

            latest_runs = conn.execute(
                """
                WITH ranked AS (
                    SELECT
                        pipeline_name,
                        rows_ingested,
                        start_time,
                        end_time,
                        ROW_NUMBER() OVER (
                            PARTITION BY pipeline_name
                            ORDER BY COALESCE(end_time, start_time) DESC
                        ) AS rn
                    FROM pipeline_audit
                )
                SELECT pipeline_name, rows_ingested, start_time, end_time
                FROM ranked
                WHERE rn = 1
                """
            ).fetchall()
            for pipeline_name, rows_ingested, start_time, end_time in latest_runs:
                LAST_RUN_ROWS.labels(pipeline_name=pipeline_name).set(rows_ingested or 0)
                if start_time and end_time:
                    duration = max(0.0, (end_time - start_time).total_seconds())
                    LAST_RUN_DURATION.labels(pipeline_name=pipeline_name).set(duration)
                    LAST_RUN_TIMESTAMP.labels(pipeline_name=pipeline_name).set(end_time.timestamp())

        if "pipeline_metadata" in tables:
            watermarks = conn.execute(
                """
                SELECT pipeline_name, last_processed_timestamp
                FROM pipeline_metadata
                WHERE last_processed_timestamp IS NOT NULL
                """
            ).fetchall()
            for pipeline_name, wm_ts in watermarks:
                WATERMARK_TIMESTAMP.labels(pipeline_name=pipeline_name).set(wm_ts.timestamp())

        return True
    finally:
        conn.close()


def main() -> None:
    port = int(os.getenv("METRICS_EXPORTER_PORT", "9100"))
    interval = int(os.getenv("METRICS_SCRAPE_INTERVAL_SECONDS", "15"))
    db_path = Path(os.getenv("DUCKDB_PATH", str(settings.DUCKDB_PATH)))

    start_http_server(port)
    logger.info(
        f"Real DuckDB Prometheus exporter live on http://0.0.0.0:{port}/metrics "
        f"[db_path={db_path}, interval={interval}s]"
    )

    while True:
        try:
            refresh_metrics_from_duckdb(db_path)
        except Exception as err:
            logger.warning(f"Failed to refresh Prometheus metrics from DuckDB: {err}")
        time.sleep(interval)


if __name__ == "__main__":
    main()
