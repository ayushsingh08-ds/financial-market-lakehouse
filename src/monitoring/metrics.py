"""Prometheus metrics monitoring module.

Defines and exposes Prometheus counters and histograms for pipeline execution times,
row counts, validation failure counts, API request latencies, and task retry counts.
"""

from typing import Optional
from prometheus_client import Counter, Histogram, start_http_server

from src.common.logger import get_logger

logger = get_logger(__name__)

# --- Prometheus Metric Definitions ---

PIPELINE_DURATION_SECONDS = Histogram(
    "pipeline_duration_seconds",
    "Duration of pipeline execution in seconds",
    labelnames=["pipeline_name", "status"],
)

INGESTION_ROWS_TOTAL = Counter(
    "ingestion_rows_total",
    "Total count of market data rows ingested",
    labelnames=["pipeline_name", "symbol", "source"],
)

VALIDATION_FAILURES_TOTAL = Counter(
    "validation_failures_total",
    "Total count of data quality validation failures",
    labelnames=["pipeline_name", "suite_name"],
)

API_LATENCY_SECONDS = Histogram(
    "api_latency_seconds",
    "Latency of external API calls in seconds",
    labelnames=["api_name", "symbol"],
)

TASK_RETRY_COUNT = Counter(
    "task_retry_count",
    "Total count of task retries triggered during execution",
    labelnames=["pipeline_name", "task_id"],
)


# --- Metrics Exporter HTTP Server ---

def start_metrics_server(port: int = 8000) -> None:
    """Start standalone Prometheus HTTP metrics exporter server.

    Args:
        port: Port number for metrics HTTP server (default: 8000).
    """
    try:
        start_http_server(port)
        logger.info(f"Prometheus HTTP metrics exporter server started on port {port}.")
    except Exception as err:
        logger.warning(f"Could not start Prometheus HTTP server on port {port}: {str(err)}")


# --- Metric Recording Helper Functions ---

def record_pipeline_duration(
    pipeline_name: str,
    duration_seconds: float,
    status: str = "success",
) -> None:
    """Record execution duration of a pipeline run.

    Args:
        pipeline_name: Unique identifier for the pipeline.
        duration_seconds: Elapsed execution duration in seconds.
        status: Execution status ('success' or 'failure').
    """
    try:
        PIPELINE_DURATION_SECONDS.labels(
            pipeline_name=pipeline_name, status=status
        ).observe(duration_seconds)
        logger.debug(f"Prometheus: Recorded duration {duration_seconds}s for '{pipeline_name}'.")
    except Exception as err:
        logger.warning(f"Failed to record pipeline duration metric: {str(err)}")


def record_ingestion_rows(
    pipeline_name: str,
    count: int,
    symbol: str = "all",
    source: str = "unknown",
) -> None:
    """Increment ingested market data rows counter.

    Args:
        pipeline_name: Unique identifier for the pipeline.
        count: Row count to add to counter.
        symbol: Market ticker symbol.
        source: Data provider source.
    """
    try:
        INGESTION_ROWS_TOTAL.labels(
            pipeline_name=pipeline_name, symbol=symbol, source=source
        ).inc(count)
        logger.debug(f"Prometheus: Incremented row count by {count} for '{pipeline_name}'.")
    except Exception as err:
        logger.warning(f"Failed to record ingestion rows metric: {str(err)}")


def record_validation_failure(
    pipeline_name: str,
    suite_name: str = "market_data_suite",
) -> None:
    """Increment data quality validation failure counter.

    Args:
        pipeline_name: Unique identifier for the pipeline.
        suite_name: Name of expectation suite evaluated.
    """
    try:
        VALIDATION_FAILURES_TOTAL.labels(
            pipeline_name=pipeline_name, suite_name=suite_name
        ).inc()
        logger.warning(f"Prometheus: Recorded validation failure for '{pipeline_name}'.")
    except Exception as err:
        logger.warning(f"Failed to record validation failure metric: {str(err)}")


def record_api_latency(
    api_name: str,
    symbol: str,
    latency_seconds: float,
) -> None:
    """Observe response latency of an external API request.

    Args:
        api_name: Name of API service (e.g. 'yfinance', 'alpha_vantage').
        symbol: Ticker symbol queried.
        latency_seconds: Request duration in seconds.
    """
    try:
        API_LATENCY_SECONDS.labels(
            api_name=api_name, symbol=symbol
        ).observe(latency_seconds)
        logger.debug(f"Prometheus: Observed API latency {latency_seconds}s for '{api_name}'.")
    except Exception as err:
        logger.warning(f"Failed to record API latency metric: {str(err)}")


def record_task_retry(
    pipeline_name: str,
    task_id: str,
) -> None:
    """Increment task retry count metric.

    Args:
        pipeline_name: Unique identifier for the pipeline.
        task_id: Identifier of task retried.
    """
    try:
        TASK_RETRY_COUNT.labels(
            pipeline_name=pipeline_name, task_id=task_id
        ).inc()
        logger.info(f"Prometheus: Incremented retry count for task '{task_id}'.")
    except Exception as err:
        logger.warning(f"Failed to record task retry metric: {str(err)}")
