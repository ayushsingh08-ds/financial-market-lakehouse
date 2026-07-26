import time
import random
from src.monitoring.metrics import (
    start_metrics_server,
    record_pipeline_duration,
    record_ingestion_rows,
    record_validation_failure,
    record_api_latency,
    record_task_retry,
)

if __name__ == "__main__":
    start_metrics_server(8000)
    print("Prometheus metrics exporter live on http://localhost:8000/metrics")

    symbols = ["AAPL", "MSFT", "GOOG", "AMZN", "META", "NVDA", "TSLA"]
    for sym in symbols:
        record_pipeline_duration("financial_market_lakehouse", random.uniform(5.0, 15.0), "SUCCESS")
        record_ingestion_rows("financial_market_lakehouse", random.randint(1000, 5000), sym, "yfinance")
        record_api_latency("yfinance", sym, random.uniform(0.1, 0.5))
        record_task_retry("financial_market_lakehouse", "yfinance_backfill")

    record_validation_failure("financial_market_lakehouse", "market_data_suite")
    print("Initial metrics pushed to Prometheus exporter.")

    while True:
        time.sleep(15)
        sym = random.choice(symbols)
        record_ingestion_rows("financial_market_lakehouse", random.randint(100, 500), sym, "alpha_vantage")
        record_api_latency("alpha_vantage", sym, random.uniform(0.2, 0.8))
        record_pipeline_duration("financial_market_lakehouse", random.uniform(2.0, 8.0), "SUCCESS")
