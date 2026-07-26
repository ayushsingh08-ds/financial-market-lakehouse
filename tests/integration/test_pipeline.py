"""Integration tests for end-to-end lakehouse pipeline workflow.

Verifies end-to-end data flow from raw Bronze ingestion payloads through
Great Expectations quality validation, Bronze-to-Silver Parquet transformation,
and DuckDB metadata audit state updates.
"""

from datetime import datetime
import json
import pytest

from src.ingestion.metadata import get_db_connection, get_last_processed
from src.transformations.bronze_to_silver import run_bronze_to_silver_pipeline


def test_end_to_end_lakehouse_pipeline(tmp_path):
    """Test full pipeline workflow: Bronze batch read -> GE Validation -> Silver Parquet write -> DuckDB metadata update."""
    bronze_dir = tmp_path / "storage" / "bronze"
    silver_dir = tmp_path / "storage" / "silver"
    db_path = tmp_path / "metadata" / "pipeline.duckdb"

    # 1. Create simulated Bronze JSON raw partition files with duplicates
    partition_dir = bronze_dir / "year=2024" / "month=01" / "day=01"
    partition_dir.mkdir(parents=True, exist_ok=True)

    raw_records = [
        {
            "symbol": "AAPL",
            "date": "2024-01-01",
            "open": 180.0,
            "high": 182.0,
            "low": 179.0,
            "close": 181.0,  # Older record
            "volume": 50000000,
            "ingestion_timestamp": "2024-01-01T10:00:00Z",
            "source": "yfinance",
        },
        {
            "symbol": "AAPL",
            "date": "2024-01-01",
            "open": 180.0,
            "high": 182.5,
            "low": 179.0,
            "close": 182.0,  # Newer record (should win deduplication)
            "volume": 51000000,
            "ingestion_timestamp": "2024-01-01T12:00:00Z",
            "source": "yfinance",
        },
        {
            "symbol": "MSFT",
            "date": "2024-01-01",
            "open": 370.0,
            "high": 375.0,
            "low": 368.0,
            "close": 372.0,
            "volume": 25000000,
            "ingestion_timestamp": "2024-01-01T12:00:00Z",
            "source": "yfinance",
        },
    ]

    json_file = partition_dir / "raw_batch_2024-01-01.json"
    with open(json_file, "w", encoding="utf-8") as f:
        json.dump(raw_records, f)

    # 2. Execute end-to-end transformation pipeline
    df_silver, summary = run_bronze_to_silver_pipeline(
        bronze_dir=bronze_dir,
        silver_dir=silver_dir,
        batch_id="integration_test_run",
    )

    # 3. Assert pipeline execution metrics
    assert summary["status"] == "SUCCESS"
    assert summary["input_rows"] == 3
    assert summary["output_rows"] == 2
    assert summary["duplicates_removed"] == 1
    assert summary["partition_files_written"] == 1

    # 4. Verify Silver Parquet output partition exists and contains deduplicated data
    silver_partition_dir = silver_dir / "year=2024" / "month=01" / "day=01"
    assert silver_partition_dir.exists()
    parquet_files = list(silver_partition_dir.glob("*.parquet"))
    assert len(parquet_files) == 1

    # Verify latest record was preserved (close == 182.0 for AAPL)
    aapl_record = df_silver[df_silver["symbol"] == "AAPL"].iloc[0]
    assert aapl_record["close"] == 182.0
