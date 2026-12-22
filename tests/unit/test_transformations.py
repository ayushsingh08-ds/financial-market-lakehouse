"""Unit tests for Bronze-to-Silver transformation pipeline and Parquet writer."""

from datetime import datetime, timedelta
import pandas as pd
import pytest

from src.transformations.bronze_to_silver import (
    run_bronze_to_silver_pipeline,
    transform_bronze_records,
)
from src.transformations.parquet_writer import write_silver_parquet_partitions


@pytest.fixture
def raw_bronze_df():
    """Sample Bronze raw DataFrame with duplicates and un-normalized timestamps."""
    ts_old = datetime.now() - timedelta(hours=2)
    ts_new = datetime.now()

    return pd.DataFrame(
        {
            "symbol": ["AAPL", "AAPL", "MSFT"],
            "date": ["2024-01-01", "2024-01-01", "2024-01-01"],  # AAPL has duplicate on 2024-01-01
            "open": [180.0, 180.5, 370.0],
            "high": [182.0, 183.0, 375.0],
            "low": [179.0, 179.5, 368.0],
            "close": [181.0, 182.5, 372.0],  # Latest AAPL close is 182.5
            "volume": [50000000, 51000000, 25000000],
            "ingestion_timestamp": [ts_old.isoformat(), ts_new.isoformat(), ts_new.isoformat()],
            "source": ["yfinance", "yfinance", "yfinance"],
        }
    )


def test_transform_bronze_records_deduplication(raw_bronze_df):
    df_silver, stats = transform_bronze_records(raw_bronze_df)

    assert stats["input_rows"] == 3
    assert stats["output_rows"] == 2
    assert stats["duplicates_removed"] == 1

    # Verify latest AAPL record was preserved (close == 182.5)
    aapl_row = df_silver[df_silver["symbol"] == "AAPL"].iloc[0]
    assert aapl_row["close"] == 182.5


def test_write_silver_parquet_partitions(raw_bronze_df, tmp_path):
    df_silver, _ = transform_bronze_records(raw_bronze_df)
    partitions_count = write_silver_parquet_partitions(df_silver, silver_dir=tmp_path)

    assert partitions_count == 1
    partition_dir = tmp_path / "year=2024" / "month=01" / "day=01"
    assert partition_dir.exists()

    parquet_files = list(partition_dir.glob("*.parquet"))
    assert len(parquet_files) == 1


def test_run_bronze_to_silver_pipeline(tmp_path):
    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"

    # Create dummy bronze JSON file
    partition_dir = bronze_dir / "year=2024" / "month=01" / "day=01"
    partition_dir.mkdir(parents=True, exist_ok=True)
    json_file = partition_dir / "yfinance_raw_2024-01-01.json"

    dummy_records = [
        {
            "symbol": "GOOG",
            "date": "2024-01-01",
            "open": 140.0,
            "high": 142.0,
            "low": 139.0,
            "close": 141.5,
            "volume": 15000000,
            "ingestion_timestamp": datetime.now().isoformat(),
            "source": "yfinance",
        }
    ]
    import json
    with open(json_file, "w", encoding="utf-8") as f:
        json.dump(dummy_records, f)

    df_result, summary = run_bronze_to_silver_pipeline(
        bronze_dir=bronze_dir,
        silver_dir=silver_dir,
        batch_id="test_batch_1",
    )

    assert summary["status"] == "SUCCESS"
    assert summary["output_rows"] == 1
    assert summary["partition_files_written"] == 1
    assert summary["quarantined_rows"] == 0
    assert str(df_result["ingestion_timestamp"].dtype).endswith("UTC]")


def test_bronze_to_silver_quarantines_bad_rows_and_preserves_utc_timestamp(tmp_path):
    import json

    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"
    quarantine_dir = tmp_path / "quarantine"
    partition_dir = bronze_dir / "year=2024" / "month=01" / "day=01"
    partition_dir.mkdir(parents=True, exist_ok=True)

    records = [
        {
            "symbol": "AAPL",
            "date": "2024-01-01",
            "open": 180.0,
            "high": 182.0,
            "low": 179.0,
            "close": 181.5,
            "volume": 100000,
            "ingestion_timestamp": "2024-01-01T16:00:00Z",
            "source": "yfinance",
        },
        {
            "symbol": "BAD",
            "date": "2024-01-01",
            "open": 180.0,
            "high": 170.0,  # invalid: high < low
            "low": 175.0,
            "close": -1.0,  # invalid: negative close
            "volume": 1000,
            "ingestion_timestamp": "2024-01-01T16:00:00Z",
            "source": "yfinance",
        },
    ]
    (partition_dir / "yfinance_raw_2024-01-01_mix.json").write_text(
        json.dumps(records), encoding="utf-8"
    )

    df_silver, summary = run_bronze_to_silver_pipeline(
        bronze_dir=bronze_dir,
        silver_dir=silver_dir,
        quarantine_dir=quarantine_dir,
        batch_id="mix_test",
    )

    assert summary["status"] == "SUCCESS"
    assert summary["input_rows"] == 2
    assert summary["quarantined_rows"] == 1
    assert summary["output_rows"] == 1
    assert list(df_silver["symbol"]) == ["AAPL"]
    assert len(list(quarantine_dir.rglob("*.parquet"))) == 1
