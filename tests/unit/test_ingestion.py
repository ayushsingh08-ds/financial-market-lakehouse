"""Unit tests for yfinance backfill and Alpha Vantage incremental ingestion modules."""

from datetime import datetime
from unittest.mock import MagicMock, patch
import pandas as pd
import pytest

from src.common.schemas import CANONICAL_COLUMNS
from src.ingestion.alpha_vantage_incremental import (
    AlphaVantageRateLimitError,
    fetch_alpha_vantage_daily,
    parse_and_filter_daily_payload,
    run_incremental,
    save_bronze_json as save_av_bronze_json,
)
from src.ingestion.metadata import get_last_processed
from src.ingestion.yfinance_backfill import (
    normalize_yfinance_df,
    run_backfill,
    save_bronze_json,
)


@pytest.fixture
def sample_yfinance_df():
    """Mock yfinance history output DataFrame with named Date index."""
    dates = pd.date_range(start="2024-01-01", periods=3, freq="D", name="Date")
    return pd.DataFrame(
        {
            "Open": [100.0, 102.0, 101.0],
            "High": [105.0, 106.0, 103.0],
            "Low": [99.0, 101.0, 100.0],
            "Close": [104.0, 103.0, 102.5],
            "Volume": [1000, 1500, 1200],
        },
        index=dates,
    )


@pytest.fixture
def sample_alpha_vantage_payload():
    """Mock Alpha Vantage TIME_SERIES_DAILY response payload."""
    return {
        "Meta Data": {"1. Information": "Daily Prices", "2. Symbol": "AAPL"},
        "Time Series (Daily)": {
            "2024-01-03": {
                "1. open": "180.0",
                "2. high": "182.0",
                "3. low": "179.0",
                "4. close": "181.5",
                "5. volume": "50000000",
            },
            "2024-01-02": {
                "1. open": "178.0",
                "2. high": "180.5",
                "3. low": "177.5",
                "4. close": "179.0",
                "5. volume": "45000000",
            },
            "2024-01-01": {
                "1. open": "175.0",
                "2. high": "177.0",
                "3. low": "174.0",
                "4. close": "176.5",
                "5. volume": "40000000",
            },
        },
    }


def test_normalize_yfinance_df(sample_yfinance_df):
    normalized = normalize_yfinance_df(sample_yfinance_df, "AAPL")

    assert len(normalized) == 3
    assert "symbol" in normalized.columns
    assert "ingestion_timestamp" in normalized.columns
    assert "source" in normalized.columns
    assert normalized["symbol"].iloc[0] == "AAPL"
    assert normalized["source"].iloc[0] == "yfinance"


def test_save_bronze_json_writes_immutable_batch_files(sample_yfinance_df, tmp_path):
    normalized = normalize_yfinance_df(sample_yfinance_df, "AAPL")
    saved_1 = save_bronze_json(normalized, base_dir=tmp_path, batch_id="batch1")
    saved_2 = save_bronze_json(normalized, base_dir=tmp_path, batch_id="batch2")

    assert saved_1 == 3
    assert saved_2 == 3
    partition_dir = tmp_path / "year=2024" / "month=01" / "day=01"
    files = sorted(p.name for p in partition_dir.glob("*.json"))
    assert files == [
        "yfinance_raw_2024-01-01_batch1.json",
        "yfinance_raw_2024-01-01_batch2.json",
    ]


@patch("src.ingestion.yfinance_backfill.yf.Ticker")
def test_run_backfill_success(mock_ticker_cls, sample_yfinance_df, tmp_path):
    mock_ticker = MagicMock()
    mock_ticker.history.return_value = sample_yfinance_df
    mock_ticker_cls.return_value = mock_ticker

    db_path = tmp_path / "metadata.duckdb"
    bronze_dir = tmp_path / "bronze"

    result = run_backfill(
        symbols=["AAPL"],
        period="1d",
        run_id="test_run_1",
        bronze_dir=bronze_dir,
        db_path=db_path,
    )

    assert result["status"] == "SUCCESS"
    assert result["total_rows"] == 3
    assert result["symbol_metrics"]["AAPL"] == 3


def test_parse_and_filter_alpha_vantage_watermark(sample_alpha_vantage_payload):
    # Test without watermark - should return all 3 rows
    df_all = parse_and_filter_daily_payload(sample_alpha_vantage_payload, "AAPL")
    assert len(df_all) == 3
    assert df_all["source"].iloc[0] == "alpha_vantage"

    # Test with watermark cutoff (2024-01-01) - should return 2 rows (2024-01-02 and 2024-01-03)
    cutoff = datetime(2024, 1, 1)
    df_filtered = parse_and_filter_daily_payload(sample_alpha_vantage_payload, "AAPL", last_processed=cutoff)
    assert len(df_filtered) == 2


def test_parse_empty_alpha_vantage_payload_returns_canonical_columns():
    df_empty = parse_and_filter_daily_payload({}, "AAPL")
    assert df_empty.empty
    assert list(df_empty.columns) == CANONICAL_COLUMNS


@patch("src.ingestion.alpha_vantage_incremental.time.sleep")
@patch("src.ingestion.alpha_vantage_incremental.requests.get")
def test_fetch_alpha_vantage_fails_fast_on_rate_limit(mock_get, mock_sleep):
    mock_resp = MagicMock()
    mock_resp.json.return_value = {"Information": "Daily API rate limit reached."}
    mock_resp.raise_for_status.return_value = None
    mock_get.return_value = mock_resp

    with pytest.raises(AlphaVantageRateLimitError):
        fetch_alpha_vantage_daily("AAPL", api_key="demo", max_retries=3)

    assert mock_get.call_count == 1
    mock_sleep.assert_not_called()


@patch("src.ingestion.alpha_vantage_incremental.time.sleep")
@patch("src.ingestion.alpha_vantage_incremental.fetch_yfinance_fallback_df")
@patch("src.ingestion.alpha_vantage_incremental.fetch_alpha_vantage_daily")
def test_run_incremental_trips_circuit_breaker_without_sleep(
    mock_av_fetch, mock_yf_fallback, mock_sleep, sample_yfinance_df, tmp_path
):
    mock_av_fetch.side_effect = AlphaVantageRateLimitError("Rate limit exceeded")
    mock_yf_fallback.return_value = normalize_yfinance_df(sample_yfinance_df, "AAPL")

    result = run_incremental(
        symbols=["AAPL", "MSFT", "GOOGL"],
        api_key="demo",
        run_id="test_cb_1",
        bronze_dir=tmp_path / "bronze",
        db_path=tmp_path / "metadata.duckdb",
    )

    assert result["status"] == "SUCCESS"
    assert result["av_circuit_breaker_tripped"] is True
    assert mock_av_fetch.call_count == 1
    assert mock_yf_fallback.call_count == 3
    mock_sleep.assert_not_called()


@patch("src.ingestion.alpha_vantage_incremental.fetch_yfinance_fallback_df")
def test_run_incremental_does_not_advance_watermark_on_empty_run(mock_yf_fallback, tmp_path):
    mock_yf_fallback.return_value = pd.DataFrame(columns=CANONICAL_COLUMNS)
    db_path = tmp_path / "metadata.duckdb"

    result = run_incremental(
        symbols=["AAPL"],
        api_key="",
        run_id="test_empty_1",
        bronze_dir=tmp_path / "bronze",
        db_path=db_path,
    )

    assert result["status"] == "SUCCESS"
    assert result["total_rows"] == 0
    assert get_last_processed("alpha_vantage_incremental", db_path=db_path) is None


def test_save_av_bronze_json_writes_immutable_batch_files(sample_yfinance_df, tmp_path):
    normalized = normalize_yfinance_df(sample_yfinance_df, "MSFT")
    saved_1 = save_av_bronze_json(normalized, base_dir=tmp_path, batch_id="r1")
    saved_2 = save_av_bronze_json(normalized, base_dir=tmp_path, batch_id="r2")

    assert saved_1 == 3
    assert saved_2 == 3
    partition_dir = tmp_path / "year=2024" / "month=01" / "day=01"
    files = sorted(p.name for p in partition_dir.glob("*.json"))
    assert files == [
        "alpha_vantage_raw_2024-01-01_r1.json",
        "alpha_vantage_raw_2024-01-01_r2.json",
    ]


@patch("src.ingestion.alpha_vantage_incremental.requests.get")
def test_run_incremental_success(mock_get, sample_alpha_vantage_payload, tmp_path):
    mock_resp = MagicMock()
    mock_resp.json.return_value = sample_alpha_vantage_payload
    mock_resp.raise_for_status.return_value = None
    mock_get.return_value = mock_resp

    db_path = tmp_path / "metadata.duckdb"
    bronze_dir = tmp_path / "bronze"

    result = run_incremental(
        symbols=["AAPL"],
        api_key="demo",
        run_id="test_inc_1",
        bronze_dir=bronze_dir,
        db_path=db_path,
    )

    assert result["status"] == "SUCCESS"
    assert result["total_rows"] == 3
    assert result["symbol_metrics"]["AAPL"] == 3
