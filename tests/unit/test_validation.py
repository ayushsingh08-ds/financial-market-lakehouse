"""Unit tests for Great Expectations validation runner module."""

from datetime import datetime
import pandas as pd
import pytest

from src.validation.ge_runner import load_latest_bronze_batch, run_validation


@pytest.fixture
def valid_market_df():
    """Valid pandas DataFrame adhering to market data expectation suite."""
    return pd.DataFrame(
        {
            "symbol": ["AAPL", "MSFT"],
            "date": ["2024-01-01", "2024-01-01"],
            "open": [180.0, 370.0],
            "high": [182.0, 375.0],
            "low": [179.0, 368.0],
            "close": [181.5, 372.0],
            "volume": [50000000, 25000000],
            "ingestion_timestamp": [datetime.now().isoformat(), datetime.now().isoformat()],
            "source": ["yfinance", "yfinance"],
        }
    )


@pytest.fixture
def invalid_market_df():
    """Invalid DataFrame violating close price and volume constraints."""
    return pd.DataFrame(
        {
            "symbol": ["AAPL"],
            "date": ["2024-01-01"],
            "open": [180.0],
            "high": [182.0],
            "low": [179.0],
            "close": [-5.0],  # Negative close price (violates close > 0)
            "volume": [-100],  # Negative volume (violates volume >= 0)
            "ingestion_timestamp": [datetime.now().isoformat()],
            "source": ["yfinance"],
        }
    )


def test_run_validation_success(valid_market_df):
    summary = run_validation(df=valid_market_df)
    assert summary["success"] is True
    assert summary["unsuccessful_expectations"] == 0


def test_run_validation_failure_raises_value_error(invalid_market_df):
    with pytest.raises(ValueError, match="Data quality contract validation failed"):
        run_validation(df=invalid_market_df)


def test_load_latest_bronze_batch(tmp_path):
    # Test file not found when directory empty
    with pytest.raises(FileNotFoundError):
        load_latest_bronze_batch(bronze_dir=tmp_path)
