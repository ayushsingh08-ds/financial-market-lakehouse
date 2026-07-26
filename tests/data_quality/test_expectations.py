"""Data quality tests evaluating Great Expectations expectation suite on market data."""

import pandas as pd
import pytest

from src.validation.ge_runner import run_validation


def test_market_data_expectation_suite_validation():
    """Verify that a compliant market dataset satisfies all configured expectations."""
    df = pd.DataFrame(
        {
            "symbol": ["NVDA", "TSLA"],
            "date": ["2024-01-02", "2024-01-02"],
            "open": [480.0, 240.0],
            "high": [490.0, 245.0],
            "low": [475.0, 235.0],
            "close": [485.0, 242.0],
            "volume": [30000000, 40000000],
            "ingestion_timestamp": ["2024-01-02T16:00:00Z", "2024-01-02T16:00:00Z"],
            "source": ["alpha_vantage", "alpha_vantage"],
        }
    )

    summary = run_validation(df=df)
    assert summary["success"] is True
    assert summary["evaluated_expectations"] > 0
