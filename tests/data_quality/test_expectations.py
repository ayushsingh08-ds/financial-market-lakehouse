"""Data quality tests evaluating Great Expectations expectation suite on market data."""

import pandas as pd
import pytest

from src.validation.ge_runner import run_validation
from src.validation.quarantine import split_valid_and_quarantine, write_quarantine_records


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


@pytest.mark.parametrize(
    "bad_override",
    [
        {"open": [-10.0, 240.0]},
        {"volume": [None, 40000000]},
        {"high": [470.0, 245.0], "low": [475.0, 235.0]},  # high < low
        {"symbol": [None, "TSLA"]},  # strict 100% non-null (no mostly=0.95)
    ],
)
def test_strict_ge_contract_rejects_violations(bad_override):
    data = {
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
    data.update(bad_override)
    df = pd.DataFrame(data)

    with pytest.raises(ValueError, match="Data quality contract validation failed"):
        run_validation(df=df)


def test_quarantine_splits_and_persists_dlq_records(tmp_path):
    df = pd.DataFrame(
        {
            "symbol": ["AAPL", "BAD1", "BAD2"],
            "date": ["2024-01-02", "2024-01-02", "not-a-date"],
            "open": [180.0, 100.0, 50.0],
            "high": [185.0, 95.0, 55.0],   # BAD1: high < low & high < open
            "low": [179.0, 99.0, 49.0],
            "close": [182.0, -5.0, 52.0],  # BAD1: non-positive close
            "volume": [1000, 500, -1],     # BAD2: negative volume & bad date
            "ingestion_timestamp": ["2024-01-02T16:00:00Z"] * 3,
            "source": ["yfinance"] * 3,
        }
    )

    valid_df, quarantine_df = split_valid_and_quarantine(df)
    assert len(valid_df) == 1
    assert valid_df["symbol"].iloc[0] == "AAPL"
    assert len(quarantine_df) == 2

    bad1_reasons = quarantine_df.loc[quarantine_df["symbol"] == "BAD1", "error_reasons"].iloc[0]
    assert "non_positive_close" in bad1_reasons
    assert "high_lt_low" in bad1_reasons

    written = write_quarantine_records(quarantine_df, quarantine_dir=tmp_path, batch_id="dlq_test")
    assert written == 2
    files = list(tmp_path.rglob("*.parquet"))
    assert len(files) == 1
    persisted = pd.read_parquet(files[0])
    assert len(persisted) == 2
    assert set(persisted["batch_id"]) == {"dlq_test"}
