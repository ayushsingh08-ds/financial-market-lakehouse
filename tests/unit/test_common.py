"""Unit tests for foundational common modules (config, logger, schemas, storage)."""

from datetime import datetime
from pathlib import Path
import pandas as pd
import pytest

from src.common.config import settings
from src.common.logger import get_logger
from src.common.schemas import (
    CANONICAL_COLUMNS,
    validate_market_data_schema,
)
from src.common.storage import (
    build_partition_path,
    read_json,
    read_parquet,
    write_json,
    write_parquet,
)


def test_config_defaults():
    assert settings.PIPELINE_NAME == "financial_market_lakehouse"
    assert "AAPL" in settings.DEFAULT_SYMBOLS
    assert isinstance(settings.BRONZE_DIR, Path)


def test_logger_factory():
    logger = get_logger("test_logger")
    assert logger.name == "test_logger"
    # Ensure no duplicate handlers added on second call
    logger2 = get_logger("test_logger")
    assert len(logger2.handlers) == 1


def test_schema_validation_valid():
    df = pd.DataFrame(
        {
            "symbol": ["AAPL"],
            "date": ["2024-01-01"],
            "open": [150.0],
            "high": [155.0],
            "low": [149.0],
            "close": [152.5],
            "volume": [1000000],
            "ingestion_timestamp": [datetime.now()],
            "source": ["yfinance"],
        }
    )
    validated_df = validate_market_data_schema(df)
    assert list(validated_df.columns) == CANONICAL_COLUMNS
    assert validated_df["symbol"].iloc[0] == "AAPL"


def test_schema_validation_missing_column():
    df = pd.DataFrame({"symbol": ["AAPL"], "date": ["2024-01-01"]})
    with pytest.raises(ValueError, match="missing required columns"):
        validate_market_data_schema(df)


def test_storage_json_and_parquet(tmp_path):
    # Test partition path building
    p_path = build_partition_path(tmp_path, "2024-01-15")
    assert p_path == tmp_path / "year=2024" / "month=01" / "day=15"

    # Test JSON read/write
    json_file = p_path / "data.json"
    write_json({"status": "ok"}, json_file)
    data = read_json(json_file)
    assert data["status"] == "ok"

    # Test Parquet read/write
    parquet_file = p_path / "data.parquet"
    df = pd.DataFrame({"col1": [1, 2], "col2": ["a", "b"]})
    write_parquet(df, parquet_file)
    df_read = read_parquet(parquet_file)
    assert len(df_read) == 2
    assert df_read["col2"].tolist() == ["a", "b"]
