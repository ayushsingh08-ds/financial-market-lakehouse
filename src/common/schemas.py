"""Canonical market data schemas and validation helpers.

Defines standard column names, pandas dtypes, and validation functions
to enforce data contracts across pipeline layer boundaries.
"""

from typing import Dict, List
import pandas as pd


# Canonical market schema column names
COL_SYMBOL: str = "symbol"
COL_DATE: str = "date"
COL_OPEN: str = "open"
COL_HIGH: str = "high"
COL_LOW: str = "low"
COL_CLOSE: str = "close"
COL_VOLUME: str = "volume"
COL_INGESTION_TIMESTAMP: str = "ingestion_timestamp"
COL_SOURCE: str = "source"

# Ordered list of all canonical market data columns
CANONICAL_COLUMNS: List[str] = [
    COL_SYMBOL,
    COL_DATE,
    COL_OPEN,
    COL_HIGH,
    COL_LOW,
    COL_CLOSE,
    COL_VOLUME,
    COL_INGESTION_TIMESTAMP,
    COL_SOURCE,
]

# Expected pandas data types for canonical columns
MARKET_SCHEMA_DTYPES: Dict[str, str] = {
    COL_SYMBOL: "string",
    COL_DATE: "datetime64[ns]",
    COL_OPEN: "float64",
    COL_HIGH: "float64",
    COL_LOW: "float64",
    COL_CLOSE: "float64",
    COL_VOLUME: "int64",
    COL_INGESTION_TIMESTAMP: "datetime64[ns]",
    COL_SOURCE: "string",
}


def validate_market_data_schema(df: pd.DataFrame) -> pd.DataFrame:
    """Validate DataFrame against canonical market schema contracts.

    Checks presence of required columns, coerces types where applicable,
    and ensures nullability rules on primary attributes (symbol, date, close).

    Args:
        df: Input pandas DataFrame to validate.

    Returns:
        pd.DataFrame: Validated DataFrame with coerced canonical dtypes.

    Raises:
        ValueError: If required columns are missing or contract validation fails.
    """
    if df.empty:
        raise ValueError("Cannot validate empty DataFrame")

    missing_cols = [col for col in CANONICAL_COLUMNS if col not in df.columns]
    if missing_cols:
        raise ValueError(f"Schema contract violation: missing required columns {missing_cols}")

    validated_df = df.copy()

    # Coerce date & timestamp columns to datetime64[ns]
    validated_df[COL_DATE] = pd.to_datetime(validated_df[COL_DATE])
    validated_df[COL_INGESTION_TIMESTAMP] = pd.to_datetime(validated_df[COL_INGESTION_TIMESTAMP])

    # Coerce numeric columns
    numeric_cols = [COL_OPEN, COL_HIGH, COL_LOW, COL_CLOSE]
    for col in numeric_cols:
        validated_df[col] = pd.to_numeric(validated_df[col], errors="coerce").astype("float64")

    validated_df[COL_VOLUME] = pd.to_numeric(validated_df[COL_VOLUME], errors="coerce").astype("int64")

    # Coerce string columns
    validated_df[COL_SYMBOL] = validated_df[COL_SYMBOL].astype("string")
    validated_df[COL_SOURCE] = validated_df[COL_SOURCE].astype("string")

    # Check for nulls in primary key candidates
    null_symbols = validated_df[COL_SYMBOL].isna().sum()
    null_dates = validated_df[COL_DATE].isna().sum()
    null_closes = validated_df[COL_CLOSE].isna().sum()

    if null_symbols > 0 or null_dates > 0 or null_closes > 0:
        raise ValueError(
            f"Schema contract violation: Null values found in core fields "
            f"(symbol nulls: {null_symbols}, date nulls: {null_dates}, close nulls: {null_closes})"
        )

    # Return DataFrame with ordered canonical columns
    return validated_df[CANONICAL_COLUMNS]
