"""Row-level data quality quarantine (Dead Letter Queue) module.

Separates malformed market records from clean records before Silver layer
promotion and writes rejected rows with structured error reasons, batch ID,
and UTC timestamps to partitioned Parquet under storage/quarantine/.
"""

import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional, Tuple

import pandas as pd

from src.common.config import settings
from src.common.logger import get_logger
from src.common.schemas import (
    CANONICAL_COLUMNS,
    COL_CLOSE,
    COL_DATE,
    COL_HIGH,
    COL_LOW,
    COL_OPEN,
    COL_SYMBOL,
    COL_VOLUME,
)
from src.common.storage import build_partition_path, ensure_directory, write_parquet

logger = get_logger(__name__)

QUARANTINE_DIR_DEFAULT: Path = settings.STORAGE_DIR / "quarantine"
PRICE_COLUMNS: List[str] = [COL_OPEN, COL_HIGH, COL_LOW, COL_CLOSE]


def split_valid_and_quarantine(df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Split a market DataFrame into valid rows and quarantined DLQ rows.

    Enforces:
    - Required canonical columns present
    - Non-null symbol, date, OHLC prices, and volume
    - Valid parseable date values
    - Strictly positive OHLC prices (> 0)
    - Non-negative trading volume (>= 0)
    - Price envelope consistency (high >= low, high >= open/close, low <= open/close)

    Args:
        df: Raw or staged market DataFrame.

    Returns:
        Tuple[pd.DataFrame, pd.DataFrame]: (valid_df, quarantine_df) where
            quarantine_df contains an `error_reasons` semicolon-delimited string.
    """
    if df.empty:
        return df.copy(), pd.DataFrame(columns=list(df.columns) + ["error_reasons"])

    missing_cols = [col for col in CANONICAL_COLUMNS if col not in df.columns]
    if missing_cols:
        raise ValueError(f"Cannot quarantine records: missing required columns {missing_cols}")

    work = df.copy()
    reasons_per_row: List[List[str]] = [[] for _ in range(len(work))]

    # Non-null & non-empty checks on key string fields
    for idx, val in enumerate(work[COL_SYMBOL]):
        if pd.isna(val) or not str(val).strip():
            reasons_per_row[idx].append("null_or_empty_symbol")

    parsed_dates = pd.to_datetime(work[COL_DATE], errors="coerce")
    for idx, val in enumerate(parsed_dates):
        if pd.isna(val):
            reasons_per_row[idx].append("invalid_or_null_date")

    # Numeric coercion checks (preserve original row values for DLQ inspection)
    numeric_prices = {}
    for col in PRICE_COLUMNS:
        series = pd.to_numeric(work[col], errors="coerce")
        numeric_prices[col] = series
        for idx, val in enumerate(series):
            if pd.isna(val):
                reasons_per_row[idx].append(f"null_or_invalid_{col}")
            elif val <= 0:
                reasons_per_row[idx].append(f"non_positive_{col}")

    numeric_volume = pd.to_numeric(work[COL_VOLUME], errors="coerce")
    for idx, val in enumerate(numeric_volume):
        if pd.isna(val):
            reasons_per_row[idx].append("null_or_invalid_volume")
        elif val < 0:
            reasons_per_row[idx].append("negative_volume")

    # OHLC price envelope consistency checks
    open_s = numeric_prices[COL_OPEN]
    high_s = numeric_prices[COL_HIGH]
    low_s = numeric_prices[COL_LOW]
    close_s = numeric_prices[COL_CLOSE]

    for idx in range(len(work)):
        o_val, h_val, l_val, c_val = open_s.iloc[idx], high_s.iloc[idx], low_s.iloc[idx], close_s.iloc[idx]
        if pd.notna(h_val) and pd.notna(l_val) and h_val < l_val:
            reasons_per_row[idx].append("high_lt_low")
        if pd.notna(h_val) and pd.notna(o_val) and h_val < o_val:
            reasons_per_row[idx].append("high_lt_open")
        if pd.notna(h_val) and pd.notna(c_val) and h_val < c_val:
            reasons_per_row[idx].append("high_lt_close")
        if pd.notna(l_val) and pd.notna(o_val) and l_val > o_val:
            reasons_per_row[idx].append("low_gt_open")
        if pd.notna(l_val) and pd.notna(c_val) and l_val > c_val:
            reasons_per_row[idx].append("low_gt_close")

    error_strings = [";".join(r) for r in reasons_per_row]
    is_invalid = pd.Series([len(r) > 0 for r in reasons_per_row], index=work.index)

    valid_df = work.loc[~is_invalid].copy()
    quarantine_df = work.loc[is_invalid].copy()
    if not quarantine_df.empty:
        quarantine_df["error_reasons"] = [e for e, bad in zip(error_strings, is_invalid) if bad]
    else:
        quarantine_df = pd.DataFrame(columns=list(work.columns) + ["error_reasons"])

    return valid_df, quarantine_df


def write_quarantine_records(
    df_quarantine: pd.DataFrame,
    quarantine_dir: Optional[Path] = None,
    batch_id: Optional[str] = None,
) -> int:
    """Persist quarantined DLQ records as partitioned Parquet files.

    Partitions by processing date (UTC) so records with unparseable `date` values
    are still safely stored without crashing path generation.

    Args:
        df_quarantine: DataFrame of invalid rows with `error_reasons`.
        quarantine_dir: Target root directory (defaults to settings.STORAGE_DIR / 'quarantine').
        batch_id: Unique batch identifier for audit correlation.

    Returns:
        int: Number of quarantined records written.
    """
    if df_quarantine.empty:
        return 0

    target_root = quarantine_dir or QUARANTINE_DIR_DEFAULT
    ensure_directory(target_root)

    batch_token = batch_id or uuid.uuid4().hex[:8]
    quarantined_at = datetime.now(timezone.utc)
    partition_date = quarantined_at.strftime("%Y-%m-%d")
    partition_dir = build_partition_path(target_root, partition_date)

    out_df = df_quarantine.copy()
    out_df["batch_id"] = batch_token
    out_df["quarantined_at"] = quarantined_at.isoformat()

    # Cast mixed/corrupt columns to string so PyArrow never fails writing DLQ payloads
    for col in out_df.columns:
        if out_df[col].dtype == "object":
            out_df[col] = out_df[col].astype("string")

    file_path = partition_dir / f"quarantine_{partition_date}_{batch_token}.parquet"
    write_parquet(out_df, file_path)
    logger.warning(
        f"Quarantined {len(out_df)} invalid record(s) to DLQ '{file_path}' [batch_id={batch_token}]."
    )
    return len(out_df)
