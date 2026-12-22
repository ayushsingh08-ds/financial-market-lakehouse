"""yfinance historical market data backfill ingestion module.

Fetches 5 years of daily OHLCV market data for target tickers using yfinance,
normalizes attributes to canonical market schemas, partitions raw JSON payloads into
storage/bronze/year=YYYY/month=MM/day=DD/, and records audit state in DuckDB metadata store.
"""

import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
import pandas as pd
import yfinance as yf

from src.common.config import settings
from src.common.logger import get_logger
from src.common.schemas import (
    COL_CLOSE,
    COL_DATE,
    COL_HIGH,
    COL_LOW,
    COL_OPEN,
    COL_SOURCE,
    COL_SYMBOL,
    COL_VOLUME,
    validate_market_data_schema,
)
from src.common.storage import build_partition_path, write_json
from src.ingestion.metadata import complete_run, fail_run, start_run

logger = get_logger(__name__)

BACKFILL_SYMBOLS: List[str] = list(settings.DEFAULT_SYMBOLS)


def fetch_symbol_data_with_retry(
    symbol: str,
    period: str = "5y",
    max_retries: int = 3,
    backoff_factor: float = 2.0,
) -> pd.DataFrame:
    """Fetch ticker daily history from yfinance with exponential backoff retries.

    Args:
        symbol: Ticker symbol (e.g., 'AAPL').
        period: Data history range (default '5y').
        max_retries: Maximum attempt count.
        backoff_factor: Multiplicative factor for backoff delay.

    Returns:
        pd.DataFrame: Raw OHLCV DataFrame from yfinance.

    Raises:
        RuntimeError: If all retry attempts fail or no data is returned.
    """
    # Configure custom requests session with modern browser User-Agent header to avoid Yahoo rate-limit blocks
    import requests
    session = requests.Session()
    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        )
    })

    for attempt in range(1, max_retries + 1):
        try:
            logger.info(f"Fetching {period} history for ticker '{symbol}' (attempt {attempt}/{max_retries})...")
            ticker = yf.Ticker(symbol, session=session)
            df = ticker.history(period=period, interval="1d", auto_adjust=False)

            if df is None or df.empty:
                raise ValueError(f"No market data returned for symbol '{symbol}'")

            logger.info(f"Retrieved {len(df)} real rows for '{symbol}'.")
            return df
        except Exception as err:
            logger.warning(f"Attempt {attempt}/{max_retries} failed for '{symbol}': {str(err)}")
            if attempt == max_retries:
                raise RuntimeError(f"Exhausted all {max_retries} retries for '{symbol}': {str(err)}") from err
            time.sleep(backoff_factor ** attempt)


def normalize_yfinance_df(df: pd.DataFrame, symbol: str) -> pd.DataFrame:
    """Transform yfinance output into canonical market schema format.

    Args:
        df: Raw yfinance DataFrame.
        symbol: Ticker symbol.

    Returns:
        pd.DataFrame: Canonical schema-conforming DataFrame.
    """
    normalized = df.reset_index().copy()

    # Rename yfinance columns to canonical names (handles both Date index and generic index)
    column_mapping = {
        "Date": COL_DATE,
        "index": COL_DATE,
        "Open": COL_OPEN,
        "High": COL_HIGH,
        "Low": COL_LOW,
        "Close": COL_CLOSE,
        "Volume": COL_VOLUME,
    }
    normalized = normalized.rename(columns=column_mapping)

    # Convert date column to YYYY-MM-DD string
    normalized[COL_DATE] = pd.to_datetime(normalized[COL_DATE]).dt.strftime("%Y-%m-%d")

    # Add metadata attributes
    normalized[COL_SYMBOL] = symbol
    normalized["ingestion_timestamp"] = datetime.now(timezone.utc).isoformat()
    normalized[COL_SOURCE] = "yfinance"

    # Select and validate canonical columns
    return validate_market_data_schema(normalized)


def save_bronze_json(
    df: pd.DataFrame,
    base_dir: Optional[Path] = None,
    batch_id: Optional[str] = None,
) -> int:
    """Partition and save canonical market records as immutable JSON batch files in Bronze layer.

    Each invocation writes a unique batch file per date partition instead of mutating
    existing raw JSON files, preserving full raw replayability and preventing overwrite loss.

    Args:
        df: Canonical market DataFrame.
        base_dir: Target Bronze storage directory (defaults to settings.BRONZE_DIR).
        batch_id: Optional unique batch identifier (generated if omitted).

    Returns:
        int: Number of JSON partition files written.
    """
    if df.empty:
        return 0

    target_base = base_dir or settings.BRONZE_DIR
    batch_token = batch_id or uuid.uuid4().hex[:8]
    records = df.to_dict(orient="records")
    saved_files = 0

    # Group records by date to write partitioned immutable JSON files
    date_groups: Dict[str, List[Dict[str, Any]]] = {}
    for record in records:
        date_str = str(record[COL_DATE])[:10]
        date_groups.setdefault(date_str, []).append(record)

    for date_str, group_records in date_groups.items():
        partition_dir = build_partition_path(target_base, date_str)
        file_path = partition_dir / f"yfinance_raw_{date_str}_{batch_token}.json"
        write_json(group_records, file_path)
        saved_files += 1

    return saved_files


def run_backfill(
    symbols: Optional[List[str]] = None,
    period: str = "5y",
    run_id: Optional[str] = None,
    bronze_dir: Optional[Path] = None,
    db_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """Execute yfinance backfill ingestion pipeline.

    Args:
        symbols: List of ticker symbols to backfill (defaults to settings.DEFAULT_SYMBOLS).
        period: Historical period string (default '5y').
        run_id: Unique pipeline execution ID.
        bronze_dir: Optional target Bronze directory.
        db_path: Optional metadata DuckDB path.

    Returns:
        Dict[str, Any]: Pipeline execution summary metrics.
    """
    target_symbols = symbols or list(settings.DEFAULT_SYMBOLS)
    pipeline_name = "yfinance_backfill"
    execution_id = run_id or f"backfill_{uuid.uuid4().hex[:8]}"
    start_time = time.time()

    logger.info(
        f"Starting yfinance backfill pipeline [run_id={execution_id}, "
        f"symbols={target_symbols}, period={period}]"
    )
    start_run(execution_id, pipeline_name, db_path=db_path)

    total_rows = 0
    symbol_metrics: Dict[str, int] = {}
    max_date_processed: Optional[datetime] = None

    try:
        for symbol in target_symbols:
            raw_df = fetch_symbol_data_with_retry(
                symbol,
                period=period,
                max_retries=settings.MAX_RETRIES,
                backoff_factor=settings.RETRY_BACKOFF_FACTOR,
            )
            canonical_df = normalize_yfinance_df(raw_df, symbol)
            save_bronze_json(
                canonical_df,
                base_dir=bronze_dir,
                batch_id=f"{execution_id}_{symbol.lower()}",
            )

            rows_count = len(canonical_df)
            total_rows += rows_count
            symbol_metrics[symbol] = rows_count

            # Track latest processed date for watermark
            latest_symbol_date = pd.to_datetime(canonical_df[COL_DATE]).max().to_pydatetime()
            if max_date_processed is None or latest_symbol_date > max_date_processed:
                max_date_processed = latest_symbol_date

            logger.info(f"Processed symbol '{symbol}': {rows_count} rows ingested.")

        duration = round(time.time() - start_time, 2)

        complete_run(
            run_id=execution_id,
            pipeline_name=pipeline_name,
            last_processed_timestamp=max_date_processed,
            rows_ingested=total_rows,
            status="SUCCESS",
            notes=f"Ingested {total_rows} records across {len(target_symbols)} symbols in {duration}s",
            db_path=db_path,
        )

        logger.info(
            f"Completed yfinance backfill pipeline [run_id={execution_id}, "
            f"total_rows={total_rows}, duration={duration}s]"
        )

        return {
            "run_id": execution_id,
            "status": "SUCCESS",
            "total_rows": total_rows,
            "symbol_metrics": symbol_metrics,
            "duration_seconds": duration,
        }

    except Exception as err:
        error_msg = f"yfinance backfill failed: {str(err)}"
        logger.error(error_msg)
        fail_run(execution_id, pipeline_name, error_msg, db_path=db_path)
        raise RuntimeError(error_msg) from err


if __name__ == "__main__":
    run_backfill()
