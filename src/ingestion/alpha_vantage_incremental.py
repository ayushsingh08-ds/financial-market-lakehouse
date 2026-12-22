"""Alpha Vantage incremental market data ingestion module.

Queries Alpha Vantage TIME_SERIES_DAILY endpoint for daily market records,
filters records newer than the DuckDB high-watermark timestamp, normalizes attributes
to canonical market schema, partitions raw JSON into Bronze layer storage, and updates audit state.

Includes automatic yfinance fallback when Alpha Vantage API key is missing or rate-limited.
"""

import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
import pandas as pd
import requests
import yfinance as yf

from src.common.config import settings
from src.common.logger import get_logger
from src.common.schemas import (
    CANONICAL_COLUMNS,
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
from src.ingestion.metadata import (
    complete_run,
    fail_run,
    get_last_processed,
    start_run,
)

logger = get_logger(__name__)

INCREMENTAL_SYMBOLS: List[str] = list(settings.DEFAULT_SYMBOLS)
ALPHA_VANTAGE_BASE_URL: str = "https://www.alphavantage.co/query"


class AlphaVantageRateLimitError(RuntimeError):
    """Raised when Alpha Vantage returns a rate-limit or daily quota notice."""


def fetch_alpha_vantage_daily(
    symbol: str,
    api_key: str,
    max_retries: int = 3,
    backoff_factor: float = 2.0,
) -> Dict[str, Any]:
    """Fetch daily time series data from Alpha Vantage API with fail-fast rate-limit handling.

    Args:
        symbol: Ticker symbol (e.g. 'AAPL').
        api_key: Alpha Vantage API key string.
        max_retries: Maximum retry attempts for transient network errors.
        backoff_factor: Multiplicative factor for retry delays.

    Returns:
        Dict[str, Any]: Raw JSON response payload from Alpha Vantage.

    Raises:
        AlphaVantageRateLimitError: Immediately when API returns a quota/rate-limit notice.
        ValueError: If API key is missing or response contains API errors.
        RuntimeError: If network requests fail after all retries.
    """
    if not api_key:
        raise ValueError("ALPHA_VANTAGE_API_KEY environment variable is not set.")

    params = {
        "function": "TIME_SERIES_DAILY",
        "symbol": symbol,
        "apikey": api_key,
        "outputsize": "compact",  # Returns latest 100 data points
    }

    for attempt in range(1, max_retries + 1):
        start_time = time.time()
        try:
            logger.info(f"Fetching Alpha Vantage data for '{symbol}' (attempt {attempt}/{max_retries})...")
            response = requests.get(ALPHA_VANTAGE_BASE_URL, params=params, timeout=10)
            latency = round(time.time() - start_time, 3)

            response.raise_for_status()
            data = response.json()

            # Fail fast on quota/rate-limit notices so the caller can trip the circuit breaker
            # and switch to yfinance fallback instead of breaching CI step timeouts.
            if "Information" in data:
                info_msg = data["Information"]
                logger.warning(f"Alpha Vantage Information notice for '{symbol}': {info_msg}")
                raise AlphaVantageRateLimitError(
                    f"Alpha Vantage quota/rate notice for '{symbol}': {info_msg}"
                )

            if "Note" in data:
                note_msg = data["Note"]
                logger.warning(f"Alpha Vantage rate limit note for '{symbol}': {note_msg}")
                raise AlphaVantageRateLimitError(
                    f"Alpha Vantage rate limit exceeded for '{symbol}': {note_msg}"
                )

            if "Error Message" in data:
                raise ValueError(f"Alpha Vantage API error for '{symbol}': {data['Error Message']}")

            if "Time Series (Daily)" not in data:
                raise ValueError(f"Unexpected Alpha Vantage payload structure for '{symbol}': {list(data.keys())}")

            logger.info(f"Successfully fetched Alpha Vantage payload for '{symbol}' [latency={latency}s].")
            return data

        except requests.RequestException as err:
            latency = round(time.time() - start_time, 3)
            logger.warning(
                f"Attempt {attempt}/{max_retries} failed for '{symbol}' [latency={latency}s]: {str(err)}"
            )
            if attempt == max_retries:
                raise RuntimeError(f"Exhausted retries for '{symbol}' API request: {str(err)}") from err
            time.sleep(backoff_factor ** attempt)

    raise RuntimeError(f"Failed to fetch Alpha Vantage data for '{symbol}' after {max_retries} retries.")


def fetch_yfinance_fallback_df(symbol: str, last_processed: Optional[datetime] = None) -> pd.DataFrame:
    """Fallback fetcher using yfinance to retrieve real daily market data when Alpha Vantage is unavailable."""
    logger.info(f"[{symbol}] Fetching real market data via yfinance fallback...")
    session = requests.Session()
    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        )
    })

    ticker = yf.Ticker(symbol, session=session)
    df = ticker.history(period="1mo")

    if df.empty:
        logger.warning(f"[{symbol}] yfinance fallback returned no data.")
        return pd.DataFrame()

    df = df.reset_index()
    ingestion_ts = datetime.now(timezone.utc).isoformat()

    rows = []
    for _, row in df.iterrows():
        date_str = pd.to_datetime(row["Date"]).strftime("%Y-%m-%d")
        record_date = pd.to_datetime(date_str)
        if last_processed and record_date <= last_processed:
            continue

        rows.append(
            {
                COL_SYMBOL: symbol,
                COL_DATE: date_str,
                COL_OPEN: float(row.get("Open", 0.0)),
                COL_HIGH: float(row.get("High", 0.0)),
                COL_LOW: float(row.get("Low", 0.0)),
                COL_CLOSE: float(row.get("Close", 0.0)),
                COL_VOLUME: int(row.get("Volume", 0)),
                "ingestion_timestamp": ingestion_ts,
                COL_SOURCE: "yfinance_fallback",
            }
        )

    if not rows:
        return pd.DataFrame()

    res_df = pd.DataFrame(rows)
    return validate_market_data_schema(res_df)


def parse_and_filter_daily_payload(
    payload: Dict[str, Any],
    symbol: str,
    last_processed: Optional[datetime] = None,
) -> pd.DataFrame:
    """Parse Alpha Vantage raw JSON payload and filter records newer than last_processed.

    Args:
        payload: Raw JSON response dict.
        symbol: Ticker symbol.
        last_processed: Optional high-watermark timestamp cutoff.

    Returns:
        pd.DataFrame: Normalized DataFrame containing records newer than last_processed.
    """
    time_series = payload.get("Time Series (Daily)", {})
    if not time_series:
        logger.info(f"No daily records found in payload for symbol '{symbol}'.")
        return pd.DataFrame(columns=CANONICAL_COLUMNS)

    rows: List[Dict[str, Any]] = []
    ingestion_ts = datetime.now(timezone.utc).isoformat()

    for date_str, metrics in time_series.items():
        record_date = pd.to_datetime(date_str)

        # Apply high-watermark filter if last_processed timestamp exists
        if last_processed and record_date <= last_processed:
            continue

        rows.append(
            {
                COL_SYMBOL: symbol,
                COL_DATE: date_str,
                COL_OPEN: float(metrics.get("1. open", 0.0)),
                COL_HIGH: float(metrics.get("2. high", 0.0)),
                COL_LOW: float(metrics.get("3. low", 0.0)),
                COL_CLOSE: float(metrics.get("4. close", 0.0)),
                COL_VOLUME: int(metrics.get("5. volume", 0)),
                "ingestion_timestamp": ingestion_ts,
                COL_SOURCE: "alpha_vantage",
            }
        )

    if not rows:
        logger.info(f"No new records found for symbol '{symbol}' after watermark date {last_processed}.")
        return pd.DataFrame(columns=CANONICAL_COLUMNS)

    df = pd.DataFrame(rows)
    return validate_market_data_schema(df)


def save_bronze_json(
    df: pd.DataFrame,
    base_dir: Optional[Path] = None,
    batch_id: Optional[str] = None,
) -> int:
    """Partition raw canonical records as immutable JSON batch files under Bronze layer.

    Each invocation writes a unique batch file per date partition instead of mutating
    existing raw JSON files, preserving replayability and eliminating overwrite risk.

    Args:
        df: Canonical market DataFrame.
        base_dir: Target Bronze directory path.
        batch_id: Optional unique batch identifier (generated if omitted).

    Returns:
        int: Total saved partition files count.
    """
    if df.empty:
        return 0

    target_base = base_dir or settings.BRONZE_DIR
    batch_token = batch_id or uuid.uuid4().hex[:8]
    records = df.to_dict(orient="records")
    saved_files = 0

    date_groups: Dict[str, List[Dict[str, Any]]] = {}
    for record in records:
        date_str = str(record[COL_DATE])[:10]
        date_groups.setdefault(date_str, []).append(record)

    for date_str, group_records in date_groups.items():
        partition_dir = build_partition_path(target_base, date_str)
        file_path = partition_dir / f"alpha_vantage_raw_{date_str}_{batch_token}.json"
        write_json(group_records, file_path)
        saved_files += 1

    return saved_files


def run_incremental(
    symbols: Optional[List[str]] = None,
    api_key: Optional[str] = None,
    run_id: Optional[str] = None,
    bronze_dir: Optional[Path] = None,
    db_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """Execute incremental Alpha Vantage market data ingestion pipeline.

    Uses a per-run circuit breaker: if Alpha Vantage returns a rate-limit or daily
    quota notice, remaining symbols immediately fall back to yfinance without
    sleeping on repeated doomed API calls.

    Args:
        symbols: Ticker symbols list (defaults to settings.DEFAULT_SYMBOLS).
        api_key: Alpha Vantage API key (defaults to settings.ALPHA_VANTAGE_API_KEY).
        run_id: Unique execution identifier.
        bronze_dir: Optional target Bronze directory.
        db_path: Optional metadata DuckDB database path.

    Returns:
        Dict[str, Any]: Pipeline execution summary metrics.
    """
    target_symbols = symbols or list(settings.DEFAULT_SYMBOLS)
    key = api_key if api_key is not None else settings.ALPHA_VANTAGE_API_KEY
    pacing_seconds = settings.ALPHA_VANTAGE_PACING_SECONDS
    pipeline_name = "alpha_vantage_incremental"
    execution_id = run_id or f"inc_{uuid.uuid4().hex[:8]}"
    start_time = time.time()

    logger.info(
        f"Starting Alpha Vantage incremental ingestion [run_id={execution_id}, "
        f"symbols={target_symbols}]"
    )

    # 1. Fetch high-watermark timestamp from DuckDB metadata store
    last_processed = get_last_processed(pipeline_name, db_path=db_path)
    logger.info(f"High-watermark timestamp for '{pipeline_name}': {last_processed}")

    start_run(execution_id, pipeline_name, db_path=db_path)

    total_rows = 0
    symbol_metrics: Dict[str, int] = {}
    max_date_processed: Optional[datetime] = last_processed
    av_quota_exhausted = False
    av_calls_made = 0

    try:
        for symbol in target_symbols:
            df_new = pd.DataFrame()

            # Attempt Alpha Vantage ingestion only if API key is set and circuit breaker is closed
            if key and not av_quota_exhausted:
                if av_calls_made > 0 and pacing_seconds > 0:
                    logger.info(
                        f"Pacing Alpha Vantage requests (sleeping {pacing_seconds}s for rate limit)..."
                    )
                    time.sleep(pacing_seconds)
                av_calls_made += 1
                try:
                    raw_payload = fetch_alpha_vantage_daily(
                        symbol=symbol,
                        api_key=key,
                        max_retries=settings.MAX_RETRIES,
                        backoff_factor=settings.RETRY_BACKOFF_FACTOR,
                    )
                    df_new = parse_and_filter_daily_payload(
                        raw_payload, symbol, last_processed=last_processed
                    )
                except AlphaVantageRateLimitError as rl_err:
                    av_quota_exhausted = True
                    logger.warning(
                        f"Alpha Vantage circuit breaker tripped on '{symbol}': {rl_err}. "
                        "Using yfinance fallback for this and remaining symbols."
                    )
                    df_new = fetch_yfinance_fallback_df(symbol, last_processed=last_processed)
                except Exception as av_err:
                    logger.warning(
                        f"Alpha Vantage ingestion failed for '{symbol}': {av_err}. "
                        "Switching to yfinance fallback for real market data..."
                    )
                    df_new = fetch_yfinance_fallback_df(symbol, last_processed=last_processed)
            else:
                reason = (
                    "circuit breaker open" if av_quota_exhausted else "ALPHA_VANTAGE_API_KEY not configured"
                )
                logger.info(f"[{symbol}] Skipping Alpha Vantage ({reason}); using yfinance fallback.")
                df_new = fetch_yfinance_fallback_df(symbol, last_processed=last_processed)

            if not df_new.empty:
                save_bronze_json(
                    df_new,
                    base_dir=bronze_dir,
                    batch_id=f"{execution_id}_{symbol.lower()}",
                )
                rows_count = len(df_new)
                total_rows += rows_count
                symbol_metrics[symbol] = rows_count

                latest_date = pd.to_datetime(df_new[COL_DATE]).max().to_pydatetime()
                if max_date_processed is None or latest_date > max_date_processed:
                    max_date_processed = latest_date
            else:
                symbol_metrics[symbol] = 0

            logger.info(f"Ingested {symbol_metrics[symbol]} incremental records for '{symbol}'.")

        duration = round(time.time() - start_time, 2)

        # 2. Update audit state and watermark in metadata database (watermark unchanged if None)
        complete_run(
            run_id=execution_id,
            pipeline_name=pipeline_name,
            last_processed_timestamp=max_date_processed,
            rows_ingested=total_rows,
            status="SUCCESS",
            notes=f"Ingested {total_rows} new records across {len(target_symbols)} symbols in {duration}s",
            db_path=db_path,
        )

        logger.info(
            f"Completed Alpha Vantage incremental ingestion [run_id={execution_id}, "
            f"total_rows={total_rows}, duration={duration}s]"
        )

        return {
            "run_id": execution_id,
            "status": "SUCCESS",
            "total_rows": total_rows,
            "symbol_metrics": symbol_metrics,
            "duration_seconds": duration,
            "av_circuit_breaker_tripped": av_quota_exhausted,
        }

    except Exception as err:
        error_msg = f"Incremental market ingestion failed: {str(err)}"
        logger.error(error_msg)
        fail_run(execution_id, pipeline_name, error_msg, db_path=db_path)
        raise RuntimeError(error_msg) from err


if __name__ == "__main__":
    run_incremental()
