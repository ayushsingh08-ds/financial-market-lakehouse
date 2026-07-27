"""Data Query Service Layer for REST API.

Enforces STRICT PostgreSQL mode. Connects directly to hosted PostgreSQL
(Supabase / Neon / Render / Local Postgres). Raises explicit HTTP database
connection errors if PostgreSQL is unreachable or disconnected.
"""

import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi import HTTPException, status

from src.common.config import settings
from src.common.logger import get_logger

logger = get_logger(__name__)


def load_env_file():
    """Safely load variables from local .env file if present."""
    env_file = Path(".env")
    if env_file.exists():
        with open(env_file, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    k = k.strip()
                    v = v.strip().strip("'\"")
                    if k and not os.getenv(k):
                        os.environ[k] = v


def get_postgres_connection():
    """Establish connection to PostgreSQL database.

    Raises:
        HTTPException 503: If connection fails or POSTGRES_URL is missing.
    """
    load_env_file()
    postgres_url = os.getenv("POSTGRES_URL") or settings.POSTGRES_URL
    if not postgres_url:
        logger.error("POSTGRES_URL environment variable is not set.")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database Connection Error: POSTGRES_URL environment variable is not configured.",
        )

    try:
        conn = psycopg2.connect(postgres_url, connect_timeout=5)
        return conn
    except Exception as err:
        error_msg = f"Database Connection Error: Unable to connect to PostgreSQL. {str(err)}"
        logger.error(error_msg)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=error_msg,
        ) from err


def fetch_all_snapshots(
    limit: int = 50,
    offset: int = 0,
    search: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], int, str]:
    """Fetch paginated stock snapshot records strictly from PostgreSQL.

    Returns:
        Tuple[List[Dict[str, Any]], int, str]: (records, total_count, backend_name)
    """
    conn = get_postgres_connection()
    schema = os.getenv("POSTGRES_SCHEMA", settings.POSTGRES_SCHEMA) or "public"

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            where_clause = ""
            params: List[Any] = []
            if search:
                where_clause = "WHERE symbol ILIKE %s"
                params.append(f"%{search.strip().upper()}%")

            cur.execute(f"SELECT COUNT(*) AS cnt FROM {schema}.fct_stock_snapshot {where_clause};", params)
            total = cur.fetchone()["cnt"]

            cur.execute(
                f"SELECT * FROM {schema}.fct_stock_snapshot {where_clause} ORDER BY symbol LIMIT %s OFFSET %s;",
                params + [limit, offset],
            )
            rows = [dict(r) for r in cur.fetchall()]
            return rows, total, "postgres"
    finally:
        conn.close()


def fetch_snapshot_by_symbol(symbol: str) -> Tuple[Optional[Dict[str, Any]], str]:
    """Fetch snapshot record for a single ticker symbol strictly from PostgreSQL.

    Args:
        symbol: Ticker symbol string.

    Returns:
        Tuple[Optional[Dict[str, Any]], str]: (record_dict_or_none, backend_name)
    """
    normalized_symbol = symbol.strip().upper()
    conn = get_postgres_connection()
    schema = os.getenv("POSTGRES_SCHEMA", settings.POSTGRES_SCHEMA) or "public"

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                f"SELECT * FROM {schema}.fct_stock_snapshot WHERE symbol = %s;",
                [normalized_symbol],
            )
            row = cur.fetchone()
            return dict(row) if row else None, "postgres"
    finally:
        conn.close()


def fetch_signals(
    signal_type: Optional[str] = None,
    limit: int = 20,
) -> Tuple[List[Dict[str, Any]], int, str]:
    """Fetch technical crossover signal records strictly from PostgreSQL.

    Returns:
        Tuple[List[Dict[str, Any]], int, str]: (signal_records, total_count, backend_name)
    """
    conn = get_postgres_connection()
    schema = os.getenv("POSTGRES_SCHEMA", settings.POSTGRES_SCHEMA) or "public"

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            where_clause = "WHERE signal != 'NEUTRAL'"
            params: List[Any] = []
            if signal_type:
                where_clause = "WHERE signal = %s"
                params.append(signal_type.strip().upper())

            cur.execute(f"SELECT COUNT(*) AS cnt FROM {schema}.fct_stock_snapshot {where_clause};", params)
            total = cur.fetchone()["cnt"]

            cur.execute(
                f"SELECT symbol, date, close_price, ma_7d, ma_20d, signal FROM {schema}.fct_stock_snapshot {where_clause} ORDER BY symbol LIMIT %s;",
                params + [limit],
            )
            rows = [dict(r) for r in cur.fetchall()]
            return rows, total, "postgres"
    finally:
        conn.close()
