"""Data Query Service Layer for REST API.

Supports configurable backends via API_DATA_BACKEND:
- `postgres` (default, strict): connects directly to PostgreSQL; raises HTTP 503 if unavailable.
- `duckdb`: queries local read-only DuckDB Gold mart (`metadata/pipeline.duckdb`).
- `auto`: prefers PostgreSQL when configured and reachable; falls back to DuckDB.
"""

import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import duckdb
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


def _get_backend_mode() -> str:
    load_env_file()
    mode = os.getenv("API_DATA_BACKEND", "postgres").strip().lower()
    if mode not in ("postgres", "duckdb", "auto"):
        return "postgres"
    return mode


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
        error_msg = f"Database Connection Error: Unable to connect to PostgreSQL. {err}"
        logger.error(error_msg)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=error_msg,
        ) from err


def get_duckdb_connection() -> duckdb.DuckDBPyConnection:
    """Establish read-only connection to local DuckDB Gold database."""
    duck_path = Path(os.getenv("DUCKDB_PATH", str(settings.DUCKDB_PATH)))
    if not duck_path.exists():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"DuckDB database file not found at {duck_path}.",
        )
    return duckdb.connect(str(duck_path), read_only=True)


def check_active_backend() -> str:
    """Verify database connectivity according to API_DATA_BACKEND and return active backend name."""
    mode = _get_backend_mode()
    if mode == "duckdb":
        conn = get_duckdb_connection()
        conn.close()
        return "duckdb"
    if mode == "auto":
        try:
            conn = get_postgres_connection()
            conn.close()
            return "postgres"
        except HTTPException:
            conn = get_duckdb_connection()
            conn.close()
            return "duckdb"
    conn = get_postgres_connection()
    conn.close()
    return "postgres"


def _resolve_connection() -> Tuple[str, Any]:
    """Return (backend_name, open_connection) respecting API_DATA_BACKEND."""
    mode = _get_backend_mode()
    if mode == "duckdb":
        return "duckdb", get_duckdb_connection()
    if mode == "auto":
        try:
            return "postgres", get_postgres_connection()
        except HTTPException as pg_err:
            logger.warning(f"PostgreSQL unavailable in auto mode ({pg_err.detail}); falling back to DuckDB.")
            return "duckdb", get_duckdb_connection()
    return "postgres", get_postgres_connection()


def fetch_all_snapshots(
    limit: int = 50,
    offset: int = 0,
    search: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], int, str]:
    """Fetch paginated stock snapshot records from the configured backend."""
    backend, conn = _resolve_connection()
    schema = os.getenv("POSTGRES_SCHEMA", settings.POSTGRES_SCHEMA) or "public"

    try:
        if backend == "duckdb":
            where_clause = ""
            params: List[Any] = []
            if search:
                where_clause = "WHERE UPPER(symbol) LIKE ?"
                params.append(f"%{search.strip().upper()}%")
            total = conn.execute(
                f"SELECT COUNT(*) FROM main.fct_stock_snapshot {where_clause}", params
            ).fetchone()[0]
            df = conn.execute(
                f"SELECT * FROM main.fct_stock_snapshot {where_clause} ORDER BY symbol LIMIT ? OFFSET ?",
                params + [limit, offset],
            ).df()
            return df.to_dict(orient="records"), int(total), "duckdb"

        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            where_clause = ""
            params = []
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
    """Fetch snapshot record for a single ticker symbol from the configured backend."""
    normalized_symbol = symbol.strip().upper()
    backend, conn = _resolve_connection()
    schema = os.getenv("POSTGRES_SCHEMA", settings.POSTGRES_SCHEMA) or "public"

    try:
        if backend == "duckdb":
            df = conn.execute(
                "SELECT * FROM main.fct_stock_snapshot WHERE UPPER(symbol) = ?",
                [normalized_symbol],
            ).df()
            return (df.to_dict(orient="records")[0] if not df.empty else None), "duckdb"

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
    """Fetch technical crossover signal records from the configured backend."""
    backend, conn = _resolve_connection()
    schema = os.getenv("POSTGRES_SCHEMA", settings.POSTGRES_SCHEMA) or "public"

    try:
        if backend == "duckdb":
            where_clause = "WHERE signal != 'NEUTRAL'"
            params: List[Any] = []
            if signal_type:
                where_clause = "WHERE UPPER(signal) = ?"
                params.append(signal_type.strip().upper())
            total = conn.execute(
                f"SELECT COUNT(*) FROM main.fct_stock_snapshot {where_clause}", params
            ).fetchone()[0]
            df = conn.execute(
                f"SELECT symbol, date, close_price, ma_7d, ma_20d, signal "
                f"FROM main.fct_stock_snapshot {where_clause} ORDER BY symbol LIMIT ?",
                params + [limit],
            ).df()
            return df.to_dict(orient="records"), int(total), "duckdb"

        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            where_clause = "WHERE signal != 'NEUTRAL'"
            params = []
            if signal_type:
                where_clause = "WHERE signal = %s"
                params.append(signal_type.strip().upper())

            cur.execute(f"SELECT COUNT(*) AS cnt FROM {schema}.fct_stock_snapshot {where_clause};", params)
            total = cur.fetchone()["cnt"]

            cur.execute(
                f"SELECT symbol, date, close_price, ma_7d, ma_20d, signal "
                f"FROM {schema}.fct_stock_snapshot {where_clause} ORDER BY symbol LIMIT %s;",
                params + [limit],
            )
            rows = [dict(r) for r in cur.fetchall()]
            return rows, total, "postgres"
    finally:
        conn.close()
