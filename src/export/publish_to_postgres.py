"""PostgreSQL Export Publisher Module.

Publishes compiled Gold data marts (fct_stock_snapshot, agg_monthly_summary)
from DuckDB database into a target PostgreSQL database (e.g. Supabase, Neon, Render,
or Local Docker Postgres) for low-latency widget and REST API serving.

Supports primary DuckDB 'postgres' extension ATTACH and a robust psycopg2 fallback.
"""

import argparse
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import duckdb
import psycopg2
from psycopg2.extras import execute_values

from src.common.config import settings
from src.common.logger import get_logger

logger = get_logger(__name__)

SUPPORTED_TABLES = ["fct_stock_snapshot", "agg_monthly_summary"]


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


def get_db_path(custom_path: Optional[Path] = None) -> Path:
    """Resolve target DuckDB database file path."""
    if custom_path:
        return Path(custom_path)
    env_path = os.getenv("DUCKDB_PATH")
    if env_path:
        return Path(env_path)
    return settings.DUCKDB_PATH


def preview_dry_run(
    db_path: Path,
    target_schema: str,
    target_tables: List[str],
) -> Dict[str, Any]:
    """Execute dry-run preview by reading source row counts directly from DuckDB.

    Args:
        db_path: Path to local DuckDB database file.
        target_schema: Destination schema name in PostgreSQL.
        target_tables: List of table names to export.

    Returns:
        Dict[str, Any]: Dry-run preview statistics.
    """
    logger.info(f"Executing dry-run preview for target schema '{target_schema}'...")
    conn = duckdb.connect(str(db_path), read_only=True)
    summary: Dict[str, Any] = {"status": "SUCCESS_DRY_RUN", "tables": {}}

    try:
        for table in target_tables:
            t_start = time.time()
            source_count = conn.execute(f"SELECT COUNT(*) FROM main.{table}").fetchone()[0]
            duration = round(time.time() - t_start, 3)

            logger.info(f"[{table}] Source records read from DuckDB: {source_count} (Dry-run mode)")
            summary["tables"][table] = {
                "source_rows_read": source_count,
                "rows_inserted": 0,
                "rows_updated": 0,
                "total_exported": source_count,
                "duration_seconds": duration,
            }
        return summary
    finally:
        conn.close()


def export_via_duckdb_postgres_extension(
    db_path: Path,
    postgres_url: str,
    target_schema: str,
    target_tables: List[str],
) -> Dict[str, Any]:
    """Publish Gold tables using DuckDB's native postgres extension.

    Args:
        db_path: Path to local DuckDB database file.
        postgres_url: Target PostgreSQL connection string.
        target_schema: Destination schema name in PostgreSQL.
        target_tables: List of table names to export.

    Returns:
        Dict[str, Any]: Export summary statistics.
    """
    conn = duckdb.connect(str(db_path), read_only=True)
    summary: Dict[str, Any] = {"status": "SUCCESS", "tables": {}}

    try:
        logger.info("Initializing DuckDB 'postgres' extension...")
        conn.execute("INSTALL postgres;")
        conn.execute("LOAD postgres;")

        logger.info(f"Attaching to target PostgreSQL database (schema='{target_schema}')...")
        conn.execute(f"ATTACH '{postgres_url}' AS pg (TYPE POSTGRES);")
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS pg.{target_schema};")

        for table in target_tables:
            t_start = time.time()
            source_count = conn.execute(f"SELECT COUNT(*) FROM main.{table}").fetchone()[0]

            logger.info(f"[{table}] Source records read from DuckDB: {source_count}")

            pg_table = f"pg.{target_schema}.{table}"
            pg_stg_table = f"pg.{target_schema}.stg_{table}_temp"

            logger.info(f"[{table}] Syncing records into staging table '{pg_stg_table}'...")
            conn.execute(f"DROP TABLE IF EXISTS {pg_stg_table};")
            conn.execute(f"CREATE TABLE {pg_stg_table} AS SELECT * FROM main.{table};")

            if table == "fct_stock_snapshot":
                conn.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {pg_table} (
                        symbol VARCHAR PRIMARY KEY,
                        date DATE,
                        close_price DOUBLE PRECISION,
                        open_price DOUBLE PRECISION,
                        high_price DOUBLE PRECISION,
                        low_price DOUBLE PRECISION,
                        volume BIGINT,
                        daily_return_pct DOUBLE PRECISION,
                        ma_7d DOUBLE PRECISION,
                        ma_20d DOUBLE PRECISION,
                        ma_50d DOUBLE PRECISION,
                        volatility_20d DOUBLE PRECISION,
                        signal VARCHAR,
                        fifty_two_week_high DOUBLE PRECISION,
                        fifty_two_week_low DOUBLE PRECISION
                    );
                    """
                )
                conn.execute(
                    f"""
                    INSERT INTO {pg_table} SELECT * FROM {pg_stg_table}
                    ON CONFLICT (symbol) DO UPDATE SET
                        date = EXCLUDED.date,
                        close_price = EXCLUDED.close_price,
                        open_price = EXCLUDED.open_price,
                        high_price = EXCLUDED.high_price,
                        low_price = EXCLUDED.low_price,
                        volume = EXCLUDED.volume,
                        daily_return_pct = EXCLUDED.daily_return_pct,
                        ma_7d = EXCLUDED.ma_7d,
                        ma_20d = EXCLUDED.ma_20d,
                        ma_50d = EXCLUDED.ma_50d,
                        volatility_20d = EXCLUDED.volatility_20d,
                        signal = EXCLUDED.signal,
                        fifty_two_week_high = EXCLUDED.fifty_two_week_high,
                        fifty_two_week_low = EXCLUDED.fifty_two_week_low;
                    """
                )

            elif table == "agg_monthly_summary":
                conn.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {pg_table} (
                        symbol VARCHAR,
                        month_start DATE,
                        min_trading_date DATE,
                        max_trading_date DATE,
                        monthly_high DOUBLE PRECISION,
                        monthly_low DOUBLE PRECISION,
                        avg_closing_price DOUBLE PRECISION,
                        avg_daily_return DOUBLE PRECISION,
                        total_monthly_volume BIGINT,
                        trading_days_count BIGINT,
                        PRIMARY KEY (symbol, month_start)
                    );
                    """
                )
                conn.execute(
                    f"""
                    INSERT INTO {pg_table} SELECT * FROM {pg_stg_table}
                    ON CONFLICT (symbol, month_start) DO UPDATE SET
                        min_trading_date = EXCLUDED.min_trading_date,
                        max_trading_date = EXCLUDED.max_trading_date,
                        monthly_high = EXCLUDED.monthly_high,
                        monthly_low = EXCLUDED.monthly_low,
                        avg_closing_price = EXCLUDED.avg_closing_price,
                        avg_daily_return = EXCLUDED.avg_daily_return,
                        total_monthly_volume = EXCLUDED.total_monthly_volume,
                        trading_days_count = EXCLUDED.trading_days_count;
                    """
                )

            conn.execute(f"DROP TABLE IF EXISTS {pg_stg_table};")
            duration = round(time.time() - t_start, 3)
            logger.info(f"[{table}] Successfully published {source_count} rows in {duration}s via DuckDB extension.")

            summary["tables"][table] = {
                "source_rows_read": source_count,
                "rows_inserted": source_count,
                "rows_updated": 0,
                "total_exported": source_count,
                "duration_seconds": duration,
            }

        return summary
    finally:
        conn.close()


def export_via_psycopg2_fallback(
    db_path: Path,
    postgres_url: str,
    target_schema: str,
    target_tables: List[str],
) -> Dict[str, Any]:
    """Fallback export implementation using psycopg2 driver.

    Args:
        db_path: Path to local DuckDB database file.
        postgres_url: Target PostgreSQL connection string.
        target_schema: Destination schema name in PostgreSQL.
        target_tables: List of table names to export.

    Returns:
        Dict[str, Any]: Export summary statistics.
    """
    logger.info("Falling back to psycopg2 PostgreSQL export strategy...")
    duck_conn = duckdb.connect(str(db_path), read_only=True)
    pg_conn = psycopg2.connect(postgres_url)
    summary: Dict[str, Any] = {"status": "SUCCESS", "tables": {}}

    try:
        with pg_conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {target_schema};")
            pg_conn.commit()

            for table in target_tables:
                t_start = time.time()
                df = duck_conn.execute(f"SELECT * FROM main.{table}").df()
                source_count = len(df)

                logger.info(f"[{table}] Read {source_count} source rows from DuckDB.")

                if table == "fct_stock_snapshot":
                    cur.execute(
                        f"""
                        CREATE TABLE IF NOT EXISTS {target_schema}.fct_stock_snapshot (
                            symbol VARCHAR PRIMARY KEY,
                            date DATE,
                            close_price DOUBLE PRECISION,
                            open_price DOUBLE PRECISION,
                            high_price DOUBLE PRECISION,
                            low_price DOUBLE PRECISION,
                            volume BIGINT,
                            daily_return_pct DOUBLE PRECISION,
                            ma_7d DOUBLE PRECISION,
                            ma_20d DOUBLE PRECISION,
                            ma_50d DOUBLE PRECISION,
                            volatility_20d DOUBLE PRECISION,
                            signal VARCHAR,
                            fifty_two_week_high DOUBLE PRECISION,
                            fifty_two_week_low DOUBLE PRECISION
                        );
                        """
                    )
                    upsert_query = f"""
                        INSERT INTO {target_schema}.fct_stock_snapshot (
                            symbol, date, close_price, open_price, high_price, low_price, volume,
                            daily_return_pct, ma_7d, ma_20d, ma_50d, volatility_20d, signal,
                            fifty_two_week_high, fifty_two_week_low
                        ) VALUES %s
                        ON CONFLICT (symbol) DO UPDATE SET
                            date = EXCLUDED.date,
                            close_price = EXCLUDED.close_price,
                            open_price = EXCLUDED.open_price,
                            high_price = EXCLUDED.high_price,
                            low_price = EXCLUDED.low_price,
                            volume = EXCLUDED.volume,
                            daily_return_pct = EXCLUDED.daily_return_pct,
                            ma_7d = EXCLUDED.ma_7d,
                            ma_20d = EXCLUDED.ma_20d,
                            ma_50d = EXCLUDED.ma_50d,
                            volatility_20d = EXCLUDED.volatility_20d,
                            signal = EXCLUDED.signal,
                            fifty_two_week_high = EXCLUDED.fifty_two_week_high,
                            fifty_two_week_low = EXCLUDED.fifty_two_week_low;
                    """
                    records = [tuple(x) for x in df.to_numpy()]
                    execute_values(cur, upsert_query, records)

                elif table == "agg_monthly_summary":
                    cur.execute(
                        f"""
                        CREATE TABLE IF NOT EXISTS {target_schema}.agg_monthly_summary (
                            symbol VARCHAR,
                            month_start DATE,
                            min_trading_date DATE,
                            max_trading_date DATE,
                            monthly_high DOUBLE PRECISION,
                            monthly_low DOUBLE PRECISION,
                            avg_closing_price DOUBLE PRECISION,
                            avg_daily_return DOUBLE PRECISION,
                            total_monthly_volume BIGINT,
                            trading_days_count BIGINT,
                            PRIMARY KEY (symbol, month_start)
                        );
                        """
                    )
                    upsert_query = f"""
                        INSERT INTO {target_schema}.agg_monthly_summary (
                            symbol, month_start, min_trading_date, max_trading_date,
                            monthly_high, monthly_low, avg_closing_price, avg_daily_return,
                            total_monthly_volume, trading_days_count
                        ) VALUES %s
                        ON CONFLICT (symbol, month_start) DO UPDATE SET
                            min_trading_date = EXCLUDED.min_trading_date,
                            max_trading_date = EXCLUDED.max_trading_date,
                            monthly_high = EXCLUDED.monthly_high,
                            monthly_low = EXCLUDED.monthly_low,
                            avg_closing_price = EXCLUDED.avg_closing_price,
                            avg_daily_return = EXCLUDED.avg_daily_return,
                            total_monthly_volume = EXCLUDED.total_monthly_volume,
                            trading_days_count = EXCLUDED.trading_days_count;
                    """
                    records = [tuple(x) for x in df.to_numpy()]
                    execute_values(cur, upsert_query, records)

                pg_conn.commit()
                duration = round(time.time() - t_start, 3)
                logger.info(f"[{table}] Successfully exported {source_count} rows in {duration}s via psycopg2 fallback.")

                summary["tables"][table] = {
                    "source_rows_read": source_count,
                    "rows_inserted": source_count,
                    "rows_updated": 0,
                    "total_exported": source_count,
                    "duration_seconds": duration,
                }

        return summary
    finally:
        duck_conn.close()
        pg_conn.close()


def publish_gold_marts(
    target_table: str = "all",
    schema_name: Optional[str] = None,
    dry_run: bool = False,
    db_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """Main export entrypoint for publishing Gold data marts to PostgreSQL.

    Args:
        target_table: Table name ('fct_stock_snapshot', 'agg_monthly_summary', or 'all').
        schema_name: Target PostgreSQL schema.
        dry_run: If True, previews export without writing to Postgres.
        db_path: Path to DuckDB database.

    Returns:
        Dict[str, Any]: Export summary statistics.

    Raises:
        ValueError: If unsupported table specified or database path missing.
        RuntimeError: If export fails across both primary and fallback strategies.
    """
    load_env_file()
    postgres_url = os.getenv("POSTGRES_URL") or settings.POSTGRES_URL
    target_schema = schema_name or os.getenv("POSTGRES_SCHEMA") or settings.POSTGRES_SCHEMA or "public"
    duck_db_file = get_db_path(db_path)

    if not duck_db_file.exists():
        raise FileNotFoundError(
            f"DuckDB database file not found at {duck_db_file}. "
            "Please run 'dbt run --project-dir ./dbt --profiles-dir ./dbt' first."
        )

    if target_table == "all":
        tables_to_export = SUPPORTED_TABLES
    elif target_table in SUPPORTED_TABLES:
        tables_to_export = [target_table]
    else:
        raise ValueError(
            f"Unsupported table '{target_table}'. Supported options: {SUPPORTED_TABLES} or 'all'."
        )

    if dry_run:
        return preview_dry_run(
            db_path=duck_db_file,
            target_schema=target_schema,
            target_tables=tables_to_export,
        )

    if not postgres_url:
        logger.warning(
            "POSTGRES_URL environment variable is not set. "
            "To sync Gold data to a cloud database (Supabase/Neon/Render/Local Postgres), "
            "set POSTGRES_URL in your .env file.\n"
            "Skipping PostgreSQL export (DuckDB-only mode active)."
        )
        return {"status": "SKIPPED", "reason": "POSTGRES_URL_NOT_SET", "tables": {}}

    logger.info(
        f"Starting PostgreSQL Export Pipeline [db_path={duck_db_file}, "
        f"schema={target_schema}, tables={tables_to_export}, dry_run={dry_run}]"
    )

    # Strategy 1: Try native DuckDB postgres extension
    try:
        return export_via_duckdb_postgres_extension(
            db_path=duck_db_file,
            postgres_url=postgres_url,
            target_schema=target_schema,
            target_tables=tables_to_export,
        )
    except Exception as ext_err:
        logger.warning(f"DuckDB postgres extension strategy failed: {str(ext_err)}")

    # Strategy 2: Fallback to psycopg2 implementation
    try:
        return export_via_psycopg2_fallback(
            db_path=duck_db_file,
            postgres_url=postgres_url,
            target_schema=target_schema,
            target_tables=tables_to_export,
        )
    except Exception as fallback_err:
        error_msg = f"PostgreSQL export failed across both strategies: {str(fallback_err)}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from fallback_err


def main():
    parser = argparse.ArgumentParser(description="Publish Gold marts from DuckDB to PostgreSQL.")
    parser.add_argument(
        "--table",
        type=str,
        default="all",
        choices=["all", "fct_stock_snapshot", "agg_monthly_summary"],
        help="Target table to export (default: all)",
    )
    parser.add_argument(
        "--schema",
        type=str,
        default=None,
        help="Target PostgreSQL schema name (overrides POSTGRES_SCHEMA env)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview export statistics without writing to PostgreSQL",
    )

    args = parser.parse_args()

    try:
        res = publish_gold_marts(
            target_table=args.table,
            schema_name=args.schema,
            dry_run=args.dry_run,
        )
        if res.get("status") == "SKIPPED":
            print("[INFO] PostgreSQL Export Skipped: POSTGRES_URL environment variable is not set.")
            sys.exit(0)

        is_dry = "DRY-RUN " if res.get("status") == "SUCCESS_DRY_RUN" else ""
        print("\n" + "=" * 60)
        print(f"POSTGRESQL {is_dry}EXPORT SUMMARY")
        print("=" * 60)
        for tbl, stats in res.get("tables", {}).items():
            print(
                f"  * Table: {tbl:<20} | Read: {stats['source_rows_read']:<4} | "
                f"Exported: {stats['total_exported']:<4} | Duration: {stats['duration_seconds']}s"
            )
        print("=" * 60)
        sys.exit(0)
    except Exception as err:
        print(f"\n[ERROR] Error during PostgreSQL export: {str(err)}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
