"""Gold Stage Data Analytics Explorer & Exporter.

Executes quantitative analytical queries against Gold data marts in DuckDB
(metadata/pipeline.duckdb), displays summary reports, and optionally exports
results to CSV for business reporting.
"""

import sys
from pathlib import Path
import duckdb
import pandas as pd

DB_PATH = Path("metadata/pipeline.duckdb")
OUTPUT_DIR = Path("analytics/reports")


def get_connection():
    if not DB_PATH.exists():
        print(f"❌ Error: DuckDB database file not found at {DB_PATH}.")
        print("Please run 'dbt run --project-dir ./dbt --profiles-dir ./dbt' first.")
        sys.exit(1)
    return duckdb.connect(str(DB_PATH), read_only=True)


def report_summary_statistics(conn):
    print("\n" + "=" * 70)
    print("📈 1. baseline trading statistics by symbol".upper())
    print("=" * 70)
    query = """
    SELECT
        symbol,
        ROUND(AVG(close), 2) AS avg_close,
        ROUND(MIN(close), 2) AS min_close,
        ROUND(MAX(close), 2) AS max_close,
        SUM(volume) AS total_volume,
        COUNT(DISTINCT date) AS trading_days
    FROM main.fct_daily_prices
    GROUP BY symbol
    ORDER BY total_volume DESC;
    """
    df = conn.execute(query).df()
    print(df.to_string(index=False))
    return df


def report_volatility_rankings(conn):
    print("\n" + "=" * 70)
    print("⚡ 2. 20-DAY ROLLING VOLATILITY RANKING".upper())
    print("=" * 70)
    query = """
    SELECT
        symbol,
        DENSE_RANK() OVER (ORDER BY AVG(volatility_20d) DESC) AS volatility_rank,
        ROUND(AVG(volatility_20d), 4) AS avg_volatility_20d,
        ROUND(MAX(volatility_20d), 4) AS max_volatility_20d
    FROM main.fct_moving_averages
    WHERE volatility_20d IS NOT NULL
    GROUP BY symbol
    ORDER BY volatility_rank;
    """
    df = conn.execute(query).df()
    print(df.to_string(index=False))
    return df


def report_trading_signals(conn):
    print("\n" + "=" * 70)
    print("🔔 3. MOVING AVERAGE CROSSOVER SIGNALS (GOLDEN & DEATH CROSS)".upper())
    print("=" * 70)
    query = """
    WITH ma_signals AS (
        SELECT
            symbol,
            date,
            close,
            ma_7d,
            ma_20d,
            LAG(ma_7d, 1) OVER (PARTITION BY symbol ORDER BY date) AS prev_ma_7d,
            LAG(ma_20d, 1) OVER (PARTITION BY symbol ORDER BY date) AS prev_ma_20d
        FROM main.fct_moving_averages
    )
    SELECT
        symbol,
        date,
        ROUND(close, 2) AS close,
        ROUND(ma_7d, 2) AS ma_7d,
        ROUND(ma_20d, 2) AS ma_20d,
        CASE
            WHEN prev_ma_7d <= prev_ma_20d AND ma_7d > ma_20d THEN 'GOLDEN_CROSS_BULLISH'
            WHEN prev_ma_7d >= prev_ma_20d AND ma_7d < ma_20d THEN 'DEATH_CROSS_BEARISH'
        END AS signal
    FROM ma_signals
    WHERE (prev_ma_7d <= prev_ma_20d AND ma_7d > ma_20d)
       OR (prev_ma_7d >= prev_ma_20d AND ma_7d < ma_20d)
    ORDER BY date DESC, symbol
    LIMIT 15;
    """
    df = conn.execute(query).df()
    if df.empty:
        print("No crossover signals triggered in the current date window.")
    else:
        print(df.to_string(index=False))
    return df


def report_correlation_matrix(conn):
    print("\n" + "=" * 70)
    print("🔗 4. PAIRWISE RETURN CORRELATION MATRIX".upper())
    print("=" * 70)
    query = """
    SELECT
        r1.symbol AS symbol_a,
        r2.symbol AS symbol_b,
        ROUND(CORR(r1.daily_return, r2.daily_return), 4) AS return_correlation
    FROM main.fct_daily_returns r1
    JOIN main.fct_daily_returns r2
        ON r1.date = r2.date
       AND r1.symbol < r2.symbol
    GROUP BY r1.symbol, r2.symbol
    ORDER BY return_correlation DESC;
    """
    df = conn.execute(query).df()
    print(df.to_string(index=False))
    return df


def report_max_drawdown(conn):
    print("\n" + "=" * 70)
    print("📉 5. MAXIMUM PEAK-TO-TROUGH DRAWDOWN PER SYMBOL".upper())
    print("=" * 70)
    query = """
    WITH peak_prices AS (
        SELECT
            symbol,
            date,
            close,
            MAX(close) OVER (
                PARTITION BY symbol
                ORDER BY date ASC
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS running_peak
        FROM main.fct_daily_prices
    )
    SELECT
        symbol,
        date,
        ROUND(close, 2) AS close,
        ROUND(running_peak, 2) AS running_peak,
        ROUND(((close - running_peak) / NULLIF(running_peak, 0)) * 100.0, 2) AS drawdown_pct
    FROM peak_prices
    ORDER BY drawdown_pct ASC
    LIMIT 10;
    """
    df = conn.execute(query).df()
    print(df.to_string(index=False))
    return df


def export_reports_to_csv(reports_dict):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    print("\n" + "=" * 70)
    print(f"📁 EXPORTING REPORTS TO {OUTPUT_DIR}/")
    print("=" * 70)
    for name, df in reports_dict.items():
        if df is not None and not df.empty:
            out_file = OUTPUT_DIR / f"{name}.csv"
            df.to_csv(out_file, index=False)
            print(f"  ✓ Exported '{name}.csv' ({len(df)} rows)")


def main():
    conn = get_connection()
    print("======================================================================")
    print("       FINANCIAL MARKET LAKEHOUSE - GOLD STAGE DATA EXPLORER")
    print("======================================================================")

    reports = {
        "baseline_statistics": report_summary_statistics(conn),
        "volatility_rankings": report_volatility_rankings(conn),
        "trading_signals": report_trading_signals(conn),
        "return_correlations": report_correlation_matrix(conn),
        "max_drawdowns": report_max_drawdown(conn),
    }

    export_reports_to_csv(reports)
    conn.close()
    print("\n✨ Gold stage data analysis complete!")


if __name__ == "__main__":
    main()
