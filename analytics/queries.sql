-- ==============================================================================
-- FINANCIAL MARKET LAKEHOUSE - INTERVIEW-READY DUCKDB ANALYTICAL QUERIES
-- ==============================================================================
-- Engine: DuckDB / SQLFluff compliant
-- Direct execution: duckdb metadata/pipeline.duckdb < analytics/queries.sql
-- ==============================================================================


-- ------------------------------------------------------------------------------
-- QUERY 1: Average Close Price & Total Volume by Symbol
-- ------------------------------------------------------------------------------
-- Purpose: Summarizes baseline trading statistics (average, min, max price and volume)
-- Expected Output Columns: symbol, avg_close, min_close, max_close, total_volume, trading_days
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


-- ------------------------------------------------------------------------------
-- QUERY 2: Top Daily Gainers (Latest Trading Day)
-- ------------------------------------------------------------------------------
-- Purpose: Identifies top performing stocks based on daily percentage return
-- Expected Output Columns: symbol, date, close, daily_return_pct
WITH latest_date AS (
    SELECT MAX(date) AS max_date FROM main.fct_daily_returns
)
SELECT
    r.symbol,
    r.date,
    r.close,
    ROUND(r.daily_return * 100.0, 2) AS daily_return_pct
FROM main.fct_daily_returns r
JOIN latest_date l ON r.date = l.max_date
WHERE r.daily_return IS NOT NULL
ORDER BY daily_return_pct DESC
LIMIT 5;


-- ------------------------------------------------------------------------------
-- QUERY 3: Top Daily Losers (Latest Trading Day)
-- ------------------------------------------------------------------------------
-- Purpose: Identifies worst performing stocks based on daily percentage return
-- Expected Output Columns: symbol, date, close, daily_return_pct
WITH latest_date AS (
    SELECT MAX(date) AS max_date FROM main.fct_daily_returns
)
SELECT
    r.symbol,
    r.date,
    r.close,
    ROUND(r.daily_return * 100.0, 2) AS daily_return_pct
FROM main.fct_daily_returns r
JOIN latest_date l ON r.date = l.max_date
WHERE r.daily_return IS NOT NULL
ORDER BY daily_return_pct ASC
LIMIT 5;


-- ------------------------------------------------------------------------------
-- QUERY 4: Golden Cross Moving Average Crossover Signals
-- ------------------------------------------------------------------------------
-- Purpose: Detects bullish signals where 7-day MA crosses above 20-day MA
-- Expected Output Columns: symbol, date, close, ma_7d, ma_20d, signal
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
    'GOLDEN_CROSS_BULLISH' AS signal
FROM ma_signals
WHERE prev_ma_7d <= prev_ma_20d AND ma_7d > ma_20d
ORDER BY date DESC, symbol;


-- ------------------------------------------------------------------------------
-- QUERY 5: Death Cross Moving Average Crossover Signals
-- ------------------------------------------------------------------------------
-- Purpose: Detects bearish signals where 7-day MA crosses below 20-day MA
-- Expected Output Columns: symbol, date, close, ma_7d, ma_20d, signal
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
    'DEATH_CROSS_BEARISH' AS signal
FROM ma_signals
WHERE prev_ma_7d >= prev_ma_20d AND ma_7d < ma_20d
ORDER BY date DESC, symbol;


-- ------------------------------------------------------------------------------
-- QUERY 6: Volatility Ranking by Symbol (20-Day Rolling Standard Deviation)
-- ------------------------------------------------------------------------------
-- Purpose: Ranks ticker symbols by their average 20-day rolling return volatility
-- Expected Output Columns: symbol, volatility_rank, avg_volatility_20d, max_volatility_20d
SELECT
    symbol,
    DENSE_RANK() OVER (ORDER BY AVG(volatility_20d) DESC) AS volatility_rank,
    ROUND(AVG(volatility_20d), 4) AS avg_volatility_20d,
    ROUND(MAX(volatility_20d), 4) AS max_volatility_20d
FROM main.fct_moving_averages
WHERE volatility_20d IS NOT NULL
GROUP BY symbol
ORDER BY volatility_rank;


-- ------------------------------------------------------------------------------
-- QUERY 7: Monthly Growth Rate Analysis
-- ------------------------------------------------------------------------------
-- Purpose: Calculates monthly price appreciation percentage from month-open to month-close
-- Expected Output Columns: symbol, month_start, start_price, end_price, monthly_growth_pct
WITH monthly_boundaries AS (
    SELECT
        symbol,
        DATE_TRUNC('month', date) AS month_start,
        FIRST_VALUE(close) OVER (
            PARTITION BY symbol, DATE_TRUNC('month', date)
            ORDER BY date ASC
        ) AS start_price,
        LAST_VALUE(close) OVER (
            PARTITION BY symbol, DATE_TRUNC('month', date)
            ORDER BY date ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS end_price
    FROM main.fct_daily_prices
)
SELECT DISTINCT
    symbol,
    month_start,
    ROUND(start_price, 2) AS start_price,
    ROUND(end_price, 2) AS end_price,
    ROUND(((end_price - start_price) / NULLIF(start_price, 0)) * 100.0, 2) AS monthly_growth_pct
FROM monthly_boundaries
ORDER BY month_start DESC, monthly_growth_pct DESC;


-- ------------------------------------------------------------------------------
-- QUERY 8: Maximum Peak-to-Trough Drawdown Analysis
-- ------------------------------------------------------------------------------
-- Purpose: Calculates peak-to-trough price drawdown percentage per symbol
-- Expected Output Columns: symbol, date, close, running_peak, drawdown_pct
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


-- ------------------------------------------------------------------------------
-- QUERY 9: Cumulative Return Series Calculation
-- ------------------------------------------------------------------------------
-- Purpose: Computes compounding cumulative returns starting from baseline 1.0
-- Expected Output Columns: symbol, date, close, daily_return, cumulative_return
SELECT
    symbol,
    date,
    ROUND(close, 2) AS close,
    ROUND(daily_return, 4) AS daily_return,
    ROUND(EXP(SUM(LN(1 + COALESCE(daily_return, 0))) OVER (
        PARTITION BY symbol
        ORDER BY date ASC
    )), 4) AS cumulative_return
FROM main.fct_daily_returns
ORDER BY symbol, date;


-- ------------------------------------------------------------------------------
-- QUERY 10: Relative Strength Index (RSI - 14 Period Approximation)
-- ------------------------------------------------------------------------------
-- Purpose: Estimates 14-period RSI technical momentum indicator
-- Expected Output Columns: symbol, date, close, rsi_14d
WITH gain_loss AS (
    SELECT
        symbol,
        date,
        close,
        GREATEST(close - LAG(close, 1) OVER (PARTITION BY symbol ORDER BY date), 0) AS gain,
        GREATEST(LAG(close, 1) OVER (PARTITION BY symbol ORDER BY date) - close, 0) AS loss
    FROM main.fct_daily_prices
),
avg_gain_loss AS (
    SELECT
        symbol,
        date,
        close,
        AVG(gain) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS avg_gain_14,
        AVG(loss) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS avg_loss_14
    FROM gain_loss
)
SELECT
    symbol,
    date,
    ROUND(close, 2) AS close,
    ROUND(100.0 - (100.0 / (1.0 + (avg_gain_14 / NULLIF(avg_loss_14, 0)))), 2) AS rsi_14d
FROM avg_gain_loss
WHERE avg_loss_14 IS NOT NULL
ORDER BY symbol, date DESC;


-- ------------------------------------------------------------------------------
-- QUERY 11: Volume Spike Detection (> 2x 20-Day Moving Average Volume)
-- ------------------------------------------------------------------------------
-- Purpose: Identifies trading days with unusual volume surges exceeding 200% of 20-day avg
-- Expected Output Columns: symbol, date, volume, avg_volume_20d, volume_ratio
WITH volume_ma AS (
    SELECT
        symbol,
        date,
        volume,
        AVG(volume) OVER (
            PARTITION BY symbol
            ORDER BY date ASC
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ) AS avg_volume_20d
    FROM main.fct_daily_prices
)
SELECT
    symbol,
    date,
    volume,
    ROUND(avg_volume_20d, 0) AS avg_volume_20d,
    ROUND(volume / NULLIF(avg_volume_20d, 0), 2) AS volume_ratio
FROM volume_ma
WHERE volume > 2.0 * avg_volume_20d
ORDER BY volume_ratio DESC;


-- ------------------------------------------------------------------------------
-- QUERY 12: Intraday Price Range Percentage
-- ------------------------------------------------------------------------------
-- Purpose: Measures intraday volatility via (High - Low) / Low percentage
-- Expected Output Columns: symbol, avg_intraday_range_pct, max_intraday_range_pct
SELECT
    symbol,
    ROUND(AVG(((high - low) / NULLIF(low, 0)) * 100.0), 2) AS avg_intraday_range_pct,
    ROUND(MAX(((high - low) / NULLIF(low, 0)) * 100.0), 2) AS max_intraday_range_pct
FROM main.fct_daily_prices
GROUP BY symbol
ORDER BY avg_intraday_range_pct DESC;


-- ------------------------------------------------------------------------------
-- QUERY 13: Pairwise Return Correlation Matrix
-- ------------------------------------------------------------------------------
-- Purpose: Computes linear correlation coefficient of daily returns between pairs of symbols
-- Expected Output Columns: symbol_a, symbol_b, return_correlation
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


-- ------------------------------------------------------------------------------
-- QUERY 14: Quarterly Performance Aggregates
-- ------------------------------------------------------------------------------
-- Purpose: Aggregates quarterly price bounds, total volume, and trading day counts
-- Expected Output Columns: symbol, year, quarter, quarterly_high, quarterly_low, total_volume
SELECT
    symbol,
    EXTRACT(YEAR FROM date) AS year,
    EXTRACT(QUARTER FROM date) AS quarter,
    ROUND(MAX(high), 2) AS quarterly_high,
    ROUND(MIN(low), 2) AS quarterly_low,
    ROUND(AVG(close), 2) AS quarterly_avg_close,
    SUM(volume) AS total_volume
FROM main.fct_daily_prices
GROUP BY symbol, EXTRACT(YEAR FROM date), EXTRACT(QUARTER FROM date)
ORDER BY symbol, year DESC, quarter DESC;


-- ------------------------------------------------------------------------------
-- QUERY 15: Data Lakehouse Storage Partition Overview
-- ------------------------------------------------------------------------------
-- Purpose: Audits record counts directly from Silver Parquet partition storage files
-- Expected Output Columns: year, month, total_partition_records, distinct_symbols
SELECT
    year,
    month,
    COUNT(*) AS total_partition_records,
    COUNT(DISTINCT symbol) AS distinct_symbols,
    MIN(date) AS min_date,
    MAX(date) AS max_date
FROM read_parquet('storage/silver/*/*/*/*.parquet', hive_partitioning = true)
GROUP BY year, month
ORDER BY year DESC, month DESC;
