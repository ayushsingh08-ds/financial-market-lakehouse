-- Monthly aggregated summary metrics mart
WITH daily_data AS (
    SELECT
        p.symbol,
        DATE_TRUNC('month', p.date) AS month_start,
        p.date,
        p.open,
        p.high,
        p.low,
        p.close,
        p.volume,
        r.daily_return
    FROM {{ ref('fct_daily_prices') }} p
    LEFT JOIN {{ ref('int_daily_returns') }} r
        ON p.symbol = r.symbol
       AND p.date = r.date
)

SELECT
    symbol,
    month_start,
    MIN(date) AS min_trading_date,
    MAX(date) AS max_trading_date,
    MAX(high) AS monthly_high,
    MIN(low) AS monthly_low,
    AVG(close) AS avg_closing_price,
    AVG(daily_return) AS avg_daily_return,
    SUM(volume) AS total_monthly_volume,
    COUNT(DISTINCT date) AS trading_days_count
FROM daily_data
GROUP BY symbol, month_start
