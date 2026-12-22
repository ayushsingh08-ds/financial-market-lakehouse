-- Intermediate model calculating rolling 20-day volatility of daily returns
WITH daily_returns AS (
    SELECT
        symbol,
        date,
        daily_return
    FROM {{ ref('int_daily_returns') }}
)

SELECT
    symbol,
    date,
    daily_return,
    {{
        rolling_volatility(
            'daily_return', 20, partition_by='symbol', order_by='date'
        )
    }} AS volatility_20d
FROM daily_returns
