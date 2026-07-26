-- Intermediate model calculating 7-day, 20-day, and 50-day simple moving averages
WITH prices AS (
    SELECT
        symbol,
        date,
        close
    FROM {{ ref('stg_prices') }}
)

SELECT
    symbol,
    date,
    close,
    {{ moving_average('close', 7, partition_by='symbol', order_by='date') }} AS ma_7d,
    {{ moving_average('close', 20, partition_by='symbol', order_by='date') }} AS ma_20d,
    {{ moving_average('close', 50, partition_by='symbol', order_by='date') }} AS ma_50d
FROM prices
