-- Intermediate model calculating daily price returns using calculate_returns macro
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
    {{ calculate_returns('close', partition_by='symbol', order_by='date') }} AS daily_return
FROM prices
