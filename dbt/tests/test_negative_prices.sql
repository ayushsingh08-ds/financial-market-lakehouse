-- Custom dbt test: Fails if any OHLC price is <= 0
SELECT
    symbol,
    date,
    open,
    high,
    low,
    close
FROM {{ ref('stg_prices') }}
WHERE open <= 0
   OR high <= 0
   OR low <= 0
   OR close <= 0
