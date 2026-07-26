-- Custom dbt test: Fails if trading volume is negative (< 0)
SELECT
    symbol,
    date,
    volume
FROM {{ ref('stg_prices') }}
WHERE volume < 0
