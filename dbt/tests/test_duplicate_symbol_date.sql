-- Custom dbt test: Fails if duplicate (symbol, date) pairs exist in stg_prices
SELECT
    symbol,
    date,
    COUNT(*) AS record_count
FROM {{ ref('stg_prices') }}
GROUP BY symbol, date
HAVING COUNT(*) > 1
