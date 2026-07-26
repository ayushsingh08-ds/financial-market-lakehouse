-- Custom dbt test: Fails if any market record has a date in the future
SELECT
    symbol,
    date
FROM {{ ref('stg_prices') }}
WHERE date > CURRENT_DATE
