-- Dimension model for unique market ticker symbols
WITH prices AS (
    SELECT
        symbol,
        date,
        source
    FROM {{ ref('stg_prices') }}
)

SELECT
    symbol,
    MIN(date) AS first_seen_date,
    MAX(date) AS last_seen_date,
    COUNT(DISTINCT date) AS total_trading_days,
    MAX(source) AS data_source
FROM prices
GROUP BY symbol
