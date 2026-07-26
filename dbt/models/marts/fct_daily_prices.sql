-- Fact model for cleaned daily OHLCV prices
SELECT
    symbol,
    date,
    open,
    high,
    low,
    close,
    volume,
    ingestion_timestamp,
    source
FROM {{ ref('stg_prices') }}
