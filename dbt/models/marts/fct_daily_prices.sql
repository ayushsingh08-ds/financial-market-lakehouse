-- Incremental fact model for cleaned daily OHLCV prices (5-day lookback handles restatements)
{{
    config(
        materialized='incremental',
        unique_key=['symbol', 'date']
    )
}}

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
{% if is_incremental() %}
    WHERE
        date >= (
            SELECT COALESCE(MAX(date), DATE '1900-01-01') - INTERVAL '5 days'
            FROM {{ this }}
        )
{% endif %}
