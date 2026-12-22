-- Staging model for market prices, selecting from Silver Parquet layer
WITH source_data AS (
    SELECT
        CAST(symbol AS VARCHAR) AS symbol,
        CAST(date AS DATE) AS date,
        CAST(open AS DOUBLE) AS open,
        CAST(high AS DOUBLE) AS high,
        CAST(low AS DOUBLE) AS low,
        CAST(close AS DOUBLE) AS close,
        CAST(volume AS BIGINT) AS volume,
        CAST(ingestion_timestamp AS TIMESTAMP) AS ingestion_timestamp,
        CAST(source AS VARCHAR) AS source
    FROM READ_PARQUET(
        '{{ env_var("SILVER_PATH", "storage/silver") }}/*/*/*/*.parquet',
        hive_partitioning = true
    )
),

deduplicated_data AS (
    SELECT
        symbol,
        date,
        open,
        high,
        low,
        close,
        volume,
        ingestion_timestamp,
        source,
        ROW_NUMBER() OVER (
            PARTITION BY symbol, date
            ORDER BY ingestion_timestamp DESC
        ) AS row_num
    FROM source_data
)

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
FROM deduplicated_data
WHERE row_num = 1
