-- Fact model for moving averages and 20-day rolling volatility
WITH ma AS (
    SELECT
        symbol,
        date,
        close,
        ma_7d,
        ma_20d,
        ma_50d
    FROM {{ ref('int_moving_averages') }}
),

volatility AS (
    SELECT
        symbol,
        date,
        volatility_20d
    FROM {{ ref('int_rolling_volatility') }}
)

SELECT
    m.symbol,
    m.date,
    m.close,
    m.ma_7d,
    m.ma_20d,
    m.ma_50d,
    v.volatility_20d
FROM ma AS m
LEFT JOIN volatility AS v
    ON
        m.symbol = v.symbol
        AND m.date = v.date
