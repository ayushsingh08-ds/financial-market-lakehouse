-- Fact model: latest single-row snapshot per ticker symbol for API and widget consumption
WITH prices AS (
    SELECT
        symbol,
        date,
        open AS open_price,
        high AS high_price,
        low AS low_price,
        close AS close_price,
        volume,
        MAX(high) OVER (
            PARTITION BY symbol
            ORDER BY date ASC
            ROWS BETWEEN 251 PRECEDING AND CURRENT ROW
        ) AS fifty_two_week_high,
        MIN(low) OVER (
            PARTITION BY symbol
            ORDER BY date ASC
            ROWS BETWEEN 251 PRECEDING AND CURRENT ROW
        ) AS fifty_two_week_low
    FROM {{ ref('stg_prices') }}
),

daily_returns AS (
    SELECT
        symbol,
        date,
        ROUND(daily_return * 100.0, 2) AS daily_return_pct
    FROM {{ ref('int_daily_returns') }}
),

moving_averages AS (
    SELECT
        symbol,
        date,
        ma_7d,
        ma_20d,
        ma_50d,
        LAG(ma_7d, 1) OVER (PARTITION BY symbol ORDER BY date) AS prev_ma_7d,
        LAG(ma_20d, 1) OVER (PARTITION BY symbol ORDER BY date) AS prev_ma_20d
    FROM {{ ref('int_moving_averages') }}
),

volatility AS (
    SELECT
        symbol,
        date,
        volatility_20d
    FROM {{ ref('int_rolling_volatility') }}
),

joined_metrics AS (
    SELECT
        p.symbol,
        p.date,
        p.close_price,
        p.open_price,
        p.high_price,
        p.low_price,
        p.volume,
        r.daily_return_pct,
        m.ma_7d,
        m.ma_20d,
        m.ma_50d,
        v.volatility_20d,
        p.fifty_two_week_high,
        p.fifty_two_week_low,
        CASE
            WHEN m.prev_ma_7d <= m.prev_ma_20d AND m.ma_7d > m.ma_20d THEN 'GOLDEN_CROSS_BULLISH'
            WHEN m.prev_ma_7d >= m.prev_ma_20d AND m.ma_7d < m.ma_20d THEN 'DEATH_CROSS_BEARISH'
            ELSE 'NEUTRAL'
        END AS signal
    FROM prices AS p
    LEFT JOIN daily_returns AS r
        ON
            p.symbol = r.symbol
            AND p.date = r.date
    LEFT JOIN moving_averages AS m
        ON
            p.symbol = m.symbol
            AND p.date = m.date
    LEFT JOIN volatility AS v
        ON
            p.symbol = v.symbol
            AND p.date = v.date
),

latest_records AS (
    SELECT
        symbol,
        date,
        close_price,
        open_price,
        high_price,
        low_price,
        volume,
        daily_return_pct,
        ma_7d,
        ma_20d,
        ma_50d,
        volatility_20d,
        signal,
        fifty_two_week_high,
        fifty_two_week_low,
        ROW_NUMBER() OVER (
            PARTITION BY symbol
            ORDER BY date DESC
        ) AS row_num
    FROM joined_metrics
)

SELECT
    symbol,
    date,
    close_price,
    open_price,
    high_price,
    low_price,
    volume,
    daily_return_pct,
    ma_7d,
    ma_20d,
    ma_50d,
    volatility_20d,
    signal,
    fifty_two_week_high,
    fifty_two_week_low
FROM latest_records
WHERE row_num = 1
