-- Fact model for daily prices and calculated daily returns
WITH prices AS (
    SELECT
        symbol,
        date,
        close
    FROM {{ ref('stg_prices') }}
),

returns AS (
    SELECT
        symbol,
        date,
        daily_return
    FROM {{ ref('int_daily_returns') }}
)

SELECT
    p.symbol,
    p.date,
    p.close,
    r.daily_return
FROM prices AS p
INNER JOIN returns AS r
    ON
        p.symbol = r.symbol
        AND p.date = r.date
