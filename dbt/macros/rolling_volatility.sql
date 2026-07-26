{% macro rolling_volatility(return_column, window_size, partition_by='symbol', order_by='date') %}
    -- Calculates rolling sample standard deviation of daily returns over N preceding rows
    STDDEV_SAMP({{ return_column }}) OVER (
        PARTITION BY {{ partition_by }}
        ORDER BY {{ order_by }}
        ROWS BETWEEN {{ window_size - 1 }} PRECEDING AND CURRENT ROW
    )
{% endmacro %}
