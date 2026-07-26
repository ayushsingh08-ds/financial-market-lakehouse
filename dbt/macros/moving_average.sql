{% macro moving_average(price_column, window_size, partition_by='symbol', order_by='date') %}
    -- Calculates simple moving average over N preceding rows
    AVG({{ price_column }}) OVER (
        PARTITION BY {{ partition_by }}
        ORDER BY {{ order_by }}
        ROWS BETWEEN {{ window_size - 1 }} PRECEDING AND CURRENT ROW
    )
{% endmacro %}
