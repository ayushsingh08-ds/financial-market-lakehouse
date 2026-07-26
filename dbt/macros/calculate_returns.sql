{% macro calculate_returns(price_column, partition_by='symbol', order_by='date') %}
    -- Calculates percentage daily return: (current_price - previous_price) / previous_price
    (
        {{ price_column }} - LAG({{ price_column }}, 1) OVER (
            PARTITION BY {{ partition_by }}
            ORDER BY {{ order_by }}
        )
    ) / NULLIF(
        LAG({{ price_column }}, 1) OVER (
            PARTITION BY {{ partition_by }}
            ORDER BY {{ order_by }}
        ), 0
    )
{% endmacro %}
