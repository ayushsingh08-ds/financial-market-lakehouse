{% snapshot dim_symbols_snapshot %}

{{
    config(
        target_schema='snapshots',
        unique_key='symbol',
        strategy='check',
        check_cols=['data_source']
    )
}}

-- SCD Type 2 snapshot tracking historical changes to ticker symbol metadata (data_source)
SELECT
    symbol,
    first_seen_date,
    last_seen_date,
    total_trading_days,
    data_source
FROM {{ ref('dim_symbols') }}

{% endsnapshot %}
