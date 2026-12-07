{{
    config(
        materialized='incremental'
        , incremental_strategy='insert_overwrite'
        , partition_by={'field': 'order_date_local', 'data_type': 'date', 'granularity': 'day'}
        , cluster_by=['store_key', 'product_key']
        , on_schema_change='fail'
        , labels={'personal_data': 'pseudonymized'}
    )
}}

-- One row per order line of an order (decision log [3.2] Q1, 3.2d). Orders come from
-- int_glamira__orders, so the rule "one order" is not repeated here.
-- Incremental (3.2d D7, E1-E3): each run rebuilds whole days of the shop's local date,
-- from the latest day already built minus var('fact_lookback_days'), and replaces those
-- partitions (insert_overwrite). Rows of older days are not touched: after a change of
-- rule, threshold, FX seed or key macro, rebuild with --full-refresh.
WITH orders AS (
    SELECT
        *
    FROM {{ ref('int_glamira__orders') }}
    {% if is_incremental() %}
    -- _dbt_max_partition: latest order_date_local in this table, set by dbt before the run.
    WHERE order_date_local >= DATE_SUB(_dbt_max_partition, INTERVAL {{ var('fact_lookback_days') }} DAY)
    {% endif %}
)

, lines AS (
    SELECT
        o.order_id
        ,l.line_number
        ,o.order_date_key
        ,o.store_key
        ,o.customer_key
        ,l.product_id
        ,o.location_key
        ,o.device_key
        ,o.order_date_local
        ,o.order_time_utc
        ,o.order_time_local
        ,o.order_hour_local
        ,o.customer_order_number
        ,l.order_qty
        ,l.unit_price
        ,l.is_price_parsed
    FROM orders AS o
    INNER JOIN {{ ref('stg_glamira__order_lines') }} AS l
        ON l.event_id = o.event_id
)

, priced AS (
    SELECT
        li.*
        ,p.product_key
        ,s.currency_code
        ,f.units_per_eur
        -- D2: price is taken as the unit price (89 of 127 comparable lines agree).
        ,li.unit_price * li.order_qty AS line_amount
    FROM lines AS li
    LEFT JOIN {{ ref('dim_product') }} AS p
        ON p.product_id = li.product_id
    LEFT JOIN {{ ref('dim_store') }} AS s
        ON s.store_key = li.store_key
    -- D5a: the rate of the month of the shop's local date.
    LEFT JOIN {{ ref('fx_rates_monthly') }} AS f
        ON f.currency_code = s.currency_code
        AND f.rate_month = DATE_TRUNC(li.order_date_local, MONTH)
)

SELECT
    {{ dim_key(['order_id', 'line_number']) }} AS sales_order_line_key
    ,order_id
    ,line_number
    ,order_date_key
    ,store_key
    ,customer_key
    ,COALESCE(product_key, {{ unknown_key() }}) AS product_key
    ,location_key
    ,device_key
    ,order_date_local
    ,order_time_utc
    ,order_time_local
    ,order_hour_local
    ,order_qty
    ,ROUND(unit_price, 2) AS unit_price
    ,ROUND(line_amount, 2) AS sales_amount
    ,currency_code
    -- D5b: NULL when the currency has no rate; has_fx_rate tells why.
    ,ROUND(line_amount / units_per_eur, 2) AS sales_amount_eur
    ,units_per_eur IS NOT NULL AS has_fx_rate
    -- First order of the customer in the data (from 2020-04-01: left-censored).
    ,customer_order_number = 1 AS is_first_order
    -- D3: kept and flagged; the mart and dashboards leave these lines out by default.
    ,order_qty > {{ var('qty_outlier_threshold') }} AS is_qty_outlier
    ,is_price_parsed
FROM priced
