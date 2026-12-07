-- Reconciliation: int_glamira__orders has exactly one row per distinct order_id of the
-- production checkout_success events in staging (25,721 when written).
WITH staging_orders AS (
    SELECT
        COUNT(DISTINCT order_id) AS order_count
    FROM {{ ref('stg_glamira__checkout_success') }}
    WHERE host_class = 'production'
)

, model_orders AS (
    SELECT
        COUNT(*) AS order_count
    FROM {{ ref('int_glamira__orders') }}
)

SELECT
    s.order_count AS staging_order_count
    ,m.order_count AS model_order_count
FROM staging_orders AS s
CROSS JOIN model_orders AS m
WHERE s.order_count <> m.order_count
