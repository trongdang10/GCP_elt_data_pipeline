{{ config(severity='warn') }}

-- Share of orders whose EUR amount is NULL for lack of a rate (decision log [3.2] 3.2d
-- D5b): warns above 2% (384 of 25,721 orders, 1.5%, before March 2020 was added to the seed).
WITH m AS (
    SELECT
        COUNT(DISTINCT IF(NOT has_fx_rate, order_id, NULL)) AS orders_without_rate
        ,COUNT(DISTINCT order_id) AS orders
    FROM {{ ref('fact_sales_order') }}
)

SELECT
    *
FROM m
WHERE SAFE_DIVIDE(orders_without_rate, orders) > 0.02
