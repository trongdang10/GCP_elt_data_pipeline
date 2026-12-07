-- Reconciliation (decision log [3.2] 3.2e M8): the mart holds every line of
-- fact_sales_order; its counters give the fact's orders and customers' first orders; kept
-- plus excluded units and EUR amounts equal the fact's totals.
WITH f AS (
    SELECT
        COUNT(*) AS line_count
        ,COUNT(DISTINCT order_id) AS order_count
        ,COUNT(DISTINCT IF(is_first_order, order_id, NULL)) AS new_customer_count
        ,SUM(order_qty) AS units
        ,SUM(sales_amount_eur) AS amount_eur
    FROM {{ ref('fact_sales_order') }}
)

, m AS (
    SELECT
        SUM(line_count) AS line_count
        ,SUM(order_count) AS order_count
        ,SUM(new_customer_count) AS new_customer_count
        ,SUM(units_sold) + SUM(excluded_outlier_units) AS units
        ,SUM(revenue_eur) + SUM(excluded_outlier_revenue_eur) AS amount_eur
    FROM {{ ref('mart_sales_order_line') }}
)

SELECT
    f.*
    ,m.line_count AS mart_line_count
    ,m.order_count AS mart_order_count
    ,m.new_customer_count AS mart_new_customer_count
    ,m.units AS mart_units
    ,m.amount_eur AS mart_amount_eur
FROM f
CROSS JOIN m
WHERE f.line_count <> m.line_count
    OR f.order_count <> m.order_count
    OR f.new_customer_count <> m.new_customer_count
    OR f.units <> m.units
    OR f.amount_eur <> m.amount_eur
