-- Reconciliation (decision log [3.2] 3.2d D8): the fact holds every order line of the
-- orders in int_glamira__orders (34,570 when written), and per currency its amount equals
-- unit price × quantity summed from staging. Catches lines lost or multiplied by a join
-- (for instance a duplicated FX rate or product row).
WITH expected AS (
    SELECT
        s.currency_code
        ,COUNT(*) AS line_count
        ,ROUND(SUM(l.unit_price * l.order_qty), 2) AS amount
    FROM {{ ref('int_glamira__orders') }} AS o
    INNER JOIN {{ ref('stg_glamira__order_lines') }} AS l
        ON l.event_id = o.event_id
    LEFT JOIN {{ ref('dim_store') }} AS s
        ON s.store_key = o.store_key
    GROUP BY s.currency_code
)

, actual AS (
    SELECT
        currency_code
        ,COUNT(*) AS line_count
        ,SUM(sales_amount) AS amount
    FROM {{ ref('fact_sales_order') }}
    GROUP BY currency_code
)

SELECT
    COALESCE(e.currency_code, a.currency_code) AS currency_code
    ,e.line_count AS expected_lines
    ,a.line_count AS actual_lines
    ,e.amount AS expected_amount
    ,a.amount AS actual_amount
FROM expected AS e
FULL OUTER JOIN actual AS a
    ON a.currency_code = e.currency_code
-- Line amounts are rounded one by one in the fact: allow 0.01 per line.
WHERE e.line_count IS DISTINCT FROM a.line_count
    OR ABS(IFNULL(e.amount, 0) - IFNULL(a.amount, 0)) > 0.01 * IFNULL(e.line_count, 1)
