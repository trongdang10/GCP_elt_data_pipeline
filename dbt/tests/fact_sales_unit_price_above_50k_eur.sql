{{ config(severity='warn') }}

-- Unit prices above 50,000 EUR (decision log [3.2] 3.2d D4): not flagged, since expensive
-- diamond rings exist, but listed for review. Median about 333 EUR, p99 about 2,269 EUR
-- when written.
SELECT
    sales_order_line_key
    ,currency_code
FROM {{ ref('fact_sales_order') }}
WHERE sales_amount_eur / order_qty > 50000
