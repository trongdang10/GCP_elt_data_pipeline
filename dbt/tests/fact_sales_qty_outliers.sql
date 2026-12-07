{{ config(severity='warn') }}

-- Lines flagged is_qty_outlier stay visible (decision log [3.2] 3.2d D3): warns while any
-- exist. 15 lines when written; a higher count means new implausible quantities.
SELECT
    sales_order_line_key
    ,order_qty
FROM {{ ref('fact_sales_order') }}
WHERE is_qty_outlier
