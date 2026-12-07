-- The one table Looker Studio reads (decision log [3.2] Q8, 3.2e M1-M9): one row per order
-- line of fact_sales_order, with the attributes of its dimensions, and with
--   * no identifiers: no order, customer or line id, no keys (M2); orders and new
--     customers are counted with additive counters instead;
--   * quasi-identifiers generalised (M3): region, city and device combination with fewer
--     than var('publication_min_orders') orders become 'Other'; time is kept to the hour;
--   * measures that already leave out quantity outliers (M4), with the excluded part in
--     columns of its own.
-- Rebuilt in full each run (M7): the thresholds are counted over all orders.
WITH lines AS (
    SELECT
        f.*
        ,d.year_number
        ,d.month_number
        ,d.month_name
        ,d.year_month
        ,d.iso_week_number
        ,d.iso_day_of_week
        ,d.day_name
        ,d.is_weekend
        ,s.shop_domain_name
        ,s.shop_country_code
        ,s.shop_country_name
        ,l.country_code AS customer_country_code
        ,l.country_name AS customer_country_name
        ,l.region_name
        ,l.city_name
        ,v.device_type
        ,v.os_family
        ,v.browser_family
        ,p.product_name
        ,p.product_type
        ,p.collection_name
        ,p.target_gender
        ,p.is_free_gift
        ,p.is_merchandise
        ,o.customer_type
        ,o.customer_order_number
    FROM {{ ref('fact_sales_order') }} AS f
    LEFT JOIN {{ ref('dim_date') }} AS d
        ON d.date_key = f.order_date_key
    LEFT JOIN {{ ref('dim_store') }} AS s
        ON s.store_key = f.store_key
    LEFT JOIN {{ ref('dim_location') }} AS l
        ON l.location_key = f.location_key
    LEFT JOIN {{ ref('dim_device') }} AS v
        ON v.device_key = f.device_key
    LEFT JOIN {{ ref('dim_product') }} AS p
        ON p.product_key = f.product_key
    LEFT JOIN {{ ref('int_glamira__orders') }} AS o
        ON o.order_id = f.order_id
)

-- Order-level attributes, one row per order, to count orders per value.
, orders AS (
    SELECT
        order_id
        ,ANY_VALUE(customer_country_name) AS customer_country_name
        ,ANY_VALUE(region_name) AS region_name
        ,ANY_VALUE(city_name) AS city_name
        ,ANY_VALUE(device_type) AS device_type
        ,ANY_VALUE(os_family) AS os_family
        ,ANY_VALUE(browser_family) AS browser_family
        ,LOGICAL_OR(is_merchandise) AS order_has_merchandise
    FROM lines
    GROUP BY order_id
)

, region_orders AS (
    SELECT
        customer_country_name
        ,region_name
        ,COUNT(*) AS order_count
    FROM orders
    GROUP BY customer_country_name, region_name
)

, city_orders AS (
    SELECT
        customer_country_name
        ,region_name
        ,city_name
        ,COUNT(*) AS order_count
    FROM orders
    GROUP BY customer_country_name, region_name, city_name
)

, device_orders AS (
    SELECT
        device_type
        ,os_family
        ,browser_family
        ,COUNT(*) AS order_count
    FROM orders
    GROUP BY device_type, os_family, browser_family
)

SELECT
    li.order_date_local AS order_date
    ,li.year_number
    ,li.month_number
    ,li.month_name
    ,li.year_month
    ,li.iso_week_number
    ,li.iso_day_of_week
    ,li.day_name
    ,li.is_weekend
    ,li.order_hour_local
    ,li.shop_domain_name
    ,li.shop_country_code
    ,li.shop_country_name
    ,li.customer_country_code
    ,li.customer_country_name
    ,IF(ro.order_count >= {{ var('publication_min_orders') }}, li.region_name, 'Other') AS customer_region_name
    ,IF(co.order_count >= {{ var('publication_min_orders') }}, li.city_name, 'Other') AS customer_city_name
    ,IF(dv.order_count >= {{ var('publication_min_orders') }}, li.device_type, 'Other') AS device_type
    ,IF(dv.order_count >= {{ var('publication_min_orders') }}, li.os_family, 'Other') AS os_family
    ,IF(dv.order_count >= {{ var('publication_min_orders') }}, li.browser_family, 'Other') AS browser_family
    ,li.product_name
    ,li.product_type
    ,li.collection_name
    ,li.target_gender
    ,li.is_free_gift
    ,li.is_merchandise
    ,li.customer_type
    ,CASE
        WHEN li.customer_order_number = 1 THEN '1'
        WHEN li.customer_order_number = 2 THEN '2'
        ELSE '3+'
    END AS customer_order_sequence
    ,o.order_has_merchandise
    ,li.is_qty_outlier
    ,li.has_fx_rate
    ,li.currency_code
    -- Additive counters (M2): SUM gives lines, orders and new customers for any filter on
    -- order-level attributes (date, shop, place, device, customer type).
    ,1 AS line_count
    ,IF(li.line_number = 1, 1, 0) AS order_count
    ,IF(li.line_number = 1 AND li.customer_order_number = 1, 1, 0) AS new_customer_count
    -- M4: quantity outliers count 0 here; their part is in the excluded_* columns.
    ,IF(li.is_qty_outlier, 0, li.order_qty) AS units_sold
    ,IF(li.is_qty_outlier, 0, li.sales_amount) AS revenue_local
    ,IF(li.is_qty_outlier, 0, li.sales_amount_eur) AS revenue_eur
    ,IF(li.is_qty_outlier, li.order_qty, 0) AS excluded_outlier_units
    ,IF(li.is_qty_outlier, li.sales_amount_eur, 0) AS excluded_outlier_revenue_eur
FROM lines AS li
LEFT JOIN orders AS o
    ON o.order_id = li.order_id
LEFT JOIN region_orders AS ro
    ON ro.customer_country_name = li.customer_country_name
    AND ro.region_name = li.region_name
LEFT JOIN city_orders AS co
    ON co.customer_country_name = li.customer_country_name
    AND co.region_name = li.region_name
    AND co.city_name = li.city_name
LEFT JOIN device_orders AS dv
    ON dv.device_type = li.device_type
    AND dv.os_family = li.os_family
    AND dv.browser_family = li.browser_family
