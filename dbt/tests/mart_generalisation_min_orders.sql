-- Small-cell check (decision log [2.7] P5, [3.2] 3.2e M3): every region, city and device
-- combination shown by name in the mart has at least var('publication_min_orders') orders.
-- Returns each named value below the threshold.
WITH m AS (
    SELECT
        *
    FROM {{ ref('mart_sales_order_line') }}
)

, cells AS (
    SELECT
        'region' AS level
        ,CONCAT(customer_country_name, ' / ', customer_region_name) AS value
        ,SUM(order_count) AS orders
    FROM m
    WHERE customer_region_name <> 'Other'
    GROUP BY 1, 2
    UNION ALL
    SELECT
        'city'
        ,CONCAT(customer_country_name, ' / ', customer_region_name, ' / ', customer_city_name)
        ,SUM(order_count)
    FROM m
    WHERE customer_city_name <> 'Other'
    GROUP BY 1, 2
    UNION ALL
    SELECT
        'device'
        ,CONCAT(device_type, ' / ', os_family, ' / ', browser_family)
        ,SUM(order_count)
    FROM m
    WHERE device_type <> 'Other'
    GROUP BY 1, 2
)

SELECT
    level
    ,orders
FROM cells
WHERE orders < {{ var('publication_min_orders') }}
