{{ config(severity='warn') }}

-- What the order rules drop or cannot resolve must stay visible (decision log [3.2] Q2):
-- warn when repeated events removed exceed 1% of production events (32 of 25,753 when
-- written), when orders without a known location exceed 2% (219 of 25,721), or when any
-- order has no known store.
WITH m AS (
    SELECT
        SUM(order_event_count) - COUNT(*) AS removed_events
        ,SUM(order_event_count) AS production_events
        ,COUNTIF(location_key = -1) AS unknown_location_orders
        ,COUNTIF(store_key = -1) AS unknown_store_orders
        ,COUNT(*) AS orders
    FROM {{ ref('int_glamira__orders') }}
)

SELECT
    *
FROM m
WHERE SAFE_DIVIDE(removed_events, production_events) > 0.01
    OR SAFE_DIVIDE(unknown_location_orders, orders) > 0.02
    OR unknown_store_orders > 0
