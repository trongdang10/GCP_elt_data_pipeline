{{ config(labels={'personal_data': 'pseudonymized'}) }}

-- One row per order: the single place where "an order" is defined (decision log [2.6d] Q1,
-- [3.2] Q2, 3.2c C7). An order is a checkout_success event on a production host; repeated
-- events of the same order_id (14 ids, 32 extra events when written; same cart, store
-- and device: resends) keep the earliest.
-- Also resolves the shop's local time and the keys of the event-level dimensions, so the
-- pseudonymized IP stays here and never reaches the fact.
WITH production_events AS (
    SELECT
        *
        ,COUNT(*) OVER (PARTITION BY order_id) AS order_event_count
    FROM {{ ref('stg_glamira__checkout_success') }}
    WHERE host_class = 'production'
)

, orders AS (
    SELECT
        *
    FROM production_events
    QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY event_time_utc, event_id) = 1
)

, with_context AS (
    SELECT
        o.order_id
        ,o.event_id
        ,o.order_event_count
        ,o.store_id
        ,s.store_key
        ,o.event_time_utc AS order_time_utc
        ,DATETIME(o.event_time_utc, COALESCE(s.time_zone, 'UTC')) AS order_time_local
        -- Guests are identified by device, registered customers by account (3.2c C1).
        ,COALESCE(o.user_id, o.device_id) AS customer_id
        ,IF(o.user_id IS NOT NULL, 'registered', 'guest') AS customer_type
        ,o.device_type
        ,o.os_family
        ,o.browser_family
        ,l.lookup_status
        ,l.country_code
        ,l.region_name
        ,l.city_name
    FROM orders AS o
    LEFT JOIN {{ ref('dim_store') }} AS s
        ON s.store_id = o.store_id
    LEFT JOIN {{ ref('stg_glamira__ip_locations') }} AS l
        ON l.ip_pseudonym = o.ip_pseudonym
)

SELECT
    order_id
    ,event_id
    ,order_event_count
    ,store_id
    ,COALESCE(store_key, {{ unknown_key() }}) AS store_key
    ,order_time_utc
    ,order_time_local
    ,DATE(order_time_local) AS order_date_local
    ,CAST(FORMAT_DATE('%Y%m%d', DATE(order_time_local)) AS INT64) AS order_date_key
    ,EXTRACT(HOUR FROM order_time_local) AS order_hour_local
    ,customer_id
    ,{{ dim_key(['customer_id']) }} AS customer_key
    ,customer_type
    ,ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_time_utc, order_id) AS customer_order_number
    ,{{ dim_key(['device_type', 'os_family', 'browser_family']) }} AS device_key
    ,lookup_status AS ip_lookup_status
    ,IF(
        lookup_status = 'ok'
        , {{ dim_key(['country_code', 'region_name', 'city_name']) }}
        , {{ unknown_key() }}
    ) AS location_key
FROM with_context
