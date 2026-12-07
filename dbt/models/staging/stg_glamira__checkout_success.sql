-- One row per checkout_success event, all hosts (flag early, filter late: decision log [2.6d] Q1).
-- Duplicates and non-production hosts are removed in core, not here.
-- Only the columns the order models need are selected (data minimisation); the raw user
-- agent is reduced to coarse families here and goes no further.
WITH source AS (
    SELECT
        _id
        ,order_id
        ,store_id
        ,current_url
        ,time_stamp
        ,device_id
        ,user_id_db
        ,ip
        ,user_agent
    FROM {{ source('glamira_raw', 'summary') }}
    WHERE collection = 'checkout_success'
)

, renamed AS (
    SELECT
        _id AS event_id
        -- 9,963 ids arrive as numbers written 'NNN.0' (Data Dictionary §9.2): same order as 'NNN'.
        ,REGEXP_REPLACE(NULLIF(TRIM(order_id), ''), r'\.0$', '') AS order_id
        ,store_id
        ,{{ url_host('current_url') }} AS page_host
        ,TIMESTAMP_SECONDS(time_stamp) AS event_time_utc
        ,device_id
        ,user_id_db AS user_id
        ,ip AS ip_pseudonym
        ,user_agent
    FROM source
)

SELECT
    event_id
    ,order_id
    ,store_id
    ,page_host
    ,{{ host_class('page_host') }} AS host_class
    ,{{ shop_tld('page_host') }} AS shop_tld
    ,event_time_utc
    ,device_id
    ,user_id
    ,ip_pseudonym
    ,{{ ua_device_type('user_agent') }} AS device_type
    ,{{ ua_os_family('user_agent') }} AS os_family
    ,{{ ua_browser_family('user_agent') }} AS browser_family
FROM renamed
