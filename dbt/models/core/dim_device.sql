-- HOW: junk dimension of the coarse user-agent families (decision log [3.2] 3.2c C5): one
-- row per device type + OS family + browser family seen in checkout_success events, plus
-- the Unknown member. No versions, no raw user agent.
WITH combinations AS (
    SELECT DISTINCT
        device_type
        ,os_family
        ,browser_family
    FROM {{ ref('stg_glamira__checkout_success') }}
)

SELECT
    {{ dim_key(['device_type', 'os_family', 'browser_family']) }} AS device_key
    ,device_type
    ,os_family
    ,browser_family
    ,device_type = 'bot' AS is_bot
FROM combinations

UNION ALL

SELECT
    {{ unknown_key() }} AS device_key
    ,'unknown' AS device_type
    ,'unknown' AS os_family
    ,'unknown' AS browser_family
    ,FALSE AS is_bot
