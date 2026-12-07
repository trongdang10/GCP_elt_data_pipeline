-- WHERE (customer): one row per country + region + city found by the IP lookup, plus the
-- Unknown member (decision log [3.2] 3.2c C2). Grain is the place, not the IP: no visitor
-- identifier in this table. All places of glamira_raw.ip_locations are kept (conformed
-- dimension for later facts), not only those with orders.
-- Limitations: IP2Location DB3 dated 2016-11-29 for events of 2020; the place is where the
-- connection leaves the network (VPN, mobile carrier), not where the person is.
WITH places AS (
    SELECT DISTINCT
        country_code
        ,country_name
        ,region_name
        ,city_name
    FROM {{ ref('stg_glamira__ip_locations') }}
    WHERE lookup_status = 'ok'
)

SELECT
    {{ dim_key(['country_code', 'region_name', 'city_name']) }} AS location_key
    ,country_code
    ,country_name
    ,COALESCE(region_name, 'Unknown') AS region_name
    ,COALESCE(city_name, 'Unknown') AS city_name
FROM places

UNION ALL

SELECT
    {{ unknown_key() }} AS location_key
    ,CAST(NULL AS STRING) AS country_code
    ,'Unknown' AS country_name
    ,'Unknown' AS region_name
    ,'Unknown' AS city_name
