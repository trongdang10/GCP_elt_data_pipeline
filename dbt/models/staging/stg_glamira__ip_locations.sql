-- One row per pseudonymized IP (Data Dictionary §7). Lookup database: IP2Location DB3
-- dated 2016-11-29, events from 2020: country level is more reliable than city (§7.4 #1).
WITH source AS (
    SELECT
        _id
        ,country_code
        ,country_name
        ,region
        ,city
        ,lookup_status
    FROM {{ source('glamira_raw', 'ip_locations') }}
)

SELECT
    _id AS ip_pseudonym
    ,NULLIF(TRIM(country_code), '') AS country_code
    ,NULLIF(TRIM(country_name), '') AS country_name
    ,NULLIF(TRIM(region), '') AS region_name
    ,NULLIF(TRIM(city), '') AS city_name
    ,lookup_status
FROM source
