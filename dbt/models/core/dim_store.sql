-- WHERE (shop): one row per store_id with production orders, plus the Unknown member.
-- A store takes the shop domain suffix (TLD) that holds most of its production
-- checkout_success events (decision log [3.2a]); country, currency and time zone come from
-- seed shop_domains. Tests check that every TLD is in the seed and that the currency
-- symbols seen in the store's orders fit its currency.
WITH tld_counts AS (
    SELECT
        store_id
        ,shop_tld
        ,COUNT(*) AS event_count
    FROM {{ ref('stg_glamira__checkout_success') }}
    WHERE host_class = 'production'
    GROUP BY
        store_id
        ,shop_tld
)

, main_tld AS (
    SELECT
        store_id
        ,shop_tld
        ,COUNT(*) OVER (PARTITION BY store_id) AS tld_count
    FROM tld_counts
    QUALIFY ROW_NUMBER() OVER (PARTITION BY store_id ORDER BY event_count DESC, shop_tld) = 1
)

SELECT
    {{ dim_key(['m.store_id']) }} AS store_key
    ,m.store_id
    ,m.shop_tld
    ,CONCAT('glamira.', m.shop_tld) AS shop_domain_name
    ,d.shop_country_code
    ,d.shop_country_name
    ,d.currency_code
    ,d.time_zone
    ,m.tld_count
FROM main_tld AS m
LEFT JOIN {{ ref('shop_domains') }} AS d
    ON d.tld = m.shop_tld

UNION ALL

SELECT
    {{ unknown_key() }} AS store_key
    ,CAST(NULL AS STRING) AS store_id
    ,CAST(NULL AS STRING) AS shop_tld
    ,'Unknown' AS shop_domain_name
    ,CAST(NULL AS STRING) AS shop_country_code
    ,'Unknown' AS shop_country_name
    ,CAST(NULL AS STRING) AS currency_code
    ,'UTC' AS time_zone
    ,CAST(NULL AS INT64) AS tld_count
