-- One row per crawled product id (Data Dictionary §8). Cleaning only; business flags
-- (free gift, merchandise) are set in dim_product.
-- Not selected: category_name (empty for 98.71% of named products, §8.4 #4) and the crawl
-- audit columns http_status, store_host, stores_tried, attempts.
WITH source AS (
    SELECT
        product_id
        ,product_name
        ,sku
        ,product_type
        ,type_id
        ,collection
        ,gender
        ,store_code
        ,crawl_status
        ,source
        ,crawled_at_utc
    FROM {{ source('glamira_raw', 'product_names') }}
)

SELECT
    product_id
    -- 29 names hold double spaces (§8.4 #6).
    ,REGEXP_REPLACE(TRIM(product_name), r'\s+', ' ') AS product_name
    ,sku
    -- Placeholders '--_select_--' (55) and '-1' (52) mean "not set" (§8.4 #3).
    ,NULLIF(NULLIF(product_type, '--_select_--'), '-1') AS product_type
    ,type_id AS catalog_item_type
    ,collection AS collection_name
    ,gender AS target_gender
    ,store_code AS name_store_code
    ,crawl_status
    ,source AS crawl_source
    ,crawled_at_utc AS crawled_time_utc
FROM source
