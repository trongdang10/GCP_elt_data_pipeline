-- WHAT: one row per crawled product id, plus the Unknown member (decision log [3.2] 3.2c C4).
-- Names are the ones crawled in 2026, not those of 2020 (SCD type 1, C10).
-- Flags follow Data Dictionary §8.4: free gifts (#1) and non-jewellery items (#2).
-- 'collier' is kept as it is: it may mean necklace, not confirmed by anyone.
WITH products AS (
    SELECT
        *
    FROM {{ ref('stg_glamira__products') }}
)

SELECT
    {{ dim_key(['product_id']) }} AS product_key
    ,product_id
    ,COALESCE(product_name, CONCAT('Unknown product (', product_id, ')')) AS product_name
    ,sku
    ,COALESCE(product_type, 'unspecified') AS product_type
    ,catalog_item_type
    ,collection_name
    ,COALESCE(target_gender, 'unspecified') AS target_gender
    ,crawl_status
    ,crawl_status = 'ok' AS has_product_name
    -- The sku prefix alone misses one gift ('HP-free'); a case-sensitive test misses 'Fp-…'.
    ,COALESCE(LOWER(sku) LIKE 'fp-%' OR LOWER(product_name) LIKE 'free %', FALSE) AS is_free_gift
    ,COALESCE(catalog_item_type NOT IN ('virtual', 'deposit'), TRUE) AS is_merchandise
FROM products

UNION ALL

SELECT
    {{ unknown_key() }} AS product_key
    ,CAST(NULL AS STRING) AS product_id
    ,'Unknown product' AS product_name
    ,CAST(NULL AS STRING) AS sku
    ,'unspecified' AS product_type
    ,CAST(NULL AS STRING) AS catalog_item_type
    ,CAST(NULL AS STRING) AS collection_name
    ,'unspecified' AS target_gender
    ,CAST(NULL AS STRING) AS crawl_status
    ,FALSE AS has_product_name
    ,FALSE AS is_free_gift
    ,TRUE AS is_merchandise
