-- 2.6c M3 (decision log [2.6], 2.6c): referential integrity of product ids in summary -> product_names.
-- For each reference column and event type: references, references without a product_names row (orphans),
-- distinct orphan ids, and references whose product has a crawled name (crawl_status = 'ok').
-- Ids only (catalog data, not personal data). One scan of summary for the scalar columns, one for cart lines.
-- Run: bq query --use_legacy_sql=false --location=europe-west1 --max_rows=200 < sql/analyses/2.6c_m3_product_references.sql
WITH refs AS (
    SELECT
        s.collection
      , r.ref_column
      , r.product_id
    FROM `glamira-elt-2026.glamira_raw.summary` AS s
    CROSS JOIN UNNEST([
        STRUCT('product_id' AS ref_column, s.product_id AS product_id)
      , STRUCT('viewing_product_id', s.viewing_product_id)
      , STRUCT('recommendation_product_id', s.recommendation_product_id)
    ]) AS r
    WHERE r.product_id IS NOT NULL
      AND r.product_id != ''
    UNION ALL
    SELECT
        s.collection
      , 'cart_products.product_id' AS ref_column
      , CAST(c.product_id AS STRING) AS product_id
    FROM `glamira-elt-2026.glamira_raw.summary` AS s
    CROSS JOIN UNNEST(s.cart_products) AS c
    WHERE c.product_id IS NOT NULL
)
SELECT
    refs.ref_column
  , refs.collection
  , COUNT(*) AS ref_count
  , COUNTIF(p.product_id IS NULL) AS orphan_refs
  , COUNT(DISTINCT IF(p.product_id IS NULL, refs.product_id, NULL)) AS orphan_ids
  , COUNTIF(p.crawl_status = 'ok') AS refs_with_name
  , ROUND(100 * COUNTIF(p.crawl_status = 'ok') / COUNT(*), 2) AS pct_with_name
FROM refs
LEFT JOIN `glamira-elt-2026.glamira_raw.product_names` AS p
    ON refs.product_id = p.product_id
GROUP BY refs.ref_column, refs.collection
ORDER BY refs.ref_column, ref_count DESC
