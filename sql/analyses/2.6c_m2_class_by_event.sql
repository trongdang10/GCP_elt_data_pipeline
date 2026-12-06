-- 2.6c M2b (decision log [2.6], 2.6c; issue #24): events per event type and host class of current_url.
-- Same draft host_class rule as 2.6c_m2_current_host.sql. Counts only.
-- Run: bq query --use_legacy_sql=false --location=europe-west1 --max_rows=200 < sql/analyses/2.6c_m2_class_by_event.sql
WITH classified AS (
    SELECT
        s.collection
      , CASE
            WHEN NET.HOST(s.current_url) IS NULL THEN 'no_url'
            WHEN LOWER(NET.HOST(s.current_url)) = 'localhost'
              OR LOWER(NET.HOST(s.current_url)) LIKE '%.local'
              OR REGEXP_CONTAINS(LOWER(NET.HOST(s.current_url)), r'^\d{1,3}(\.\d{1,3}){3}$')
              OR REGEXP_CONTAINS(LOWER(NET.HOST(s.current_url)), r'(^|\.)(test|dev[0-9a-z-]*|stage|staging|preprod|uat)\.') THEN 'dev_test'
            WHEN REGEXP_CONTAINS(LOWER(NET.HOST(s.current_url)), r'(^|\.)ring-paare\.') THEN 'other_shop'
            WHEN REGEXP_CONTAINS(LOWER(NET.HOST(s.current_url)), r'(^|\.)glamira\.[a-z.]+$') THEN 'production'
            ELSE 'other'
        END AS host_class
    FROM `glamira-elt-2026.glamira_raw.summary` AS s
)
SELECT
    collection
  , COUNT(*) AS events
  , COUNTIF(host_class = 'production') AS production
  , COUNTIF(host_class = 'dev_test') AS dev_test
  , COUNTIF(host_class = 'other_shop') AS other_shop
  , COUNTIF(host_class = 'other') AS other
  , COUNTIF(host_class = 'no_url') AS no_url
FROM classified
GROUP BY collection
ORDER BY events DESC
