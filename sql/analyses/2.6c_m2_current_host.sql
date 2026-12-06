-- 2.6c M2a (decision log [2.6], 2.6c; issue #24): events per host of current_url.
-- current_url is a sensitive column: only its host is returned (the Glamira sites, no personal data).
-- host_class is a draft rule for measuring; the filtering decision is made in 2.6d.
-- Run: bq query --use_legacy_sql=false --location=europe-west1 --max_rows=200 < sql/analyses/2.6c_m2_current_host.sql
WITH events AS (
    SELECT
        s.collection
      , LOWER(NET.HOST(s.current_url)) AS host
    FROM `glamira-elt-2026.glamira_raw.summary` AS s
)
, classified AS (
    SELECT
        collection
      , host
      , CASE
            WHEN host IS NULL THEN 'no_url'
            WHEN host = 'localhost'
              OR host LIKE '%.local'
              OR REGEXP_CONTAINS(host, r'^\d{1,3}(\.\d{1,3}){3}$')
              OR REGEXP_CONTAINS(host, r'(^|\.)(test|dev[0-9a-z-]*|stage|staging|preprod|uat)\.') THEN 'dev_test'
            WHEN REGEXP_CONTAINS(host, r'(^|\.)ring-paare\.') THEN 'other_shop'
            WHEN REGEXP_CONTAINS(host, r'(^|\.)glamira\.[a-z.]+$') THEN 'production'
            ELSE 'other'
        END AS host_class
    FROM events
)
SELECT
    host_class
  , host
  , COUNT(*) AS events
  , COUNTIF(collection = 'checkout_success') AS checkout_success_events
  , COUNT(DISTINCT collection) AS event_types
FROM classified
GROUP BY host_class, host
ORDER BY host_class, events DESC
