-- 2.6c M2a (decision log [2.6], 2.6c; issue #24): events per host of current_url.
-- current_url is a sensitive column: only its host is returned. Hosts of the classes production, dev_test and
-- other_shop are the Glamira / partner sites and are listed by name. Hosts of the class other (translated pages,
-- files saved on a phone, intranet machine names of a visitor) are listed only with at least 100 events; smaller
-- ones are counted together (small-cell suppression, step 2.6c Q-A).
-- host_class is a draft rule for measuring; the filtering decision is made in 2.6d.
-- Run: bq query --use_legacy_sql=false --location=europe-west1 --max_rows=1000 < sql/analyses/2.6c_m2_current_host.sql
WITH classified AS (
    SELECT
        s.collection
      , LOWER(NET.HOST(s.current_url)) AS host
    FROM `glamira-elt-2026.glamira_raw.summary` AS s
)
, per_host AS (
    SELECT
        CASE
            WHEN host IS NULL THEN 'no_url'
            WHEN host = 'localhost'
              OR host LIKE '%.local'
              OR REGEXP_CONTAINS(host, r'^\d{1,3}(\.\d{1,3}){3}$')
              OR REGEXP_CONTAINS(host, r'(^|\.)(test|dev[0-9a-z-]*|stage|staging|preprod|uat)\.') THEN 'dev_test'
            WHEN REGEXP_CONTAINS(host, r'(^|\.)ring-paare\.') THEN 'other_shop'
            WHEN REGEXP_CONTAINS(host, r'(^|\.)glamira\.[a-z.]+$') THEN 'production'
            ELSE 'other'
        END AS host_class
      , host
      , COUNT(*) AS events
      , COUNTIF(collection = 'checkout_success') AS checkout_success_events
    FROM classified
    GROUP BY host_class, host
)
SELECT
    host_class
  , CASE
        WHEN host_class = 'other' AND events < 100 THEN '(other host, fewer than 100 events)'
        WHEN REGEXP_CONTAINS(host, r'^\d{1,3}(\.\d{1,3}){3}$') THEN '(IPv4 host)'
        ELSE host
    END AS host
  , COUNT(*) AS hosts
  , SUM(events) AS events
  , SUM(checkout_success_events) AS checkout_success_events
FROM per_host
GROUP BY 1, 2
ORDER BY events DESC
