-- 2.6c M2c (decision log [2.6], 2.6c S3): events per host of referrer_url.
-- referrer_url is a sensitive column: only the host is returned, and only hosts with at least 100 events
-- (small-cell suppression); smaller hosts are counted together as '(fewer than 100 events)'.
-- IPv4 hosts are never listed by value (see 2.6c_m4_referrer_ipv4.sql).
-- Run: bq query --use_legacy_sql=false --location=europe-west1 --max_rows=1000 < sql/analyses/2.6c_m2_referrer_host.sql
WITH hosts AS (
    SELECT
        LOWER(NET.HOST(s.referrer_url)) AS host
      , COUNT(*) AS events
    FROM `glamira-elt-2026.glamira_raw.summary` AS s
    GROUP BY host
)
, shown AS (
    SELECT
        CASE
            WHEN host IS NULL THEN '(no referrer)'
            WHEN REGEXP_CONTAINS(host, r'^\d{1,3}(\.\d{1,3}){3}$') THEN '(IPv4 host)'
            WHEN events < 100 THEN '(fewer than 100 events)'
            ELSE host
        END AS host
      , events
    FROM hosts
)
SELECT
    host
  , SUM(events) AS events
  , COUNT(*) AS distinct_hosts
FROM shown
GROUP BY host
ORDER BY events DESC
