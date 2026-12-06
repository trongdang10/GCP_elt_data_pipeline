-- 2.6c M4 (decision log [2.6], 2.6c S3 [security]): the referrer_url values that contain IPv4-like text.
-- Counts only: where the IPv4-like text sits (host or elsewhere) and the range of an IPv4 host
-- (private RFC 1918 / loopback / link-local, or public). No URL and no address is returned.
-- The pattern follows the export leak scan (src/gcp_data_collection/export.py, _IPV4_LIKE), written
-- without look-behind (RE2); the export counted 92 values.
-- Run: bq query --use_legacy_sql=false --location=europe-west1 < sql/analyses/2.6c_m4_referrer_ipv4.sql
WITH hits AS (
    SELECT
        s.collection
      , LOWER(NET.HOST(s.referrer_url)) AS host
    FROM `glamira-elt-2026.glamira_raw.summary` AS s
    WHERE REGEXP_CONTAINS(
        s.referrer_url
      , r'(?:^|[^0-9.])(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(?:\.(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)){3}(?:$|[^0-9.]|\.(?:$|[^0-9]))'
    )
)
SELECT
    collection
  , CASE
        WHEN REGEXP_CONTAINS(host, r'^\d{1,3}(\.\d{1,3}){3}$') THEN 'host'
        ELSE 'path'
    END AS ipv4_position
  , CASE
        WHEN NOT REGEXP_CONTAINS(host, r'^\d{1,3}(\.\d{1,3}){3}$') THEN 'n/a'
        WHEN REGEXP_CONTAINS(host, r'^(10\.|127\.|169\.254\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.)') THEN 'private_or_loopback'
        ELSE 'public'
    END AS ipv4_range
  , COUNT(*) AS events
FROM hits
GROUP BY collection, ipv4_position, ipv4_range
ORDER BY events DESC
