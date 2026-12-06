-- 2.6c M5 (decision log [2.6], 2.6c): values of show_recommendation other than true / false (domain validity).
-- show_recommendation is a general column: its values may be shown. 30 most frequent values,
-- with the event types they appear in; the last row counts every such value.
-- Run: bq query --use_legacy_sql=false --location=europe-west1 --max_rows=40 < sql/analyses/2.6c_m5_show_recommendation.sql
WITH odd AS (
    SELECT
        s.collection
      , s.show_recommendation AS value
    FROM `glamira-elt-2026.glamira_raw.summary` AS s
    WHERE s.show_recommendation IS NOT NULL
      AND LOWER(s.show_recommendation) NOT IN ('true', 'false')
)
, top_values AS (
    SELECT
        value
      , COUNT(*) AS events
      , STRING_AGG(DISTINCT collection ORDER BY collection) AS event_types
    FROM odd
    GROUP BY value
    ORDER BY events DESC
    LIMIT 30
)
SELECT
    value
  , events
  , event_types
FROM top_values
UNION ALL
SELECT
    CONCAT('(all ', CAST(COUNT(DISTINCT value) AS STRING), ' values)')
  , COUNT(*)
  , STRING_AGG(DISTINCT collection ORDER BY collection)
FROM odd
ORDER BY events DESC
