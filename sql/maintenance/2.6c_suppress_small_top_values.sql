-- 2.6c Q-C (decision log [2.6], 2.6c, [security]): apply the small-cell rule of step 2.6c Q-B to the profile rows
-- written before it (profile runs 20261206T222424Z and 20261206T223522Z): keep only top values seen in at least
-- 100 rows of the group. Later runs apply the rule in the profile query itself (bq_profile.MIN_TOP_COUNT).
-- Run once, after setting the dataset's time travel window to 48 hours:
--   bq query --use_legacy_sql=false --location=europe-west1 < sql/maintenance/2.6c_suppress_small_top_values.sql
UPDATE `glamira-elt-2026.glamira_audit.column_profile`
SET top_values = ARRAY(
    SELECT AS STRUCT
        t.value
      , t.count
    FROM UNNEST(top_values) AS t
    WHERE t.count >= 100
    ORDER BY t.count DESC
)
WHERE EXISTS (
    SELECT 1
    FROM UNNEST(top_values) AS t
    WHERE t.count < 100
)
