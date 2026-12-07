-- WHEN: one row per calendar day of 2020 (events: 2020-04-01 → 2020-06-04), plus the
-- Unknown member. Orders join on their date in the shop's local time zone
-- (decision log [3.2] Q5, 3.2c C6). The hour of day is a column of the fact, not a dimension.
WITH days AS (
    SELECT
        day
    FROM UNNEST(GENERATE_DATE_ARRAY(DATE '2020-01-01', DATE '2020-12-31')) AS day
)

SELECT
    CAST(FORMAT_DATE('%Y%m%d', day) AS INT64) AS date_key
    ,day AS full_date
    ,EXTRACT(YEAR FROM day) AS year_number
    ,EXTRACT(QUARTER FROM day) AS quarter_number
    ,EXTRACT(MONTH FROM day) AS month_number
    ,FORMAT_DATE('%B', day) AS month_name
    ,FORMAT_DATE('%Y-%m', day) AS year_month
    ,EXTRACT(ISOWEEK FROM day) AS iso_week_number
    -- ISO day of week: Monday = 1 … Sunday = 7.
    ,MOD(EXTRACT(DAYOFWEEK FROM day) + 5, 7) + 1 AS iso_day_of_week
    ,FORMAT_DATE('%A', day) AS day_name
    ,EXTRACT(DAYOFWEEK FROM day) IN (1, 7) AS is_weekend
FROM days

UNION ALL

SELECT
    {{ unknown_key() }} AS date_key
    ,CAST(NULL AS DATE) AS full_date
    ,CAST(NULL AS INT64) AS year_number
    ,CAST(NULL AS INT64) AS quarter_number
    ,CAST(NULL AS INT64) AS month_number
    ,'Unknown' AS month_name
    ,'Unknown' AS year_month
    ,CAST(NULL AS INT64) AS iso_week_number
    ,CAST(NULL AS INT64) AS iso_day_of_week
    ,'Unknown' AS day_name
    ,CAST(NULL AS BOOL) AS is_weekend
