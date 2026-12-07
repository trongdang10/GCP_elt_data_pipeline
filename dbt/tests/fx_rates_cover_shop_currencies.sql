{{ config(severity='warn') }}

-- Shop currencies without a rate for each month of the seed (March to June 2020): their EUR amounts will be NULL.
-- Expected to warn for the 12 currencies the ECB does not publish (seed description);
-- a currency outside that list showing up here means the seed is incomplete.
WITH months AS (
    SELECT DISTINCT
        rate_month
    FROM {{ ref('fx_rates_monthly') }}
)

SELECT
    s.currency_code
    ,m.rate_month
FROM (SELECT DISTINCT currency_code FROM {{ ref('shop_domains') }}) AS s
CROSS JOIN months AS m
LEFT JOIN {{ ref('fx_rates_monthly') }} AS f
    ON f.currency_code = s.currency_code
    AND f.rate_month = m.rate_month
WHERE f.currency_code IS NULL
