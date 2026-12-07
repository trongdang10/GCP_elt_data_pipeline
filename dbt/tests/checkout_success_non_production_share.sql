{{ config(severity='warn') }}

-- Facts keep only host_class = 'production' (allow-list, decision log [2.6d] Q1). An order on
-- a new production host would be left out silently, so warn when the excluded share of
-- checkout_success events goes above 2% (1.25% when the rule was set: 326 of 26,079).
SELECT
    COUNT(*) AS events
    ,COUNTIF(host_class <> 'production') AS non_production_events
    ,SAFE_DIVIDE(COUNTIF(host_class <> 'production'), COUNT(*)) AS non_production_share
FROM {{ ref('stg_glamira__checkout_success') }}
HAVING SAFE_DIVIDE(COUNTIF(host_class <> 'production'), COUNT(*)) > 0.02
