-- Reconciliation: unnesting must neither lose nor add cart lines.
-- Number of rows in stg_glamira__order_lines = number of cart_products elements of all
-- checkout_success events in the raw table (35,065 when written).
WITH source_lines AS (
    SELECT
        SUM(ARRAY_LENGTH(cart_products)) AS line_count
    FROM {{ source('glamira_raw', 'summary') }}
    WHERE collection = 'checkout_success'
)

, model_lines AS (
    SELECT
        COUNT(*) AS line_count
    FROM {{ ref('stg_glamira__order_lines') }}
)

SELECT
    s.line_count AS source_line_count
    ,m.line_count AS model_line_count
FROM source_lines AS s
CROSS JOIN model_lines AS m
WHERE s.line_count <> m.line_count
