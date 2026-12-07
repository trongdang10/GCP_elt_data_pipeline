-- One row per cart line of a checkout_success event (cart_products unnested), all hosts.
-- line_number is the 1-based position in cart_products; (event_id, line_number) is unique.
-- cart_products.option is not selected: no model needs it.
WITH source AS (
    SELECT
        _id
        ,cart_products
    FROM {{ source('glamira_raw', 'summary') }}
    WHERE collection = 'checkout_success'
)

SELECT
    s._id AS event_id
    ,line_offset + 1 AS line_number
    -- int in cart_products, string everywhere else: natural keys are strings (Data Conventions).
    ,CAST(cp.product_id AS STRING) AS product_id
    ,cp.amount AS order_qty
    ,{{ parse_price('cp.price') }} AS unit_price
    ,{{ parse_price('cp.price') }} IS NOT NULL AS is_price_parsed
    ,{{ normalize_currency_symbol('cp.currency') }} AS currency_symbol
FROM source AS s
CROSS JOIN UNNEST(s.cart_products) AS cp WITH OFFSET AS line_offset
