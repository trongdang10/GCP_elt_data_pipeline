{{ config(labels={'personal_data': 'pseudonymized'}) }}

-- WHO: one row per customer with at least one order, plus the Unknown member.
-- A customer is the shop account (user_id) when the order was placed logged in, else the
-- device (device_id): decision log [3.2] 3.2c C1. No stitching of guest devices to accounts
-- (no extra linking of behaviour). Guests who change device count as several customers,
-- so repeat rates are a lower bound.
-- customer_id is a pseudonym (HMAC-SHA256): this table is personal data and stays in core;
-- the mart carries customer_type only, never customer_key or customer_id.
WITH customers AS (
    SELECT
        customer_id
        ,ANY_VALUE(customer_type) AS customer_type
        ,MIN(order_date_local) AS first_order_date
    FROM {{ ref('int_glamira__orders') }}
    GROUP BY
        customer_id
)

SELECT
    {{ dim_key(['customer_id']) }} AS customer_key
    ,customer_id
    ,customer_type
    ,first_order_date
FROM customers

UNION ALL

SELECT
    {{ unknown_key() }} AS customer_key
    ,CAST(NULL AS STRING) AS customer_id
    ,'unknown' AS customer_type
    ,CAST(NULL AS DATE) AS first_order_date
