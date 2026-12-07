-- Cross-check of two independent sources (decision log [3.2a]): the currency of a store
-- comes from its shop domain; the symbol written in its production order lines must be
-- one that can stand for that currency (seed currency_symbols). Lines without a symbol
-- (1,088, three stores) are skipped. Returns every store / symbol pair that does not fit.
WITH observed AS (
    SELECT DISTINCT
        e.store_id
        ,l.currency_symbol
    FROM {{ ref('stg_glamira__order_lines') }} AS l
    INNER JOIN {{ ref('stg_glamira__checkout_success') }} AS e
        ON e.event_id = l.event_id
    WHERE e.host_class = 'production'
        AND l.currency_symbol IS NOT NULL
)

SELECT
    o.store_id
    ,o.currency_symbol
    ,s.currency_code
FROM observed AS o
INNER JOIN {{ ref('dim_store') }} AS s
    ON s.store_id = o.store_id
LEFT JOIN {{ ref('currency_symbols') }} AS c
    ON c.currency_symbol = o.currency_symbol
    AND c.currency_code = s.currency_code
WHERE c.currency_code IS NULL
