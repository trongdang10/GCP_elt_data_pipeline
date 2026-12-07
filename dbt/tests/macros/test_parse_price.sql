-- Unit test of macro parse_price on literal cases (no table read, 0 bytes).
-- Returns the cases where the parsed value differs from the expected one.
WITH cases AS (
    SELECT *
    FROM UNNEST([
        STRUCT('343,00' AS price_text, NUMERIC '343.00' AS expected)
        ,STRUCT('880.00', NUMERIC '880.00')
        ,STRUCT('1.234,56', NUMERIC '1234.56')
        ,STRUCT('1,234.56', NUMERIC '1234.56')
        ,STRUCT('1 278,00', NUMERIC '1278.00')
        ,STRUCT('1 278,00', NUMERIC '1278.00')
        ,STRUCT("1'234.56", NUMERIC '1234.56')
        ,STRUCT('12.345.678,90', NUMERIC '12345678.90')
        ,STRUCT('12,345', NUMERIC '12345')
        ,STRUCT('1.299', NUMERIC '1299')
        ,STRUCT('1299', NUMERIC '1299')
        ,STRUCT('0,00', NUMERIC '0')
        ,STRUCT('12٫500', NUMERIC '12.5')
        ,STRUCT('', CAST(NULL AS NUMERIC))
        ,STRUCT(CAST(NULL AS STRING), CAST(NULL AS NUMERIC))
        ,STRUCT('12,3', CAST(NULL AS NUMERIC))
        ,STRUCT('abc', CAST(NULL AS NUMERIC))
        ,STRUCT('1.2345', CAST(NULL AS NUMERIC))
    ])
)

, parsed AS (
    SELECT
        price_text
        ,expected
        ,{{ parse_price('price_text') }} AS actual
    FROM cases
)

SELECT
    price_text
    ,expected
    ,actual
FROM parsed
WHERE NOT (actual = expected OR (actual IS NULL AND expected IS NULL))
    OR (actual IS NULL) <> (expected IS NULL)
