-- Unit test of macros host_class and shop_tld on literal hosts (no table read, 0 bytes).
-- Cases follow the rules of Data Dictionary §10.4; the first matching rule wins.
WITH cases AS (
    SELECT *
    FROM UNNEST([
        STRUCT(CAST(NULL AS STRING) AS host, 'no_url' AS expected_class, CAST(NULL AS STRING) AS expected_tld)
        ,STRUCT('localhost', 'dev_test', CAST(NULL AS STRING))
        ,STRUCT('glamira.local', 'dev_test', 'local')
        ,STRUCT('192.168.1.10', 'dev_test', CAST(NULL AS STRING))
        ,STRUCT('test.glamira.de', 'dev_test', 'de')
        ,STRUCT('dev2.glamira.co.uk', 'dev_test', 'co.uk')
        ,STRUCT('staging.glamira.fr', 'dev_test', 'fr')
        ,STRUCT('www.ring-paare.de', 'other_shop', CAST(NULL AS STRING))
        ,STRUCT('www.glamira.de', 'production', 'de')
        ,STRUCT('www.glamira.com.au', 'production', 'com.au')
        ,STRUCT('glamira.com', 'production', 'com')
        ,STRUCT('translate.googleusercontent.com', 'other', CAST(NULL AS STRING))
    ])
)

, classified AS (
    SELECT
        host
        ,expected_class
        ,expected_tld
        ,{{ host_class('host') }} AS actual_class
        ,{{ shop_tld('host') }} AS actual_tld
    FROM cases
)

SELECT
    host
    ,expected_class
    ,actual_class
    ,expected_tld
    ,actual_tld
FROM classified
WHERE actual_class <> expected_class
    OR (actual_tld IS NULL) <> (expected_tld IS NULL)
    OR actual_tld <> expected_tld
