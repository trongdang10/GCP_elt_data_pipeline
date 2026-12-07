-- Every time zone in shop_domains must be a name BigQuery knows (IANA database).
-- An unknown name makes DATETIME() fail; SAFE turns that into NULL, which this test returns.
SELECT
    tld
    ,time_zone
FROM {{ ref('shop_domains') }}
WHERE SAFE.DATETIME(TIMESTAMP '2020-05-01 00:00:00+00', time_zone) IS NULL
