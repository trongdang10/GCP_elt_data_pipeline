{#-
    Host rules for tracking events (decision log [2.6d] Q1, Data Dictionary §10.4).
    The first matching class wins. Facts keep only 'production' (allow-list): a new test
    host is left out automatically; test checkout_success_non_production_share warns when
    the excluded share of orders grows.
-#}

{#- Lower-case host of a URL; NULL when the URL has no host. -#}
{% macro url_host(url) -%}
    LOWER(NET.HOST({{ url }}))
{%- endmacro %}


{#- One of: no_url, dev_test, other_shop, production, other. -#}
{% macro host_class(host) -%}
    CASE
        WHEN {{ host }} IS NULL THEN 'no_url'
        WHEN {{ host }} = 'localhost'
            OR {{ host }} LIKE '%.local'
            OR REGEXP_CONTAINS({{ host }}, r'^\d{1,3}(\.\d{1,3}){3}$')
            OR REGEXP_CONTAINS({{ host }}, r'(^|\.)(test|dev[0-9a-z-]*|stage|staging|preprod|uat)\.') THEN 'dev_test'
        WHEN REGEXP_CONTAINS({{ host }}, r'(^|\.)ring-paare\.') THEN 'other_shop'
        WHEN REGEXP_CONTAINS({{ host }}, r'(^|\.)glamira\.[a-z.]+$') THEN 'production'
        ELSE 'other'
    END
{%- endmacro %}


{#- Domain suffix after "glamira." (e.g. 'de', 'co.uk'): the key of seed shop_domains. -#}
{% macro shop_tld(host) -%}
    REGEXP_EXTRACT({{ host }}, r'(?:^|\.)glamira\.([a-z.]+)$')
{%- endmacro %}
