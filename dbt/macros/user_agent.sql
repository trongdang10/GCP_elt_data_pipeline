{#-
    Coarse attributes of a user-agent string for the HOW dimension (decision log [3.2] Q6).
    The raw user agent is a quasi-identifier: it stops in staging, only these families go on.
    Rules are ordered; the first match wins. They are deliberately coarse (no versions).
-#}

{% macro ua_device_type(ua) -%}
    CASE
        WHEN {{ ua }} IS NULL OR TRIM({{ ua }}) = '' THEN 'unknown'
        WHEN REGEXP_CONTAINS(LOWER({{ ua }}), r'bot|crawl|spider|slurp|headless') THEN 'bot'
        WHEN REGEXP_CONTAINS({{ ua }}, r'iPad|Tablet')
            OR (REGEXP_CONTAINS({{ ua }}, r'Android') AND NOT REGEXP_CONTAINS({{ ua }}, r'Mobile')) THEN 'tablet'
        WHEN REGEXP_CONTAINS({{ ua }}, r'Mobi|iPhone|iPod|Android|Windows Phone') THEN 'mobile'
        ELSE 'desktop'
    END
{%- endmacro %}


{% macro ua_os_family(ua) -%}
    CASE
        WHEN {{ ua }} IS NULL OR TRIM({{ ua }}) = '' THEN 'unknown'
        WHEN REGEXP_CONTAINS({{ ua }}, r'Windows Phone') THEN 'Windows Phone'
        WHEN REGEXP_CONTAINS({{ ua }}, r'iPhone|iPad|iPod') THEN 'iOS'
        WHEN REGEXP_CONTAINS({{ ua }}, r'Android') THEN 'Android'
        WHEN REGEXP_CONTAINS({{ ua }}, r'Windows') THEN 'Windows'
        WHEN REGEXP_CONTAINS({{ ua }}, r'CrOS') THEN 'Chrome OS'
        WHEN REGEXP_CONTAINS({{ ua }}, r'Mac OS X|Macintosh') THEN 'macOS'
        WHEN REGEXP_CONTAINS({{ ua }}, r'Linux') THEN 'Linux'
        ELSE 'other'
    END
{%- endmacro %}


{% macro ua_browser_family(ua) -%}
    CASE
        WHEN {{ ua }} IS NULL OR TRIM({{ ua }}) = '' THEN 'unknown'
        WHEN REGEXP_CONTAINS({{ ua }}, r'FBAN|FBAV|Instagram|Pinterest') THEN 'in-app'
        WHEN REGEXP_CONTAINS({{ ua }}, r'Edg/|Edge/|EdgA/|EdgiOS/') THEN 'Edge'
        WHEN REGEXP_CONTAINS({{ ua }}, r'OPR/|Opera') THEN 'Opera'
        WHEN REGEXP_CONTAINS({{ ua }}, r'SamsungBrowser') THEN 'Samsung Internet'
        WHEN REGEXP_CONTAINS({{ ua }}, r'Firefox|FxiOS') THEN 'Firefox'
        WHEN REGEXP_CONTAINS({{ ua }}, r'MSIE|Trident/') THEN 'Internet Explorer'
        WHEN REGEXP_CONTAINS({{ ua }}, r'Chrome|CriOS') THEN 'Chrome'
        WHEN REGEXP_CONTAINS({{ ua }}, r'Safari') THEN 'Safari'
        ELSE 'other'
    END
{%- endmacro %}
