{#-
    Currency symbol as written in cart_products.currency, with all white space and Unicode
    format marks (e.g. the right-to-left mark after 'د.ك.') removed, so it matches seed
    currency_symbols ('CAD $' → 'CAD$'). Empty → NULL.
-#}
{% macro normalize_currency_symbol(symbol) -%}
    NULLIF(REGEXP_REPLACE({{ symbol }}, r'[\s\p{Cf}]', ''), '')
{%- endmacro %}
