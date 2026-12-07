{#-
    Price text → NUMERIC, whatever the shop's number format (decision log [3.2] Q3, 3.2b).
    Measured on the 35,065 checkout_success cart lines: 35,059 values end in a separator
    followed by exactly 2 digits; 5 (.jp) end in a group of 3 digits; 1 (.com.kw) uses the
    Arabic decimal separator; 1 is empty.

    Rules, after removing spaces, no-break spaces and apostrophes (CHF 1'234.56):
      1. digits only                                  → whole amount         ('1299')
      2. separator + exactly 2 digits at the end      → that separator is the decimal mark,
                                                        every other separator is dropped
                                                                               ('1.234,56', '1,234.56', '343,00')
      3. groups of exactly 3 digits after the first   → thousands separators ('12,345', '1.299')
      4. Arabic decimal separator U+066B              → decimal mark
      anything else                                   → NULL (never guessed)
    Rule 3 would misread a 3-decimal currency written with '.' or ',' (e.g. KWD 1.250):
    none is in the data; the only KWD price uses rule 4.
-#}
{% macro parse_price(price) -%}
    {%- set s = "NULLIF(REGEXP_REPLACE(" ~ price ~ ", r\"[\\s\\x{00A0}\\x{202F}']\", ''), '')" -%}
    CASE
        WHEN REGEXP_CONTAINS({{ s }}, r'^\d+$')
            THEN SAFE_CAST({{ s }} AS NUMERIC)
        WHEN REGEXP_CONTAINS({{ s }}, r'^\d[\d.,]*[.,]\d{2}$')
            THEN SAFE_CAST(CONCAT(
                REGEXP_REPLACE(SUBSTR({{ s }}, 1, LENGTH({{ s }}) - 3), r'[.,]', '')
                , '.'
                , SUBSTR({{ s }}, -2)
            ) AS NUMERIC)
        WHEN REGEXP_CONTAINS({{ s }}, r'^\d{1,3}([.,]\d{3})+$')
            THEN SAFE_CAST(REGEXP_REPLACE({{ s }}, r'[.,]', '') AS NUMERIC)
        WHEN REGEXP_CONTAINS({{ s }}, r'^\d[\d.,]*\x{066B}\d+$')
            THEN SAFE_CAST(CONCAT(
                REGEXP_REPLACE(REGEXP_EXTRACT({{ s }}, r'^(.*)\x{066B}'), r'[.,]', '')
                , '.'
                , REGEXP_EXTRACT({{ s }}, r'\x{066B}(\d+)$')
            ) AS NUMERIC)
    END
{%- endmacro %}
