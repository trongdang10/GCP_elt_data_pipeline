{#-
    Surrogate key of a dimension row (decision log [3.2] Q7, 3.2c C8): a deterministic INT64
    from the natural key, so a key never changes between rebuilds and fact and dimension can
    compute it independently.
    The columns go into a JSON object with fixed field names, never a joined string: with a
    separator, ('a|b', 'c') and ('a', 'b|c') would give the same key. NULL stays NULL inside
    the JSON, so it never collides with the text 'NULL'.
-#}
{% macro dim_key(columns) -%}
    FARM_FINGERPRINT(TO_JSON_STRING(STRUCT(
        {%- for c in columns %}
        CAST({{ c }} AS STRING) AS k{{ loop.index0 }}{{ "," if not loop.last }}
        {%- endfor %}
    )))
{%- endmacro %}


{#- Key of the "Unknown" member that every dimension carries. -#}
{% macro unknown_key() -%}
    -1
{%- endmacro %}
