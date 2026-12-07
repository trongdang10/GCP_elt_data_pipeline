{#-
    Fails for every row where the column is negative, or zero unless allow_zero is true.
    NULL is left to not_null.
-#}
{% test positive_value(model, column_name, allow_zero=false) %}

SELECT
    {{ column_name }}
FROM {{ model }}
WHERE {{ column_name }} {{ '<' if allow_zero else '<=' }} 0

{% endtest %}
