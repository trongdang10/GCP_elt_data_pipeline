{#- Fails for every row where the column is zero or negative (NULL is left to not_null). -#}
{% test positive_value(model, column_name) %}

SELECT
    {{ column_name }}
FROM {{ model }}
WHERE {{ column_name }} <= 0

{% endtest %}
