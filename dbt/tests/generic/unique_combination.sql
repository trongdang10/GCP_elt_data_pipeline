{#- Fails for every combination of the given columns that occurs more than once. -#}
{% test unique_combination(model, combination) %}

SELECT
    {{ combination | join('\n    ,') }}
    ,COUNT(*) AS row_count
FROM {{ model }}
GROUP BY
    {{ combination | join('\n    ,') }}
HAVING COUNT(*) > 1

{% endtest %}
