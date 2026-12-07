{#-
    Where a node is built (decision log [3.1], Q2 of 3.1c).
    - dev: every node goes to the target dataset (glamira_dbt_dev); the service
      account can write only there and cannot create datasets.
    - prod: the layer dataset set by folder in dbt_project.yml, used as it is.
      A model without one fails at parse time instead of landing silently in
      the fallback dataset.
-#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if target.name == 'prod' -%}
        {%- if custom_schema_name is none and node.resource_type == 'model' -%}
            {{ exceptions.raise_compiler_error(
                "Model '" ~ node.name ~ "' has no layer dataset: put it under models/staging, models/core or models/mart"
            ) }}
        {%- endif -%}
        {{ (custom_schema_name or target.schema) | trim }}
    {%- else -%}
        {{ target.schema }}
    {%- endif -%}
{%- endmacro %}
