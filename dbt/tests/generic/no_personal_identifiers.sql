{#
  Privacy check for tables meant for people who may not see personal data
  (decision log [3.2] Q9, 3.2e M8). Fails with one row per finding:
  - column_name: a column whose name looks like an identifier or a key
    (ends in _id or _key, or names email, ip, user agent);
  - value: a STRING column holding text shaped like an email address or an IPv4 address.
  The columns are read from the built table at run time, so a column added later is
  checked too.
#}
{% test no_personal_identifiers(model) %}
{%- set columns = adapter.get_columns_in_relation(model) if execute else [] -%}
{%- set name_pattern = '(_id|_key)$|email|(^|_)ip(_|$)|ip_address|user_agent' -%}
{%- set bad_names = [] -%}
{%- for c in columns if modules.re.search(name_pattern, c.name | lower) -%}
    {%- do bad_names.append(c.name) -%}
{%- endfor -%}
{%- set string_columns = columns | selectattr('dtype', 'equalto', 'STRING') | list -%}

WITH named AS (
    {%- if bad_names %}
    SELECT
        'column_name' AS finding
        ,name AS column_name
        ,1 AS matches
    FROM UNNEST([{% for n in bad_names %}'{{ n }}'{{ ', ' if not loop.last }}{% endfor %}]) AS name
    {%- else %}
    SELECT
        CAST(NULL AS STRING) AS finding
        ,CAST(NULL AS STRING) AS column_name
        ,0 AS matches
    FROM (SELECT 1)
    WHERE FALSE
    {%- endif %}
)

, valued AS (
    {%- for c in string_columns %}
    SELECT
        'value' AS finding
        ,'{{ c.name }}' AS column_name
        ,COUNTIF(
            REGEXP_CONTAINS({{ c.name }}, r'[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}')
            OR REGEXP_CONTAINS({{ c.name }}, r'(^|[^0-9.])(25[0-5]|2[0-4][0-9]|1?[0-9]?[0-9])(\.(25[0-5]|2[0-4][0-9]|1?[0-9]?[0-9])){3}([^0-9.]|$)')
        ) AS matches
    FROM {{ model }}
    {{ 'UNION ALL' if not loop.last }}
    {%- else %}
    SELECT
        CAST(NULL AS STRING) AS finding
        ,CAST(NULL AS STRING) AS column_name
        ,0 AS matches
    FROM (SELECT 1)
    WHERE FALSE
    {%- endfor %}
)

SELECT
    *
FROM named
UNION ALL
SELECT
    *
FROM valued
WHERE matches > 0
{% endtest %}
