/*
  generate_schema_name
  --------------------
  Override dbt's default schema name generation so that models use the schema
  specified in dbt_project.yml directly (e.g. STAGING, ANALYTICS) rather than
  the ``<target_schema>_<custom_schema>`` convention dbt applies by default.

  In production, this means:
    - Staging models land in STAGING (not RAW_STAGING)
    - Mart models land in ANALYTICS (not RAW_ANALYTICS)
*/

{% macro generate_schema_name(custom_schema_name, node) -%}

    {%- set default_schema = target.schema -%}

    {%- if custom_schema_name is none -%}

        {{ default_schema }}

    {%- else -%}

        {{ custom_schema_name | trim | upper }}

    {%- endif -%}

{%- endmacro %}
