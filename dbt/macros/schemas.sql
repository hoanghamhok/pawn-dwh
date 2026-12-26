{# Use the schema names as written (marts), instead of dbt's default of prefixing them (staging_marts). #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}
