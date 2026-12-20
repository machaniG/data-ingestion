{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
-- override elementary schema
{% macro elementary__generate_schema_name(custom_schema_name, node) -%}
    {{ generate_schema_name(custom_schema_name, node) }}
{%- endmacro %}
