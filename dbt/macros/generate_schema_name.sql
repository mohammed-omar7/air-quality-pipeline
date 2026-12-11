-- By default dbt prefixes a custom schema with the target schema (main_staging).
-- We want the schema to be exactly what the model folder says: staging,
-- intermediate, marts, snapshots. One macro, no surprises in the warehouse.
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
