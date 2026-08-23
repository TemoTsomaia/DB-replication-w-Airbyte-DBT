{#
    Use the `+schema:` config verbatim instead of dbt's default behaviour of
    prefixing it with the target schema (which would produce ANALYTICS_STAGING,
    ANALYTICS_MARTS, ...). We want plain STAGING / INTERMEDIATE / MARTS /
    ANALYTICS schemas inside ANALYTICS_DB.

    Caveat this trades away: with the default macro, two developers pointing at
    the same database get separate schemas. Here they would collide. That is
    acceptable for this project - there is a single local target and a single
    service user - but it is the reason this override is not a blanket
    recommendation.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}

    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim | upper }}
    {%- endif -%}

{%- endmacro %}
