{% macro to_ts(column) -%}
    {{ clean_string(column) }}::timestamp
{%- endmacro %}

{% macro to_numeric(column, precision=12, scale=2) -%}
    {{ clean_string(column) }}::numeric({{ precision }}, {{ scale }})
{%- endmacro %}

{% macro to_int(column) -%}
    {{ clean_string(column) }}::integer
{%- endmacro %}

{% macro to_zip(column) -%}
    lpad({{ clean_string(column) }}, 5, '0')
{%- endmacro %}
