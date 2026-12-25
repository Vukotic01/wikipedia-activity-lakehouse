{# md5 of a natural key: stable between runs, so facts and dimensions can be built separately. #}
{% macro surrogate_key(column) -%}
    md5({{ column }})
{%- endmacro %}
