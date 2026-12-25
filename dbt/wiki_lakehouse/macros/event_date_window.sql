{#
    Which event_date partitions an incremental model rebuilds:
      1. start_date + end_date given (backfill) -> exactly that range
      2. normal incremental run                 -> newest loaded date minus lookback_days
      3. first run / full refresh               -> everything
    The bound is resolved to a literal so DuckDB can skip whole Parquet partitions.
#}
{% macro event_date_window(column='event_date') -%}
    {%- if var('start_date') and var('end_date') -%}
        {{ column }} between date '{{ var("start_date") }}' and date '{{ var("end_date") }}'
    {%- elif is_incremental() -%}
        {%- set newest = none -%}
        {%- if execute -%}
            {%- set newest = run_query('select max(event_date) from ' ~ this).columns[0].values()[0] -%}
        {%- endif -%}
        {%- if newest -%}
            {{ column }} >= date '{{ newest }}' - {{ var('lookback_days') | int }}
        {%- else -%}
            true
        {%- endif -%}
    {%- else -%}
        true
    {%- endif -%}
{%- endmacro %}
