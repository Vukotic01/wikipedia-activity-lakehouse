-- Warns when no data has been loaded for more than two days.
{{ config(severity='warn', enabled=target.name != 'ci') }}

select max(event_date) as latest
from {{ ref('fct_changes') }}
having latest is null or latest < (now() at time zone 'utc')::date - 2
