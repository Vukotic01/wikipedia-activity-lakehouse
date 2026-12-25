-- Built after the fact table, so every key in the fact already exists in silver when we read it.
-- depends_on: {{ ref('fct_changes') }}
with events as (
    select * from {{ ref('int_edits_enriched') }}
)

select
    {{ surrogate_key('user_name') }} as user_key,
    user_name,
    arg_max(user_type, event_ts) as user_type,
    min(event_ts) as first_seen_at,
    max(event_ts) as last_seen_at,
    count(*) filter (where change_type in ('edit', 'new')) as edit_count,
from events
group by user_name
