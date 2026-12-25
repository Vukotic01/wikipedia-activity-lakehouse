-- Built after the fact table, so every key in the fact already exists in silver when we read it.
-- depends_on: {{ ref('fct_changes') }}
with events as (
    select * from {{ ref('int_edits_enriched') }}
)

select
    {{ surrogate_key('wiki') }} as wiki_key,
    wiki,
    arg_max(domain, event_ts) as domain,
    arg_max(project, event_ts) as project,
    arg_max(language_code, event_ts) as language_code,
    min(event_ts) as first_seen_at,
from events
group by wiki
