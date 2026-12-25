{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='event_date',
) }}

select
    w.wiki,
    c.event_date,
    count(*) as total_changes,
    round(100.0 * count(*) filter (where c.user_type = 'bot') / count(*), 2) as bot_pct,
    round(100.0 * count(*) filter (where c.user_type = 'human') / count(*), 2) as human_pct,
    round(100.0 * count(*) filter (where c.user_type = 'anonymous') / count(*), 2) as anon_pct,
from {{ ref('fct_changes') }} as c
inner join {{ ref('dim_wiki') }} as w using (wiki_key)
where {{ event_date_window('c.event_date') }}
group by all
