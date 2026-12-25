{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='event_date',
) }}

select
    w.wiki,
    c.event_date,
    c.event_hour,
    count(*) as changes,
    count(*) filter (where c.change_type = 'edit') as edits,
    count(*) filter (where c.change_type = 'new') as new_pages,
    count(*) filter (where c.user_type = 'bot') as bot_changes,
    count(*) filter (where c.user_type = 'anonymous') as anon_changes,
from {{ ref('fct_changes') }} as c
inner join {{ ref('dim_wiki') }} as w using (wiki_key)
where {{ event_date_window('c.event_date') }}
group by all
