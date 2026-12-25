{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='event_date',
) }}

select
    w.wiki,
    c.event_date,
    c.title,
    count(*) filter (where c.is_revert) as reverts,
    count(*) as edits,
    count(distinct c.user_key) as distinct_editors,
from {{ ref('fct_changes') }} as c
inner join {{ ref('dim_wiki') }} as w using (wiki_key)
where
    {{ event_date_window('c.event_date') }}
    and c.namespace = 0
    and c.change_type in ('edit', 'new')
group by all
having reverts >= {{ var('edit_war_min_reverts') }}
