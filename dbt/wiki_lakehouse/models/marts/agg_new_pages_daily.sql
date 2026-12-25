{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='event_date',
) }}

select
    w.wiki,
    c.event_date,
    count(*) as new_pages,
from {{ ref('fct_changes') }} as c
inner join {{ ref('dim_wiki') }} as w using (wiki_key)
where
    {{ event_date_window('c.event_date') }}
    and c.namespace = 0
    and c.change_type = 'new'
group by all
