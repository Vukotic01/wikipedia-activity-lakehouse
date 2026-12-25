{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='event_date',
) }}

with articles as (
    select
        w.wiki,
        c.event_date,
        c.title,
        count(*) as edits,
        count(distinct c.user_key) as distinct_editors,
    from {{ ref('fct_changes') }} as c
    inner join {{ ref('dim_wiki') }} as w using (wiki_key)
    where
        {{ event_date_window('c.event_date') }}
        and c.namespace = 0
        and c.change_type in ('edit', 'new')
    group by all
)

select
    *,
    -- title breaks ties, so a rerun returns the same 50 rows
    row_number() over (
        partition by wiki, event_date
        order by edits desc, distinct_editors desc, title
    ) as rank,
from articles
qualify rank <= 50
