{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='event_date',
) }}

select
    c.event_date,
    c.event_id,
    w.wiki,
    c.title,
    u.user_name,
    c.bytes_delta,
    abs(c.bytes_delta) as abs_bytes_delta,
from {{ ref('fct_changes') }} as c
inner join {{ ref('dim_wiki') }} as w using (wiki_key)
inner join {{ ref('dim_user') }} as u using (user_key)
where
    {{ event_date_window('c.event_date') }}
    and c.namespace = 0
    and c.change_type in ('edit', 'new')
    and c.bytes_delta is not null
qualify row_number() over (
    partition by c.event_date
    order by abs(c.bytes_delta) desc, c.event_id
) <= 100
