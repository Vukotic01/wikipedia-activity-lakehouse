{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='event_date',
) }}

with events as (
    select *
    from {{ ref('int_edits_enriched') }}
    where {{ event_date_window() }}
)

select
    event_id,
    event_ts,
    event_date,
    event_hour,
    {{ surrogate_key('wiki') }} as wiki_key,
    {{ surrogate_key('user_name') }} as user_key,
    -- Kept on the fact because a user can edit both with and without the bot flag.
    user_type,
    change_type,
    namespace,
    title,
    bytes_delta,
    is_minor,
    is_revert,
from events
