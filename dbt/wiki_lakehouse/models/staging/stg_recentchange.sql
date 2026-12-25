with source as (
    select * from {{ source('silver', 'recentchange') }}
),

renamed as (
    select
        event_id,
        event_ts::timestamp as event_ts,
        event_date::date as event_date,
        event_hour,
        wiki,
        domain,
        change_type,
        namespace,
        title,
        user_name,
        is_bot,
        is_anonymous,
        is_minor,
        bytes_old,
        bytes_new,
        bytes_delta,
        rev_old,
        rev_new,
        comment,
        is_revert,
        processed_at::timestamp as processed_at,
    from source
)

select * from renamed
