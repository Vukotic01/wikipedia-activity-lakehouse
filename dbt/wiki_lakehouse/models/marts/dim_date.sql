with bounds as (
    select
        min(event_date) as first_date,
        max(event_date) as last_date,
    from {{ ref('int_edits_enriched') }}
),

dates as (
    select unnest(generate_series(first_date, last_date, interval 1 day))::date as date
    from bounds
)

select
    strftime(date, '%Y%m%d')::int as date_key,
    date,
    isodow(date) as day_of_week,
    isodow(date) >= 6 as is_weekend,
    weekofyear(date) as iso_week,
    month(date) as month,
from dates
