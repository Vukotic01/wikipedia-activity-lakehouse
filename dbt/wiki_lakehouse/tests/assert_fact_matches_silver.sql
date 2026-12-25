-- Every finished day must have the same number of events in the fact table and in silver.
-- Today is excluded: the stream keeps adding rows while dbt runs.
with fact as (
    select event_date, count(*) as rows_in_fact
    from {{ ref('fct_changes') }}
    group by event_date
),

silver as (
    select event_date, count(distinct event_id) as rows_in_silver
    from {{ ref('stg_recentchange') }}
    group by event_date
)

select *
from fact
full outer join silver using (event_date)
where
    event_date < (now() at time zone 'utc')::date
    and rows_in_fact is distinct from rows_in_silver
