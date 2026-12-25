with events as (
    select *
    from {{ ref('stg_recentchange') }}
    {% if not var('include_today') %}
    -- The stream is still writing today's partition; half a day would skew every daily number.
    where event_date < (now() at time zone 'utc')::date
    {% endif %}
),

-- event_date is in the partition key so a filter on it can be pushed below the window function.
deduplicated as (
    select *
    from events
    qualify row_number() over (
        partition by event_date, event_id
        order by processed_at desc
    ) = 1
),

domain_parts as (
    select
        *,
        split_part(domain, '.', 1) as subdomain,
        split_part(domain, '.', 2) as site,
    from deduplicated
),

enriched as (
    select
        * exclude (subdomain, site),
        case
            when site = 'wikimedia' then subdomain  -- commons.wikimedia.org, meta.wikimedia.org
            else site                               -- sr.wikipedia.org, www.wikidata.org
        end as project,
        case
            when site <> 'wikimedia' and subdomain <> 'www' then subdomain
        end as language_code,
        case
            when is_bot then 'bot'
            when is_anonymous then 'anonymous'
            else 'human'
        end as user_type,
    from domain_parts
)

select * from enriched
