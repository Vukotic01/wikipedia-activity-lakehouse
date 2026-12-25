-- Fails for every wiki/day whose shares are out of range or do not add up to 100 (+-0.1).
select *
from {{ ref('agg_bot_vs_human_daily') }}
where
    abs(bot_pct + human_pct + anon_pct - 100) > 0.1
    or least(bot_pct, human_pct, anon_pct) < 0
    or greatest(bot_pct, human_pct, anon_pct) > 100
