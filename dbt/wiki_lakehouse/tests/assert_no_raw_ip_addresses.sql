-- Privacy rule: no raw IP address of an anonymous editor may reach the warehouse.
select user_name
from {{ ref('dim_user') }}
where
    regexp_full_match(user_name, '(\d{1,3}\.){3}\d{1,3}')
    or regexp_full_match(user_name, '([0-9A-Fa-f]{1,4}:){7}[0-9A-Fa-f]{1,4}')
