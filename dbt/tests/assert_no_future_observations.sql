-- We ask for past days only, so no observation should be in the future.
select *
from {{ ref('fct_city_hourly') }}
where observed_at_utc > current_timestamp + interval 2 hour
