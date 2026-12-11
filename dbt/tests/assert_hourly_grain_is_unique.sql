-- Grain test: the hourly fact table must have exactly one row per city-hour.
select
    city_key,
    observed_at_utc,
    count(*) as row_count
from {{ ref('fct_city_hourly') }}
group by 1, 2
having count(*) > 1
