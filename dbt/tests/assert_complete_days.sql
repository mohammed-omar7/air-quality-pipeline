-- Every complete day (all but the newest one, which is still filling up) must
-- have 24 hourly rows per city.
with latest as (

    select max(observation_date) as last_day from {{ ref('fct_city_daily') }}

)

select d.*
from {{ ref('fct_city_daily') }} d
cross join latest
where d.observation_date < latest.last_day
  and d.hours_observed < 24
