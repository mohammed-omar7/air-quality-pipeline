-- A value outside these bounds means a unit change or a broken upstream response.
select *
from {{ ref('fct_city_hourly') }}
where pm2_5_ugm3 < 0
   or pm2_5_ugm3 > 3000
   or pm10_ugm3 < 0
   or pm10_ugm3 > 10000
