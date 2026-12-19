-- fct_station_weather_hourly must have exactly one row per (eva, hour_local).
select
    eva,
    hour_local,
    count(*) as n
from {{ ref('fct_station_weather_hourly') }}
group by eva, hour_local
having count(*) > 1
