{{ config(materialized='view') }}
-- Each stop at a weather station, with the weather of its hour. Only stations with weather data.
select
    s.*,
    w.temperature_c,
    w.precipitation_mm,
    w.wind_gust_kmh,
    w.weather_condition,
    w.weather_class
from {{ ref('silver_stops') }} as s
inner join {{ ref('silver_weather_hourly') }} as w
    on
        s.eva = w.eva
        and date_trunc('HOUR', s.event_time) = w.hour_local
