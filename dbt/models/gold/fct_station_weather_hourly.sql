-- Delay KPIs and weather per station and hour (top stations, hours with trains).
select
    eva,
    date_trunc('HOUR', event_time)        as hour_local,
    cast(event_time as date)              as service_date,
    hour(event_time)                      as hour_of_day,
    any_value(temperature_c)              as temperature_c,
    any_value(precipitation_mm)           as precipitation_mm,
    any_value(wind_gust_kmh)              as wind_gust_kmh,
    any_value(weather_condition)          as weather_condition,
    any_value(weather_class)              as weather_class,
    {{ delay_metrics() }}
from {{ ref('int_stops_with_weather') }}
group by eva, date_trunc('HOUR', event_time), cast(event_time as date), hour(event_time)
