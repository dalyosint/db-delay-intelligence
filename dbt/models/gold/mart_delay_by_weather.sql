-- How punctual are trains in each kind of weather? (top stations)
select
    weather_class,
    count(distinct eva, date_trunc('HOUR', event_time)) as n_station_hours,
    {{ delay_metrics() }}
from {{ ref('int_stops_with_weather') }}
group by weather_class
