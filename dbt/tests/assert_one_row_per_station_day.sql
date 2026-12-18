-- fct_station_daily must have exactly one row per (service_date, eva).
select
    service_date,
    eva,
    count(*) as n
from {{ ref('fct_station_daily') }}
group by service_date, eva
having count(*) > 1
