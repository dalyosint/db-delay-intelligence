-- Delay KPIs per station and day.
select
    cast(event_time as date) as service_date,
    eva,
    {{ delay_metrics() }}
from {{ ref('silver_stops') }}
group by cast(event_time as date), eva
