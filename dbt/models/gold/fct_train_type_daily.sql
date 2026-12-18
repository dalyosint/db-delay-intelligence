-- Delay KPIs per train type (ICE, IC, RE, S, ...) and day.
select
    cast(event_time as date)       as service_date,
    coalesce(train_type, 'UNKNOWN') as train_type,
    {{ delay_metrics() }}
from {{ ref('silver_stops') }}
group by cast(event_time as date), coalesce(train_type, 'UNKNOWN')
