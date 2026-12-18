-- Clean stops: one row per stop, fixed station names, impossible delays removed.
with bronze as (
    select * from {{ source('bronze', 'bronze_stops') }}
)

select
    id                                              as stop_id,
    eva,
    coalesce(station_name, xml_station_name)        as station_name,
    train_type,
    train_number,
    line_number,
    final_destination_station,
    train_line_ride_id,
    train_line_station_num,
    time                                            as event_time,
    arrival_planned_time,
    arrival_change_time,
    departure_planned_time,
    departure_change_time,
    -- Delays below -60 min are data errors: keep the stop, drop the value.
    case when delay_in_min between -60 and 1440 then delay_in_min end as delay_min,
    coalesce(arrival_is_canceled, false)            as arrival_is_canceled,
    coalesce(departure_is_canceled, false)          as departure_is_canceled,
    coalesce(arrival_is_canceled, false) or coalesce(departure_is_canceled, false) as is_canceled,
    is_additional_stop,
    is_replacement_train,
    has_plan_record,
    source_month,
    _ingested_at
from bronze
