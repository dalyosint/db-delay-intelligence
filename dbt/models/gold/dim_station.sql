-- One row per station (EVA number), named by its most used name.
with names as (
    select
        eva,
        station_name,
        count(*)        as n_stops,
        min(event_time) as first_seen_at,
        max(event_time) as last_seen_at
    from {{ ref('silver_stops') }}
    group by eva, station_name
),

stations as (
    select
        eva,
        max_by(station_name, n_stops) as station_name,
        count(*)                      as name_variants,
        sum(n_stops)                  as n_stops,
        min(first_seen_at)            as first_seen_at,
        max(last_seen_at)             as last_seen_at
    from names
    group by eva
)

select
    s.*,
    c.lat,
    c.lon
from stations as s
left join {{ ref('station_coordinates') }} as c on s.eva = c.eva
