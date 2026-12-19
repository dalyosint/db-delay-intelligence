-- Hourly weather per station (top stations only), in German local time, with a weather class.
with raw as (
    select * from read_files('{{ var("weather_path") }}', format => 'parquet')
),

local_time as (
    select
        *,
        -- Stop times are German wall-clock time without zone: convert weather to match.
        cast(from_utc_timestamp(timestamp_utc, 'Europe/Berlin') as timestamp_ntz) as hour_local
    from raw
)

select
    eva,
    hour_local,
    timestamp_utc,
    temperature       as temperature_c,
    precipitation     as precipitation_mm,
    wind_speed        as wind_speed_kmh,
    wind_gust_speed   as wind_gust_kmh,
    cloud_cover       as cloud_cover_pct,
    relative_humidity as relative_humidity_pct,
    visibility        as visibility_m,
    sunshine          as sunshine_min,
    condition         as weather_condition,
    case
        when condition in ('thunderstorm', 'hail') then 'thunderstorm'
        when condition in ('snow', 'sleet') then 'snow'
        when wind_gust_speed >= 62 then 'storm'            -- Beaufort 8 (gale) and above
        when precipitation >= 2.5 then 'heavy_rain'        -- mm in one hour
        when condition = 'rain' or precipitation > 0 then 'rain'
        when condition = 'fog' then 'fog'
        else 'dry'
    end               as weather_class,
    weather_lat,
    weather_lon,
    month             as source_month
from local_time
-- When clocks go back, 02:00-03:00 local happens twice: keep the first.
qualify row_number() over (partition by eva, hour_local order by timestamp_utc) = 1
