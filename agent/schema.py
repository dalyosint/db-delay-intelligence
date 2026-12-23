"""What the agent is allowed to query: the gold tables, described for an LLM.

Written by hand (not dumped from information_schema) so a small model knows what each
metric means. tests/test_agent_schema.py checks it against the dbt gold models.
"""

CATALOG = "workspace"
SCHEMA = "db_gold"

METRICS = """\
Shared metric columns (same meaning in every fact table):
  n_stops        number of scheduled stops
  n_canceled     stops that were canceled
  canceled_rate  n_canceled / n_stops (0..1)
  n_measured     non-canceled stops with a measured delay
  avg_delay_min  mean arrival/departure delay in minutes, canceled stops excluded
  p90_delay_min  90th percentile delay in minutes
  on_time_rate   share of measured stops with delay <= 5 min (0..1), the official DB definition"""

TABLES: dict[str, str] = {
    "dim_station": (
        "One row per station. eva (string, 8-digit station id, e.g. '08000207'), station_name, "
        "name_variants, n_stops (all-time), first_seen_at, last_seen_at, lat, lon (null if unknown)."
    ),
    "fct_station_daily": (
        "One row per station and day. service_date (date), eva, plus the shared metrics. "
        "Join dim_station on eva for names."
    ),
    "fct_train_type_daily": (
        "One row per train type and day. service_date, train_type (e.g. 'ICE', 'IC', 'RE', 'RB', 'S'), "
        "plus the shared metrics."
    ),
    "fct_station_weather_hourly": (
        "One row per station and local hour, only for the ~200 busiest stations that have weather. "
        "eva, hour_local (timestamp, Europe/Berlin), service_date, hour_of_day (0-23), temperature_c, "
        "precipitation_mm, wind_gust_kmh, weather_condition, weather_class "
        "('dry','rain','heavy_rain','snow','storm','thunderstorm','fog'), plus the shared metrics."
    ),
    "mart_delay_by_weather": (
        "One row per weather_class: n_station_hours plus the shared metrics. "
        "The quickest way to answer 'does weather affect delays'."
    ),
}


def schema_prompt() -> str:
    """The table guide put into the agent's system prompt."""
    lines = [f"Tables (all in {CATALOG}.{SCHEMA}; you may write just the table name):"]
    lines += [f"- {name}: {desc}" for name, desc in TABLES.items()]
    return "\n".join(lines) + "\n\n" + METRICS
