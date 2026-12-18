{# Shared delay KPIs for the gold facts. "On time" follows DB's rule: less than 6 minutes late.
   Canceled stops and stops without a known delay are left out of the on-time rate. #}
{% macro delay_metrics() %}
    count(*)                                                      as n_stops,
    count_if(is_canceled)                                         as n_canceled,
    round(count_if(is_canceled) / count(*), 4)                    as canceled_rate,
    count_if(not is_canceled and delay_min is not null)           as n_measured,
    round(avg(case when not is_canceled then delay_min end), 2)   as avg_delay_min,
    percentile_approx(case when not is_canceled then delay_min end, 0.9) as p90_delay_min,
    round(
        count_if(not is_canceled and delay_min <= 5)
        / nullif(count_if(not is_canceled and delay_min is not null), 0), 4
    )                                                             as on_time_rate
{% endmacro %}
