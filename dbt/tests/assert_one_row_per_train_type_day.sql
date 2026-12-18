-- fct_train_type_daily must have exactly one row per (service_date, train_type).
select
    service_date,
    train_type,
    count(*) as n
from {{ ref('fct_train_type_daily') }}
group by service_date, train_type
having count(*) > 1
