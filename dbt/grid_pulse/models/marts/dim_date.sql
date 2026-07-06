with observed_dates as (
    select distinct date(period_ts) as calendar_date from {{ ref('stg_region_hourly') }}
)

select
    calendar_date,
    year(calendar_date)                      as year,
    month(calendar_date)                     as month,
    day(calendar_date)                       as day_of_month,
    dayofweek(calendar_date)                 as day_of_week,
    dayofweek(calendar_date) in (1, 7)       as is_weekend,
    quarter(calendar_date)                   as quarter
from observed_dates
