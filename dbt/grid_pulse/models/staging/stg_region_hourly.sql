-- Thin cleanup layer over the silver Delta table: rename to business-friendly
-- columns and cast types. No business logic lives here.
with source as (
    select * from {{ source('silver', 'region_hourly') }}
)

select
    respondent          as balancing_authority_code,
    period               as period_ts,
    type                 as demand_type,          -- e.g. D (demand), DF (day-ahead forecast)
    value                as demand_mwh,
    year,
    month
from source
