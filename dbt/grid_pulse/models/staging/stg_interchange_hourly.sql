with source as (
    select * from {{ source('silver', 'interchange_hourly') }}
)

select
    fromba               as from_balancing_authority_code,
    toba                 as to_balancing_authority_code,
    period               as period_ts,
    value                as interchange_mwh,
    year,
    month
from source
