with source as (
    select * from {{ source('silver', 'fuel_type_hourly') }}
)

select
    respondent          as balancing_authority_code,
    period               as period_ts,
    fueltype             as fuel_type_code,
    value                as generation_mwh,
    year,
    month
from source
