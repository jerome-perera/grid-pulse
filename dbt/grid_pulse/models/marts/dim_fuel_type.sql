with codes as (
    select distinct fuel_type_code from {{ ref('stg_fuel_type_hourly') }}
)

select
    fuel_type_code,
    case fuel_type_code
        when 'SUN' then 'Solar'
        when 'WND' then 'Wind'
        when 'WAT' then 'Hydro'
        when 'NUC' then 'Nuclear'
        when 'NG'  then 'Natural Gas'
        when 'COL' then 'Coal'
        when 'OIL' then 'Petroleum'
        when 'OTH' then 'Other'
        else fuel_type_code
    end                                             as fuel_type_name,
    fuel_type_code in ('SUN', 'WND', 'WAT')          as is_renewable
from codes
