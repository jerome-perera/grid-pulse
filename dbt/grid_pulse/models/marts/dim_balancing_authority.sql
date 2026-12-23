-- One row per balancing authority observed across any of the three feeds.
with codes as (
    select distinct balancing_authority_code from {{ ref('stg_region_hourly') }}
    union distinct
    select distinct balancing_authority_code from {{ ref('stg_fuel_type_hourly') }}
    union distinct
    select distinct from_balancing_authority_code as balancing_authority_code
    from {{ ref('stg_interchange_hourly') }}
    union distinct
    select distinct to_balancing_authority_code as balancing_authority_code
    from {{ ref('stg_interchange_hourly') }}
)

select
    c.balancing_authority_code,
    coalesce(ref.balancing_authority_name, c.balancing_authority_code) as balancing_authority_name,
    ref.region
from codes as c
left join {{ ref('ba_reference') }} as ref
    on c.balancing_authority_code = ref.balancing_authority_code
where c.balancing_authority_code is not null
