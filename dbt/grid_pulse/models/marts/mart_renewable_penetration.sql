-- Daily % of generation coming from renewables, per balancing authority.
select
    balancing_authority_code,
    calendar_date,
    sum(renewable_generation_mwh)                                    as renewable_generation_mwh,
    sum(total_generation_mwh)                                         as total_generation_mwh,
    sum(renewable_generation_mwh) / nullif(sum(total_generation_mwh), 0)
                                                                       as renewable_penetration_pct
from {{ ref('fact_grid_hourly') }}
group by 1, 2
