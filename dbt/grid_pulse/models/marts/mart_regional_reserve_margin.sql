-- Daily reserve margin per balancing authority: how much generation
-- capacity exists above demand. A shrinking margin over time in a given
-- region is the signal that matters for data-center-driven capacity risk.
select
    balancing_authority_code,
    calendar_date,
    avg(demand_mwh)                                        as avg_demand_mwh,
    avg(total_generation_mwh)                               as avg_generation_mwh,
    avg(reserve_mwh)                                         as avg_reserve_mwh,
    avg(reserve_mwh) / nullif(avg(demand_mwh), 0)            as reserve_margin_pct
from {{ ref('fact_grid_hourly') }}
-- Some balancing authorities (e.g. SEPA, GRID) report generation but no demand,
-- so a reserve margin is undefined for them.
where demand_mwh is not null
group by 1, 2
