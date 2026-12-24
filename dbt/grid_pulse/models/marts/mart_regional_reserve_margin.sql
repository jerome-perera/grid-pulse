-- Daily reserve margin per balancing authority: how much generation
-- capacity exists above demand. A shrinking margin over time in a given
-- region is the signal that matters for data-center-driven capacity risk.
select
    balancing_authority_code,
    calendar_date,
    avg(demand_mwh) as avg_demand_mwh,
    avg(total_generation_mwh) as avg_generation_mwh,
    avg(reserve_mwh) as avg_reserve_mwh,
    avg(reserve_mwh) / nullif(avg(demand_mwh), 0) as reserve_margin_pct
from {{ ref('fact_grid_hourly') }}
-- Reserve margin needs both series. Some authorities report only one (e.g.
-- SEPA has no demand), and the fuel feed can lag the demand feed.
where
    demand_mwh is not null
    and total_generation_mwh is not null
group by 1, 2
