-- Grain: one row per (balancing_authority_code, period_ts).
with demand as (
    select balancing_authority_code, period_ts, demand_mwh
    from {{ ref('stg_region_hourly') }}
    where demand_type = 'D'  -- actual demand, not day-ahead forecast
),

generation as (
    select
        balancing_authority_code,
        period_ts,
        sum(generation_mwh)                                                  as total_generation_mwh,
        sum(case when ft.is_renewable then generation_mwh else 0 end)        as renewable_generation_mwh
    from {{ ref('stg_fuel_type_hourly') }} as f
    left join {{ ref('dim_fuel_type') }} as ft
        on f.fuel_type_code = ft.fuel_type_code
    group by 1, 2
),

net_interchange as (
    select
        from_balancing_authority_code as balancing_authority_code,
        period_ts,
        sum(interchange_mwh) * -1 as net_interchange_mwh  -- positive from_ba = exporting
    from {{ ref('stg_interchange_hourly') }}
    group by 1, 2
)

select
    coalesce(d.balancing_authority_code, g.balancing_authority_code, i.balancing_authority_code)
                                                as balancing_authority_code,
    coalesce(d.period_ts, g.period_ts, i.period_ts)
                                                as period_ts,
    date(coalesce(d.period_ts, g.period_ts, i.period_ts))
                                                as calendar_date,
    d.demand_mwh,
    g.total_generation_mwh,
    g.renewable_generation_mwh,
    i.net_interchange_mwh,
    g.total_generation_mwh - d.demand_mwh      as reserve_mwh
from demand as d
full outer join generation as g
    on d.balancing_authority_code = g.balancing_authority_code
    and d.period_ts = g.period_ts
full outer join net_interchange as i
    on coalesce(d.balancing_authority_code, g.balancing_authority_code) = i.balancing_authority_code
    and coalesce(d.period_ts, g.period_ts) = i.period_ts
