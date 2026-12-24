-- A generic not_null test can't catch a row that's simply missing.
-- This test generates the expected continuous hourly sequence per
-- balancing authority and returns any hour that's absent from the fact
-- table. dbt fails the build if this query returns any rows.

with bounds as (
    select
        balancing_authority_code,
        min(period_ts) as min_period,
        max(period_ts) as max_period
    from {{ ref('fact_grid_hourly') }}
    group by 1
),

expected_hours as (
    select
        balancing_authority_code,
        explode(sequence(min_period, max_period, interval 1 hour)) as period_ts
    from bounds
),

actual_hours as (
    select distinct balancing_authority_code, period_ts
    from {{ ref('fact_grid_hourly') }}
)

select
    e.balancing_authority_code,
    e.period_ts as missing_period_ts
from expected_hours as e
left join actual_hours as a
    on e.balancing_authority_code = a.balancing_authority_code
    and e.period_ts = a.period_ts
where a.period_ts is null
    -- Only recent hours can still be healed by re-pulling. Older gaps are
    -- documented source outages (EIA returns no rows for them).
    and e.period_ts >= date_sub(current_date(), 7)
