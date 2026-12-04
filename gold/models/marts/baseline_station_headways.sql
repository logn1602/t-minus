-- ADR 0003, decisions 7 and 8: the first baseline of headways per station,
-- route, direction, branch and hour of week (Boston clock, Monday 00:00 is
-- 0), from the headways marked in_baseline: days in the baseline, routes
-- without modified service that day, and no spanned excluded train.
-- n and n_days show how thin a cell is.
with samples as (
    select * from {{ ref('headways') }}
    where in_baseline
)

select
    route_id,
    direction_id,
    branch,
    parent_station,
    arg_max(parent_station_name, service_date) as parent_station_name,
    hour_of_week,
    count(*) as n,
    count(distinct service_date) as n_days,
    count(*) filter (where inferred_any) as n_inferred,
    quantile_cont(headway_s, 0.10) as p10,
    quantile_cont(headway_s, 0.25) as p25,
    quantile_cont(headway_s, 0.50) as p50,
    quantile_cont(headway_s, 0.75) as p75,
    quantile_cont(headway_s, 0.90) as p90,
    avg(headway_s) as mean,
    min(service_date) as first_date,
    max(service_date) as last_date
from samples
group by route_id, direction_id, branch, parent_station, hour_of_week
order by route_id, direction_id, branch, parent_station, hour_of_week
