-- ADR 0003, decisions 7 and 8: the first baseline of segment travel times
-- per route, direction, station pair and hour of week of the from arrival
-- (Boston clock, Monday 00:00 is 0), from the segments marked in_baseline:
-- days in the baseline, routes without modified service that day, no coupled
-- duplicates (a coupled train counts once) and no segments from the first
-- arrival of a trip (they include the layover). n and n_days show how thin
-- a cell is.
with samples as (
    select * from {{ ref('segment_travel_times') }}
    where in_baseline
)

select
    route_id,
    direction_id,
    from_station,
    arg_max(from_station_name, service_date) as from_station_name,
    to_station,
    arg_max(to_station_name, service_date) as to_station_name,
    hour_of_week,
    count(*) as n,
    count(distinct service_date) as n_days,
    count(*) filter (where inferred_any) as n_inferred,
    quantile_cont(travel_s, 0.10) as p10,
    quantile_cont(travel_s, 0.25) as p25,
    quantile_cont(travel_s, 0.50) as p50,
    quantile_cont(travel_s, 0.75) as p75,
    quantile_cont(travel_s, 0.90) as p90,
    avg(travel_s) as mean,
    min(service_date) as first_date,
    max(service_date) as last_date
from samples
group by route_id, direction_id, from_station, to_station, hour_of_week
order by route_id, direction_id, from_station, to_station, hour_of_week
