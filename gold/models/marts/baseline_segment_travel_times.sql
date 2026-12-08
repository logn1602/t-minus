-- ADR 0003, decisions 7 and 8: the first baseline of segment travel times
-- per route, direction, station pair and hour of week of the from arrival
-- (Boston clock, Monday 00:00 is 0), from the segments marked in_baseline:
-- days in the baseline, routes without modified service that day, no coupled
-- duplicates (a coupled train counts once), no segments from a pattern origin
-- (they can include the layover) or from a holding point, and none over the
-- duration bound. n and n_days show how thin a cell is; n_linked and
-- n_trip_start how much of it is linked across a trip_id change or starts a
-- trip away from an origin.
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
    count(*) filter (where linked_by_departure) as n_linked,
    count(*) filter (where from_trip_start) as n_trip_start,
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
