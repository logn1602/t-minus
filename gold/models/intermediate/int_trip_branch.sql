-- ADR 0003, decision 3: the branch of each trip run (service date, vehicle,
-- trip, route, direction). Take the stations it arrived at that lie on any
-- selected pattern of its route and direction; the branch is the one pattern
-- containing all of them. Otherwise branch is null and branch_unresolved says
-- why: trunk_only (several patterns fit, e.g. a Red train only seen north of
-- JFK), conflict (none fits) or off_pattern (no such station at all).
with patterns as (
    select snapshot_id, route_id, direction_id, route_pattern_id, parent_station_ids
    from {{ ref('stg_route_stop_order') }}
),

pattern_stations as (
    select distinct snapshot_id, route_id, direction_id, unnest(parent_station_ids) as parent_station
    from patterns
),

runs as (
    select
        a.service_date,
        a.snapshot_id,
        a.vehicle_id,
        a.trip_id,
        a.route_id,
        a.direction_id,
        coalesce(
            list_sort(list_distinct(list(ps.parent_station) filter (where ps.parent_station is not null))),
            []
        ) as stations
    from {{ ref('int_arrivals') }} as a
    left join pattern_stations as ps
        on ps.snapshot_id = a.snapshot_id
        and ps.route_id = a.route_id
        and ps.direction_id = a.direction_id
        and ps.parent_station = a.parent_station
    group by all
),

fits as (
    select
        r.service_date,
        r.vehicle_id,
        r.trip_id,
        r.route_id,
        r.direction_id,
        count(p.route_pattern_id) as n_fit,
        min(p.route_pattern_id) as only_fit
    from runs as r
    left join patterns as p
        on p.snapshot_id = r.snapshot_id
        and p.route_id = r.route_id
        and p.direction_id = r.direction_id
        and len(r.stations) > 0
        and list_has_all(p.parent_station_ids, r.stations)
    group by all
)

select
    r.service_date,
    r.snapshot_id,
    r.vehicle_id,
    r.trip_id,
    r.route_id,
    r.direction_id,
    r.stations,
    f.n_fit,
    case when f.n_fit = 1 then f.only_fit end as branch,
    case
        when len(r.stations) = 0 then 'off_pattern'
        when f.n_fit = 0 then 'conflict'
        when f.n_fit > 1 then 'trunk_only'
    end as branch_unresolved
from runs as r
join fits as f
    on f.service_date = r.service_date
    and f.vehicle_id = r.vehicle_id
    and f.trip_id is not distinct from r.trip_id
    and f.route_id is not distinct from r.route_id
    and f.direction_id is not distinct from r.direction_id
