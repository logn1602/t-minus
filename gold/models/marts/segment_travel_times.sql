-- ADR 0003, decision 6: one row per vehicle going from one station to the
-- next station of its trip, when the two are consecutive on a selected
-- pattern of its route and direction. travel_s is arrival to arrival, so it
-- includes the dwell at the from station. Repeats are already left out of the
-- vehicle's steps, so a berth move does not end a segment.
--
-- Not segments, and counted in gold_quality: pairs that skip a station or
-- leave the patterns (not adjacent), and pairs where the vehicle's trip_id
-- changes between the two stations (trip_changed).
--
-- coupled_duplicate: the coupled rule dropped the from arrival, so the same
-- train is already measured by the vehicle it was dropped for. The baseline
-- leaves these out so a coupled train counts once.
--
-- from_trip_start: the from arrival is the first of the trip, so travel_s
-- includes any layover there (Alewife to Davis has a median of 489 s against
-- about 130 s for a running segment). Arrivals cannot tell layover from
-- dwell, so the baseline leaves these out.
--
-- in_baseline (decision 7): the day is in the baseline, the route has no
-- modified service that day, and the segment is neither of the above.
with steps as (
    select * from {{ ref('int_vehicle_steps') }}
    where next_same_trip
),

coupled as (
    select service_date, vehicle_id, trip_id, stop_id, visit_index
    from {{ ref('coupled_pairs') }}
)

select
    s.service_date,
    s.snapshot_id,
    s.route_id,
    s.direction_id,
    s.branch,
    s.parent_station as from_station,
    s.parent_station_name as from_station_name,
    s.next_parent_station as to_station,
    s.next_parent_station_name as to_station_name,
    s.vehicle_id,
    s.trip_id,
    s.stop_id as from_stop_id,
    s.visit_index as from_visit_index,
    s.next_stop_id as to_stop_id,
    s.next_visit_index as to_visit_index,
    s.arrival_time as from_arrival_time,
    s.next_arrival_time as to_arrival_time,
    s.arrival_estimate as from_arrival_estimate,
    s.next_arrival_estimate as to_arrival_estimate,
    epoch(s.next_arrival_time) - epoch(s.arrival_time) as travel_s,
    {{ hour_of_week('s.arrival_time') }} as hour_of_week,
    c.vehicle_id is not null as coupled_duplicate,
    not s.prev_same_trip as from_trip_start,
    s.inferred or s.next_inferred as inferred_any,
    greatest(s.window_s, s.next_window_s) as max_window_s,
    d.in_baseline
        and not list_contains(d.modified_routes, s.route_id)
        and c.vehicle_id is null
        and s.prev_same_trip as in_baseline
from steps as s
join {{ ref('service_days') }} as d
    on d.service_date = s.service_date
join {{ ref('int_pattern_adjacency') }} as a
    on a.snapshot_id = s.snapshot_id
    and a.route_id = s.route_id
    and a.direction_id = s.direction_id
    and a.from_station = s.parent_station
    and a.to_station = s.next_parent_station
left join coupled as c
    on c.service_date = s.service_date
    and c.vehicle_id = s.vehicle_id
    and c.trip_id is not distinct from s.trip_id
    and c.stop_id = s.stop_id
    and c.visit_index = s.visit_index
order by s.service_date, s.route_id, s.direction_id, s.parent_station, s.next_parent_station,
    s.arrival_time, s.vehicle_id
