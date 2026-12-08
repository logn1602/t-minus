-- ADR 0003, decision 6: every pair of consecutive non-repeat arrivals of one
-- vehicle on the same route and direction whose stations are consecutive on
-- a selected pattern, on the same trip or not. segment_travel_times keeps
-- the pairs that are segments: same_trip or linked_by_departure.
--
-- linked_by_departure: the trip_id changes between the two arrivals, and
-- silver has a departure of the vehicle from the from station (any of its
-- stop_ids) after the from arrival and no later than the to arrival. Silver
-- only emits a departure when it saw the vehicle leave with no chain break
-- (ADR 0001, rules 5 and 7), so the departure shows the vehicle went on from
-- one station to the next. Its time is not used: travel_s stays arrival to
-- arrival. Pairs with a trip change and no such departure are not segments.
--
-- coupled_duplicate: the coupled rule dropped the from arrival, so the same
-- train is already measured by the vehicle it was dropped for.
--
-- from_pattern_origin: the from station is the first station of a selected
-- pattern of the route and direction, in the day's snapshot.
--
-- from_trip_start: the from arrival is the first of its trip.
--
-- implausible_duration: travel_s is over max_segment_s, too long for a run
-- between two adjacent stations.
--
-- in_pool: the day is in the baseline, the route has no modified service that
-- day, and the pair is not a coupled duplicate.
with steps as (
    select * from {{ ref('int_vehicle_steps') }}
    where next_same_trip or next_trip_changed
),

departures as (
    select e.service_date, e.vehicle_id, s.parent_station, e.event_time
    from {{ ref('stg_stop_events') }} as e
    join {{ ref('int_service_date_snapshot') }} as d
        on d.service_date = e.service_date and d.complete
    join {{ ref('stg_stops') }} as s
        on s.snapshot_id = d.snapshot_id and s.stop_id = e.stop_id
    where e.event_type = 'departure'
),

coupled as (
    select service_date, vehicle_id, trip_id, stop_id, visit_index
    from {{ ref('coupled_pairs') }}
),

origins as (
    select distinct snapshot_id, route_id, direction_id, parent_station_ids[1] as station
    from {{ ref('stg_route_stop_order') }}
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
    s.next_trip_id as to_trip_id,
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
    s.next_same_trip as same_trip,
    s.next_trip_changed and exists (
        select 1
        from departures as x
        where x.service_date = s.service_date
            and x.vehicle_id = s.vehicle_id
            and x.parent_station = s.parent_station
            and x.event_time > s.arrival_time
            and x.event_time <= s.next_arrival_time
    ) as linked_by_departure,
    c.vehicle_id is not null as coupled_duplicate,
    o.station is not null as from_pattern_origin,
    not s.prev_same_trip as from_trip_start,
    epoch(s.next_arrival_time) - epoch(s.arrival_time) > {{ var('max_segment_s') }} as implausible_duration,
    s.inferred or s.next_inferred as inferred_any,
    greatest(s.window_s, s.next_window_s) as max_window_s,
    d.in_baseline
        and not list_contains(d.modified_routes, s.route_id)
        and c.vehicle_id is null as in_pool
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
left join origins as o
    on o.snapshot_id = s.snapshot_id
    and o.route_id = s.route_id
    and o.direction_id = s.direction_id
    and o.station = s.parent_station
