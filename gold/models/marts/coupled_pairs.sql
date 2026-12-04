-- ADR 0003, decision 5: every arrival the coupled rule drops, with the
-- arrival it was dropped for (the kept_ columns) and a check that the two
-- vehicles really travel together. The rule drops the arrival either way;
-- persistent says whether the check confirmed it, and persistence says how:
--
--   same_trip         the two arrivals share a trip_id
--   next_station      the kept vehicle also arrives within coupled_s of the
--                     dropped vehicle at the dropped vehicle's next station
--   previous_station  the same at its previous station
--   apart             neither: the two are not together at either neighbour
--   no_other_arrival  the dropped vehicle has no other arrival that day
--
-- Next and previous follow the vehicle, not the trip: on some days Green
-- trips added in real time get a new trip_id at every station.
with dropped as (
    select * from {{ ref('int_headway_arrivals') }}
    where coupled
),

neighbours as (
    select
        d.*,
        s.next_parent_station,
        s.next_arrival_time,
        s.prev_parent_station,
        s.prev_arrival_time
    from dropped as d
    join {{ ref('int_vehicle_steps') }} as s
        on s.service_date = d.service_date
        and s.vehicle_id = d.vehicle_id
        and s.trip_id is not distinct from d.trip_id
        and s.stop_id = d.stop_id
        and s.visit_index = d.visit_index
),

checked as (
    select
        n.*,
        (
            select min(abs(epoch(a.arrival_time) - epoch(n.next_arrival_time)))
            from {{ ref('station_arrivals') }} as a
            where a.service_date = n.service_date
                and a.vehicle_id = n.before_vehicle_id
                and a.parent_station = n.next_parent_station
        ) as next_gap_s,
        (
            select min(abs(epoch(a.arrival_time) - epoch(n.prev_arrival_time)))
            from {{ ref('station_arrivals') }} as a
            where a.service_date = n.service_date
                and a.vehicle_id = n.before_vehicle_id
                and a.parent_station = n.prev_parent_station
        ) as prev_gap_s
    from neighbours as n
),

judged as (
    select
        *,
        case
            when trip_id = before_trip_id then 'same_trip'
            when next_gap_s <= {{ var('coupled_s') }} then 'next_station'
            when prev_gap_s <= {{ var('coupled_s') }} then 'previous_station'
            when next_parent_station is null and prev_parent_station is null then 'no_other_arrival'
            else 'apart'
        end as persistence
    from checked
)

select
    service_date,
    snapshot_id,
    route_id,
    direction_id,
    branch,
    parent_station,
    parent_station_name,
    before_vehicle_id as kept_vehicle_id,
    before_trip_id as kept_trip_id,
    before_stop_id as kept_stop_id,
    before_visit_index as kept_visit_index,
    before_arrival_time as kept_arrival_time,
    vehicle_id,
    trip_id,
    stop_id,
    visit_index,
    arrival_time,
    before_gap_s as gap_s,
    next_parent_station as next_station,
    next_gap_s,
    prev_parent_station as prev_station,
    prev_gap_s,
    persistence,
    persistence in ('same_trip', 'next_station', 'previous_station') as persistent
from judged
order by service_date, parent_station, route_id, direction_id, branch, arrival_time, vehicle_id
