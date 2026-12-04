-- Each vehicle's arrivals in order through the service day, repeats left
-- out, with the arrival before and after it. next_same_trip and
-- prev_same_trip say whether that neighbour is on the same trip, route and
-- direction. Coupled pair checks (decision 5) and segments (decision 6) use it.
with arrivals as (
    select
        service_date,
        vehicle_id,
        trip_id,
        route_id,
        direction_id,
        stop_id,
        visit_index,
        parent_station,
        arrival_time,
        seq,
        stop_sequence
    from {{ ref('station_arrivals') }}
    where not is_repeat
),

steps as (
    select
        *,
        lead(trip_id) over v as next_trip_id,
        lead(route_id) over v as next_route_id,
        lead(direction_id) over v as next_direction_id,
        lead(stop_id) over v as next_stop_id,
        lead(visit_index) over v as next_visit_index,
        lead(parent_station) over v as next_parent_station,
        lead(arrival_time) over v as next_arrival_time,
        lag(trip_id) over v as prev_trip_id,
        lag(route_id) over v as prev_route_id,
        lag(direction_id) over v as prev_direction_id,
        lag(parent_station) over v as prev_parent_station,
        lag(arrival_time) over v as prev_arrival_time
    from arrivals
    window v as (
        partition by service_date, vehicle_id
        order by arrival_time, seq, stop_sequence
    )
)

select
    service_date,
    vehicle_id,
    trip_id,
    route_id,
    direction_id,
    stop_id,
    visit_index,
    parent_station,
    arrival_time,
    coalesce(
        next_trip_id = trip_id and next_route_id = route_id and next_direction_id = direction_id,
        false
    ) as next_same_trip,
    next_stop_id,
    next_visit_index,
    next_parent_station,
    next_arrival_time,
    coalesce(
        prev_trip_id = trip_id and prev_route_id = route_id and prev_direction_id = direction_id,
        false
    ) as prev_same_trip,
    prev_parent_station,
    prev_arrival_time
from steps
