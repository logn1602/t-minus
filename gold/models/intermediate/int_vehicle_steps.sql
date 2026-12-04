-- Each vehicle's arrivals in order through the service day, repeats left
-- out, with the arrival before and after it whatever trip it is on.
-- next_same_trip and prev_same_trip say whether that neighbour is on the
-- same trip, route and direction. Coupled pair checks (decision 5) and
-- segments (decision 6) use it.
with arrivals as (
    select
        service_date,
        snapshot_id,
        vehicle_id,
        trip_id,
        route_id,
        direction_id,
        branch,
        stop_id,
        visit_index,
        parent_station,
        parent_station_name,
        arrival_time,
        arrival_estimate,
        window_s,
        inferred,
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
        lead(parent_station_name) over v as next_parent_station_name,
        lead(arrival_time) over v as next_arrival_time,
        lead(arrival_estimate) over v as next_arrival_estimate,
        lead(window_s) over v as next_window_s,
        lead(inferred) over v as next_inferred,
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
    snapshot_id,
    vehicle_id,
    trip_id,
    route_id,
    direction_id,
    branch,
    stop_id,
    visit_index,
    parent_station,
    parent_station_name,
    arrival_time,
    arrival_estimate,
    window_s,
    inferred,
    coalesce(
        next_trip_id = trip_id and next_route_id = route_id and next_direction_id = direction_id,
        false
    ) as next_same_trip,
    coalesce(
        next_trip_id <> trip_id and next_route_id = route_id and next_direction_id = direction_id,
        false
    ) as next_trip_changed,
    next_trip_id,
    next_stop_id,
    next_visit_index,
    next_parent_station,
    next_parent_station_name,
    next_arrival_time,
    next_arrival_estimate,
    next_window_s,
    next_inferred,
    coalesce(
        prev_trip_id = trip_id and prev_route_id = route_id and prev_direction_id = direction_id,
        false
    ) as prev_same_trip,
    prev_parent_station,
    prev_arrival_time
from steps
