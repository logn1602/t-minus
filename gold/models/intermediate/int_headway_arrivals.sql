-- ADR 0003, decision 5: the arrivals headways are measured between, in order
-- within each headway group (service date, station, route, direction,
-- branch). Only arrivals with a resolved branch, at a station on that branch,
-- that are not repeats.
--
-- An arrival less than or exactly coupled_s after the previous arrival in its
-- group, by another vehicle, is the same train reported twice (coupled cars
-- with their own vehicle ids): coupled is true and headways leave it out. The
-- previous arrival is the one right before it in the group, so a run of such
-- arrivals keeps only its first. Ties on arrival_time keep the lower vehicle_id.
with arrivals as (
    select
        service_date,
        snapshot_id,
        route_id,
        direction_id,
        branch,
        parent_station,
        parent_station_name,
        vehicle_id,
        trip_id,
        stop_id,
        visit_index,
        arrival_time,
        arrival_estimate,
        window_s,
        inferred,
        seq,
        stop_sequence
    from {{ ref('station_arrivals') }}
    where branch is not null and on_branch and not is_repeat
),

ordered as (
    select
        *,
        lag(vehicle_id) over grp as before_vehicle_id,
        lag(trip_id) over grp as before_trip_id,
        lag(stop_id) over grp as before_stop_id,
        lag(visit_index) over grp as before_visit_index,
        lag(arrival_time) over grp as before_arrival_time
    from arrivals
    window grp as (
        partition by service_date, parent_station, route_id, direction_id, branch
        order by arrival_time, vehicle_id, seq, stop_sequence
    )
)

select
    *,
    epoch(arrival_time) - epoch(before_arrival_time) as before_gap_s,
    coalesce(
        epoch(arrival_time) - epoch(before_arrival_time) <= {{ var('coupled_s') }}
        and vehicle_id <> before_vehicle_id,
        false
    ) as coupled
from ordered
