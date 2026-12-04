-- ADR 0003, decision 5: one row per kept arrival that has an earlier kept
-- arrival in its headway group (service date, station, route, direction,
-- branch); headway_s is the time since that earlier arrival. Arrivals the
-- coupled rule drops (coupled_pairs) are not kept, so the headway after
-- a coupled pair is measured from the first of the two.
--
-- spans_excluded: a train left out of the groups because its branch is
-- unresolved (trunk_only or conflict) arrived at this station, route and
-- direction after the previous arrival and no later than this one. It ran,
-- so the headway is too long; it stays here but the baseline leaves it out.
-- The station is on this group's branch by construction. A Red train seen
-- only north of JFK flags the spanning headway in both branch groups.
--
-- in_baseline (decision 7): the day is in the baseline, the route has no
-- modified service that day, and the headway does not span an excluded train.
with kept as (
    select * from {{ ref('int_headway_arrivals') }}
    where not coupled
),

measured as (
    select
        *,
        lag(vehicle_id) over grp as prev_vehicle_id,
        lag(trip_id) over grp as prev_trip_id,
        lag(stop_id) over grp as prev_stop_id,
        lag(arrival_time) over grp as prev_arrival_time,
        lag(arrival_estimate) over grp as prev_arrival_estimate,
        lag(window_s) over grp as prev_window_s,
        lag(inferred) over grp as prev_inferred
    from kept
    window grp as (
        partition by service_date, parent_station, route_id, direction_id, branch
        order by arrival_time, vehicle_id, seq, stop_sequence
    )
),

unresolved as (
    select service_date, parent_station, route_id, direction_id, vehicle_id, arrival_time
    from {{ ref('station_arrivals') }}
    where branch_unresolved in ('trunk_only', 'conflict') and not is_repeat
),

spans as (
    select
        h.service_date,
        h.vehicle_id,
        h.trip_id,
        h.stop_id,
        h.visit_index,
        list(u.vehicle_id order by u.arrival_time, u.vehicle_id) as spanned_vehicle_ids
    from measured as h
    join unresolved as u
        on u.service_date = h.service_date
        and u.parent_station = h.parent_station
        and u.route_id = h.route_id
        and u.direction_id = h.direction_id
        and u.arrival_time > h.prev_arrival_time
        and u.arrival_time <= h.arrival_time
    group by all
)

select
    h.service_date,
    h.snapshot_id,
    h.route_id,
    h.direction_id,
    h.branch,
    h.parent_station,
    h.parent_station_name,
    h.vehicle_id,
    h.trip_id,
    h.stop_id,
    h.visit_index,
    h.arrival_time,
    h.arrival_estimate,
    h.prev_vehicle_id,
    h.prev_trip_id,
    h.prev_stop_id,
    h.prev_arrival_time,
    h.prev_arrival_estimate,
    epoch(h.arrival_time) - epoch(h.prev_arrival_time) as headway_s,
    {{ hour_of_week('h.arrival_time') }} as hour_of_week,
    s.spanned_vehicle_ids is not null as spans_excluded,
    coalesce(s.spanned_vehicle_ids, []::varchar[]) as spanned_vehicle_ids,
    h.inferred or h.prev_inferred as inferred_any,
    greatest(h.window_s, h.prev_window_s) as max_window_s,
    d.in_baseline
        and not list_contains(d.modified_routes, h.route_id)
        and s.spanned_vehicle_ids is null as in_baseline
from measured as h
join {{ ref('service_days') }} as d
    on d.service_date = h.service_date
left join spans as s
    on s.service_date = h.service_date
    and s.vehicle_id = h.vehicle_id
    and s.trip_id is not distinct from h.trip_id
    and s.stop_id = h.stop_id
    and s.visit_index = h.visit_index
where h.prev_arrival_time is not null
order by h.service_date, h.parent_station, h.route_id, h.direction_id, h.branch,
    h.arrival_time, h.vehicle_id
