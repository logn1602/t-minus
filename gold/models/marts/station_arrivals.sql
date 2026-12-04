-- Silver arrivals on complete days at their parent station, with the branch
-- of their trip and the arrival time estimate (ADR 0003, decisions 1, 3, 4).
-- One row per silver arrival; on_branch says whether the station is on the
-- trip's branch pattern. Headways and segments use arrivals that are on their
-- branch and not repeats.
select
    a.service_date,
    a.snapshot_id,
    a.vehicle_id,
    a.route_id,
    a.direction_id,
    a.trip_id,
    b.branch,
    b.branch_unresolved,
    a.stop_id,
    a.stop_sequence,
    a.visit_index,
    a.parent_station,
    a.parent_station_name,
    coalesce(list_contains(p.parent_station_ids, a.parent_station), false) as on_branch,
    a.arrival_time,
    a.arrival_estimate,
    a.window_s,
    a.inferred,
    a.is_repeat,
    a.event_time,
    a.prev_time,
    a.received_at,
    a.conn,
    a.seq
from {{ ref('int_arrivals') }} as a
left join {{ ref('int_trip_branch') }} as b
    on b.service_date = a.service_date
    and b.vehicle_id = a.vehicle_id
    and b.trip_id is not distinct from a.trip_id
    and b.route_id is not distinct from a.route_id
    and b.direction_id is not distinct from a.direction_id
left join {{ ref('stg_route_stop_order') }} as p
    on p.snapshot_id = a.snapshot_id and p.route_pattern_id = b.branch
order by a.service_date, a.arrival_time, a.vehicle_id, a.seq, a.stop_sequence
