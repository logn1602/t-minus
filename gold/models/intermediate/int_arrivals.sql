-- Silver arrivals on complete days, mapped to parent stations in the day's
-- snapshot, with the arrival time estimate and repeats flagged.
--
-- ADR 0003, decision 1: arrival_time is event_time (the first STOPPED_AT
-- report) for an observed arrival, and prev_time (the last report before it)
-- for an inferred one, whose window also covers the dwell and the departure.
-- Decision 4: an arrival is a repeat when the same vehicle's previous arrival,
-- on the same trip, was at the same station (moving between berths).
with arrivals as (
    select
        e.service_date,
        d.snapshot_id,
        e.vehicle_id,
        e.route_id,
        e.direction_id,
        e.trip_id,
        e.stop_id,
        e.stop_sequence,
        e.visit_index,
        s.parent_station,
        s.parent_station_name,
        case when e.inferred then e.prev_time else e.event_time end as arrival_time,
        case when e.inferred then 'prev_time' else 'event_time' end as arrival_estimate,
        epoch(e.event_time) - epoch(e.prev_time) as window_s,
        e.inferred,
        e.event_time,
        e.prev_time,
        e.received_at,
        e.conn,
        e.seq
    from {{ ref('stg_stop_events') }} as e
    join {{ ref('int_service_date_snapshot') }} as d
        on d.service_date = e.service_date and d.complete
    left join {{ ref('stg_stops') }} as s
        on s.snapshot_id = d.snapshot_id and s.stop_id = e.stop_id
    where e.event_type = 'arrival'
)

select
    *,
    coalesce(
        lag(parent_station) over vehicle = parent_station
        and lag(trip_id) over vehicle is not distinct from trip_id,
        false
    ) as is_repeat
from arrivals
window vehicle as (
    partition by service_date, vehicle_id
    order by arrival_time, seq, stop_sequence
)
