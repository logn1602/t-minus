-- Silver stop events as written by processing/build_silver.py (ADR 0001).
select
    service_date,
    event_type,
    vehicle_id,
    route_id,
    direction_id,
    trip_id,
    stop_id,
    stop_sequence,
    visit_index,
    event_time,
    prev_time,
    inferred,
    received_at,
    conn,
    seq
from {{ source('silver', 'stop_events') }}
