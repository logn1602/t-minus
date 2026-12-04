-- Selected route patterns (one row per branch and direction) with their
-- parent stations in order, one partition per snapshot.
select
    snapshot as snapshot_id,
    route_id,
    direction_id,
    route_pattern_id,
    route_pattern_name,
    typicality,
    selected_by,
    parent_station_ids
from {{ source('reference', 'route_stop_order') }}
