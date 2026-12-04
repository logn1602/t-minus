-- GTFS stops with their parent station, one partition per snapshot.
select
    snapshot as snapshot_id,
    stop_id,
    stop_name,
    location_type,
    parent_station,
    parent_station_name,
    platform_code,
    platform_name
from {{ source('reference', 'stops') }}
