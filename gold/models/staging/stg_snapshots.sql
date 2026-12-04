-- One row per kept GTFS snapshot, from its snapshot.json. The snapshot id is
-- the directory name (processing/gtfs_snapshots.py). fetched_at keeps its
-- UTC offset, so the value does not depend on the session time zone.
select
    regexp_extract(filename, '([^/\\]+)[/\\]snapshot\.json$', 1) as snapshot_id,
    json_extract_string(content, '$.url') as url,
    cast(json_extract_string(content, '$.fetched_at') as timestamptz) as fetched_at,
    strptime(json_extract_string(content, '$.feed_info.feed_start_date'), '%Y%m%d')::date as feed_start_date,
    strptime(json_extract_string(content, '$.feed_info.feed_end_date'), '%Y%m%d')::date as feed_end_date,
    json_extract_string(content, '$.feed_info.feed_version') as feed_version
from {{ source('reference', 'snapshots') }}
