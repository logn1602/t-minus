-- One row per silver service date. complete is false when bronze does not
-- cover the whole 04:00 to 04:00 window (collection started or ended inside it).
select
    cast(json_extract_string(content, '$.service_date') as date) as service_date,
    cast(json_extract(content, '$.complete') as boolean) as complete
from {{ source('silver', 'stop_events_quality') }}
