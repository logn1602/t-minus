-- Light rail and subway services running on each date, with their schedule
-- typicality (1 typical, 3 holiday, 4 planned modified service), per snapshot.
select
    snapshot as snapshot_id,
    service_date,
    route_id,
    service_id,
    service_description,
    typicality
from {{ source('reference', 'service_days') }}
