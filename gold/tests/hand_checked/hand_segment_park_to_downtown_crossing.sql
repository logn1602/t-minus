-- ADR 0003, decision 6: Park Street to Downtown Crossing, Red southbound.
-- Silver: R-548CE8AC, trip 77871058, arrives at Park Street (70075) at
-- 11:57:49 and next at Downtown Crossing (70077) at 11:59:25: 96 s. It is
-- the trip's 10th arrival, so not a trip start, and goes in the baseline.
select
    'place-dwnxg' as to_station,
    '70077' as to_stop_id,
    96.0 as travel_s,
    6 as hour_of_week,
    false as from_trip_start,
    false as coupled_duplicate,
    true as in_baseline
except
select to_station, to_stop_id, travel_s, hour_of_week, from_trip_start, coupled_duplicate, in_baseline
from {{ ref('segment_travel_times') }}
where service_date = '2026-11-30' and vehicle_id = 'R-548CE8AC' and trip_id = '77871058'
    and from_station = 'place-pktrm'
