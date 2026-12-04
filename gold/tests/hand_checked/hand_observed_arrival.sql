-- ADR 0003, decision 1: an observed arrival takes event_time.
-- Silver: R-548CE8AC, trip 77871058, stop 70075 (Park Street, Red
-- southbound), prev_time 11:57:11, event_time 11:57:49, not inferred.
select
    'place-pktrm' as parent_station,
    timestamptz '2026-11-30 11:57:49+00' as arrival_time,
    'event_time' as arrival_estimate,
    38.0 as window_s,
    false as inferred,
    false as is_repeat
except
select parent_station, arrival_time, arrival_estimate, window_s, inferred, is_repeat
from {{ ref('station_arrivals') }}
where service_date = '2026-11-30'
    and vehicle_id = 'R-548CE8AC' and trip_id = '77871058' and stop_id = '70075'
