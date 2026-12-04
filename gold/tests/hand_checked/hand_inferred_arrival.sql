-- ADR 0003, decision 1: an inferred arrival takes prev_time.
-- Silver: R-548CF0D6, trip 77871406, stop 70071 (Kendall/MIT), inferred,
-- prev_time 16:04:48, event_time 16:06:35, a 107 s window.
select
    'place-knncl' as parent_station,
    timestamptz '2026-11-30 16:04:48+00' as arrival_time,
    'prev_time' as arrival_estimate,
    107.0 as window_s,
    true as inferred
except
select parent_station, arrival_time, arrival_estimate, window_s, inferred
from {{ ref('station_arrivals') }}
where service_date = '2026-11-30'
    and vehicle_id = 'R-548CF0D6' and trip_id = '77871406' and stop_id = '70071'
