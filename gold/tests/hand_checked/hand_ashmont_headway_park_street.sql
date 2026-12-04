-- ADR 0003, decision 5: an Ashmont headway at Park Street, southbound.
-- Silver, Red direction 0 arrivals at Park Street: R-548CF0E2 (Ashmont,
-- trip 77871052) 11:50:10, R-548CF0D6 (Braintree) 11:55:17, R-548CE8AC
-- (Ashmont, trip 77871058) 11:57:49. The Braintree train is another group,
-- so the headway is 11:50:10 to 11:57:49, 459 s, at 06:57 Monday.
select
    'Red-1-0' as branch,
    'R-548CF0E2' as prev_vehicle_id,
    timestamptz '2026-11-30 11:50:10+00' as prev_arrival_time,
    459.0 as headway_s,
    6 as hour_of_week,
    false as spans_excluded,
    true as in_baseline
except
select branch, prev_vehicle_id, prev_arrival_time, headway_s, hour_of_week, spans_excluded, in_baseline
from {{ ref('headways') }}
where service_date = '2026-11-30' and parent_station = 'place-pktrm'
    and vehicle_id = 'R-548CE8AC' and trip_id = '77871058'
