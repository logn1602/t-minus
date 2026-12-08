-- ADR 0003, decision 6: a segment linked across a trip_id change, Red
-- southbound. Silver: R-548CDFBC arrives at Shawmut (70091) on trip 77871070
-- at 12:38:09 and departs on it at 12:38:58. Its next arrival is at Ashmont
-- (70093) at 12:40:32, on trip ADDED-1585118974. Shawmut and Ashmont are
-- stations 16 and 17 of Red-1-0, which starts at Alewife, and no other Red
-- train reaches Shawmut within 10 s. So the pair is a segment of 143 s,
-- linked by the departure, not a trip start (the arrival before, at Fields
-- Corner, is on 77871070 too), and in the baseline. 12:38 UTC is 07:38 local.
select
    'place-asmnl' as to_station,
    '70093' as to_stop_id,
    'ADDED-1585118974' as to_trip_id,
    143.0 as travel_s,
    7 as hour_of_week,
    true as linked_by_departure,
    false as from_trip_start,
    false as from_pattern_origin,
    false as coupled_duplicate,
    false as implausible_duration,
    true as in_baseline
except
select to_station, to_stop_id, to_trip_id, travel_s, hour_of_week, linked_by_departure,
    from_trip_start, from_pattern_origin, coupled_duplicate, implausible_duration, in_baseline
from {{ ref('segment_travel_times') }}
where service_date = '2026-11-30' and vehicle_id = 'R-548CDFBC' and trip_id = '77871070'
    and from_station = 'place-smmnl'
