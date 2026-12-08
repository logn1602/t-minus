-- ADR 0003, decision 6: a trip start at a holding point, Green-B westbound.
-- Silver: G-10028 reaches Government Center (70201) eastbound on trip
-- 77745664 at 12:31:45. Its next arrival, on the westbound platform (70202)
-- at 12:33:37, carries ADDED-1585118961, and it departs from there at
-- 12:34:28 on trip 77745665. So its first arrival on 77745665 is at Park
-- Street (70196) at 12:36:13: a trip start one station after the pattern
-- origin (Green-B-812-0 starts at Government Center). It waits until
-- 12:37:50 and reaches Boylston (70159) at 12:39:00: 167 s, of which 97 s
-- at Park Street. No other Green-B train reaches Park Street within 10 s.
-- 12:36 UTC is 07:36 local.
--
-- Park Street to Boylston westbound is held in this build: on 2026-11-28 to
-- 12-02 the p90 of its starts' excess is 50 s over that of its mid-trip
-- runs (trip_start_holds). So the start is from_holding_point and out of the
-- baseline. If more days change the held set, this case changes with it.
select
    'place-boyls' as to_station,
    '70159' as to_stop_id,
    '77745665' as to_trip_id,
    167.0 as travel_s,
    7 as hour_of_week,
    false as linked_by_departure,
    true as from_trip_start,
    false as from_pattern_origin,
    false as coupled_duplicate,
    'held' as start_hold_status,
    true as from_holding_point,
    false as in_baseline
except
select to_station, to_stop_id, to_trip_id, travel_s, hour_of_week, linked_by_departure,
    from_trip_start, from_pattern_origin, coupled_duplicate, start_hold_status,
    from_holding_point, in_baseline
from {{ ref('segment_travel_times') }}
where service_date = '2026-11-30' and vehicle_id = 'G-10028' and trip_id = '77745665'
    and from_station = 'place-pktrm'
