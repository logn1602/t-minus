-- ADR 0003, decision 6: one row per vehicle going from one station to the
-- next, when the two are consecutive on a selected pattern of its route and
-- direction (int_segment_pairs) and either on the same trip or linked across
-- a trip_id change by a silver departure. travel_s is arrival to arrival, so
-- it includes the dwell at the from station. Repeats are already left out of
-- the vehicle's steps, so a berth move does not end a segment.
--
-- Not segments, and counted in gold_quality: pairs on one trip that skip a
-- station or leave the patterns (not adjacent), and adjacent pairs where the
-- trip_id changes with no departure between them.
--
-- linked_by_departure: the trip_id changes between the two stations, and
-- silver saw the vehicle depart from the from station in between. trip_id is
-- the from arrival's trip and to_trip_id the to arrival's.
--
-- coupled_duplicate: the coupled rule dropped the from arrival, so the same
-- train is already measured by the vehicle it was dropped for. The baseline
-- leaves these out so a coupled train counts once.
--
-- from_pattern_origin: the from station is the first station of a selected
-- pattern of the route and direction, so travel_s can include the layover
-- there (Alewife to Davis has a median of 489 s against about 130 s for a
-- running segment). Arrivals cannot tell layover from dwell, so the baseline
-- leaves these out.
--
-- from_trip_start: the from arrival is the first of its trip. Away from a
-- pattern origin that is a trip starting one station out from a terminal
-- that turns trains around in place, or in the middle of a line. Those look
-- like running segments, so they stay in the baseline.
--
-- in_baseline (decision 7): the day is in the baseline, the route has no
-- modified service that day, and the segment is neither coupled_duplicate
-- nor from_pattern_origin.
with pairs as (
    select * from {{ ref('int_segment_pairs') }}
    where same_trip or linked_by_departure
)

select
    service_date,
    snapshot_id,
    route_id,
    direction_id,
    branch,
    from_station,
    from_station_name,
    to_station,
    to_station_name,
    vehicle_id,
    trip_id,
    to_trip_id,
    from_stop_id,
    from_visit_index,
    to_stop_id,
    to_visit_index,
    from_arrival_time,
    to_arrival_time,
    from_arrival_estimate,
    to_arrival_estimate,
    travel_s,
    hour_of_week,
    linked_by_departure,
    coupled_duplicate,
    from_pattern_origin,
    from_trip_start,
    inferred_any,
    max_window_s,
    in_pool and not from_pattern_origin as in_baseline
from pairs
order by service_date, route_id, direction_id, from_station, to_station, from_arrival_time, vehicle_id
