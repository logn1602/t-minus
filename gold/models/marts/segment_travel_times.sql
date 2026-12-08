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
-- that turns trains around in place, or in the middle of a line. Most of
-- those look like running segments and stay in the baseline.
--
-- start_hold_status: for a trip start away from a pattern origin, the status
-- of its station pair in trip_start_holds, or no_pool_starts when the pair has
-- no starts in the pool (they are all on days or routes out of the baseline,
-- coupled duplicates or implausible). Null on other segments.
-- from_holding_point: the pair is held, so starts there wait before leaving
-- (Park Street westbound on Green-B and Green-C). The baseline leaves these
-- out.
--
-- implausible_duration: travel_s is over max_segment_s (3600 s), too long for
-- a run between two adjacent stations, so the train was parked in between.
-- overtaken_by checks that on every flagged segment: how many runs of the
-- same station pair by other vehicles that day arrived at the from station
-- later and at the to station earlier (coupled duplicates left out, so a
-- coupled train counts once). A flagged segment nobody overtook may be a real
-- delay; gold_quality counts both. overtaken_by is null on segments that are
-- not flagged. The baseline leaves flagged segments out.
--
-- in_baseline (decision 7): the day is in the baseline, the route has no
-- modified service that day, and the segment is not coupled_duplicate,
-- from_pattern_origin, from_holding_point or implausible_duration.
with pairs as (
    select
        s.*,
        case
            when s.from_trip_start and not s.from_pattern_origin
                then coalesce(h.status, 'no_pool_starts')
        end as start_hold_status
    from {{ ref('int_segment_pairs') }} as s
    left join {{ ref('trip_start_holds') }} as h
        on h.route_id = s.route_id
        and h.direction_id = s.direction_id
        and h.from_station = s.from_station
        and h.to_station = s.to_station
    where s.same_trip or s.linked_by_departure
),

overtaken as (
    select
        f.service_date,
        f.vehicle_id,
        f.trip_id,
        f.from_stop_id,
        f.from_visit_index,
        count(o.vehicle_id) as overtaken_by
    from pairs as f
    left join pairs as o
        on o.service_date = f.service_date
        and o.route_id = f.route_id
        and o.direction_id = f.direction_id
        and o.from_station = f.from_station
        and o.to_station = f.to_station
        and o.vehicle_id <> f.vehicle_id
        and not o.coupled_duplicate
        and o.from_arrival_time > f.from_arrival_time
        and o.to_arrival_time < f.to_arrival_time
    where f.implausible_duration
    group by all
)

select
    p.service_date,
    p.snapshot_id,
    p.route_id,
    p.direction_id,
    p.branch,
    p.from_station,
    p.from_station_name,
    p.to_station,
    p.to_station_name,
    p.vehicle_id,
    p.trip_id,
    p.to_trip_id,
    p.from_stop_id,
    p.from_visit_index,
    p.to_stop_id,
    p.to_visit_index,
    p.from_arrival_time,
    p.to_arrival_time,
    p.from_arrival_estimate,
    p.to_arrival_estimate,
    p.travel_s,
    p.hour_of_week,
    p.linked_by_departure,
    p.coupled_duplicate,
    p.from_pattern_origin,
    p.from_trip_start,
    p.start_hold_status,
    coalesce(p.start_hold_status = 'held', false) as from_holding_point,
    p.implausible_duration,
    o.overtaken_by,
    p.inferred_any,
    p.max_window_s,
    p.in_pool
        and not p.from_pattern_origin
        and not coalesce(p.start_hold_status = 'held', false)
        and not p.implausible_duration as in_baseline
from pairs as p
left join overtaken as o
    on o.service_date = p.service_date
    and o.vehicle_id = p.vehicle_id
    and o.trip_id = p.trip_id
    and o.from_stop_id = p.from_stop_id
    and o.from_visit_index = p.from_visit_index
order by p.service_date, p.route_id, p.direction_id, p.from_station, p.to_station,
    p.from_arrival_time, p.vehicle_id
