-- ADR 0003, decision 6: the hold check for trip starts away from a pattern
-- origin. One row per route, direction and station pair with such starts in
-- the pool, so every pair checked is listed. It is computed on every build
-- from that build's segments: adding days can change which pairs are held,
-- and gold_quality.held_pairs shows the set.
--
-- The pool: segments on one trip or linked by a departure, in_pool and not
-- implausible_duration. A start is from_trip_start and not
-- from_pattern_origin, linked or not. A mid-trip run is on one trip and not
-- from_trip_start. A run's excess is its travel_s minus the median of the
-- pair's mid-trip runs in the same hour of week. A start in an hour with no
-- mid-trip run has none; n_starts_matched counts the starts that have one.
--
-- Starts run at other hours than most mid-trip runs, and some pairs have a
-- long tail anyway (Park Street to Boylston), so the check compares the p90
-- of the starts' excess with the p90 of the mid-trip runs' excess, not
-- travel_s against a median. status, the first that applies:
--   too_few_mid_trip  n_mid < hold_min_mid
--   too_few_starts    n_starts_matched < hold_min_starts
--   held              excess_diff_s > hold_excess_s
--   normal
-- segment_travel_times marks every start at a held pair from_holding_point,
-- and the baseline leaves those out.
with pool as (
    select
        *,
        from_trip_start and not from_pattern_origin as is_start,
        same_trip and not from_trip_start as is_mid
    from {{ ref('int_segment_pairs') }}
    where (same_trip or linked_by_departure)
        and in_pool
        and not implausible_duration
),

cells as (
    select
        route_id,
        direction_id,
        from_station,
        to_station,
        hour_of_week,
        median(travel_s) as mid_median
    from pool
    where is_mid
    group by route_id, direction_id, from_station, to_station, hour_of_week
),

runs as (
    select p.*, p.travel_s - c.mid_median as excess
    from pool as p
    left join cells as c
        on c.route_id = p.route_id
        and c.direction_id = p.direction_id
        and c.from_station = p.from_station
        and c.to_station = p.to_station
        and c.hour_of_week = p.hour_of_week
),

pairs as (
    select
        route_id,
        direction_id,
        from_station,
        arg_max(from_station_name, service_date) as from_station_name,
        to_station,
        arg_max(to_station_name, service_date) as to_station_name,
        count(*) filter (where is_start) as n_starts,
        count(excess) filter (where is_start) as n_starts_matched,
        count(*) filter (where is_mid) as n_mid,
        quantile_cont(excess, 0.9) filter (where is_start) as start_excess_p90,
        quantile_cont(excess, 0.9) filter (where is_mid) as mid_excess_p90
    from runs
    group by route_id, direction_id, from_station, to_station
    having count(*) filter (where is_start) > 0
)

select
    route_id,
    direction_id,
    from_station,
    from_station_name,
    to_station,
    to_station_name,
    n_starts,
    n_starts_matched,
    n_mid,
    start_excess_p90,
    mid_excess_p90,
    start_excess_p90 - mid_excess_p90 as excess_diff_s,
    case
        when n_mid < {{ var('hold_min_mid') }} then 'too_few_mid_trip'
        when n_starts_matched < {{ var('hold_min_starts') }} then 'too_few_starts'
        when start_excess_p90 - mid_excess_p90 > {{ var('hold_excess_s') }} then 'held'
        else 'normal'
    end as status
from pairs
order by route_id, direction_id, from_station, to_station
