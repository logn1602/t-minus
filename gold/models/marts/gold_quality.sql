-- What gold kept and left out on each service date, by cause (ADR 0003).
-- Partial days have no arrivals in gold, so their counts are 0.
--
-- Arrivals left out of the headway groups are counted once, under the first
-- cause that applies in this order: repeat, trunk_only, conflict,
-- off_pattern, off_branch. So
--   arrivals = headway_arrivals + arrivals_repeat + arrivals_trunk_only
--              + arrivals_conflict + arrivals_off_pattern + arrivals_off_branch
--   headway_arrivals = headway_groups + coupled_dropped + headways
--   pairs_same_trip + pairs_linked_by_departure = segments + pairs_not_adjacent
-- and tests/gold_quality_adds_up.sql checks that they do. Linked pairs are
-- the trip-changed adjacent pairs with a departure between the two arrivals,
-- so pairs_linked_by_departure <= pairs_trip_changed_adjacent.
--
-- segments_start_unchecked: trip starts away from a pattern origin whose
-- station pair the hold check could not decide (too_few_mid_trip,
-- too_few_starts or no_pool_starts). held_pairs: the station pairs this build
-- holds (trip_start_holds), as route/direction/from>to, the same on every
-- row, so a rebuild that changes the set shows here.
with days as (
    select service_date, complete, snapshot_id, baseline_status, modified_routes
    from {{ ref('service_days') }}
),

arrivals as (
    select
        service_date,
        count(*) as arrivals,
        count(*) filter (where inferred) as arrivals_inferred,
        count(*) filter (where parent_station is null) as arrivals_no_station,
        count(*) filter (where is_repeat) as arrivals_repeat,
        count(*) filter (where not is_repeat and branch_unresolved = 'trunk_only') as arrivals_trunk_only,
        count(*) filter (where not is_repeat and branch_unresolved = 'conflict') as arrivals_conflict,
        count(*) filter (where not is_repeat and branch_unresolved = 'off_pattern') as arrivals_off_pattern,
        count(*) filter (where not is_repeat and branch is not null and not on_branch) as arrivals_off_branch
    from {{ ref('station_arrivals') }}
    group by service_date
),

headway_arrivals as (
    select
        service_date,
        count(*) as headway_arrivals,
        count(distinct (parent_station, route_id, direction_id, branch)) as headway_groups
    from {{ ref('int_headway_arrivals') }}
    group by service_date
),

coupled as (
    select
        service_date,
        count(*) as coupled_dropped,
        count(*) filter (where not persistent) as coupled_not_persistent
    from {{ ref('coupled_pairs') }}
    group by service_date
),

headways as (
    select
        service_date,
        count(*) as headways,
        count(*) filter (where spans_excluded) as headways_spans_excluded,
        count(*) filter (where in_baseline) as headways_in_baseline
    from {{ ref('headways') }}
    group by service_date
),

pairs as (
    select
        v.service_date,
        count(*) filter (where v.next_same_trip) as pairs_same_trip,
        count(*) filter (where v.next_same_trip and a.from_station is null) as pairs_not_adjacent,
        count(*) filter (where v.next_trip_changed and a.from_station is not null) as pairs_trip_changed_adjacent
    from {{ ref('int_vehicle_steps') }} as v
    left join {{ ref('int_pattern_adjacency') }} as a
        on a.snapshot_id = v.snapshot_id
        and a.route_id = v.route_id
        and a.direction_id = v.direction_id
        and a.from_station = v.parent_station
        and a.to_station = v.next_parent_station
    group by v.service_date
),

linked as (
    select service_date, count(*) filter (where linked_by_departure) as pairs_linked_by_departure
    from {{ ref('int_segment_pairs') }}
    group by service_date
),

segments as (
    select
        service_date,
        count(*) as segments,
        count(*) filter (where linked_by_departure) as segments_linked_by_departure,
        count(*) filter (where coupled_duplicate) as segments_coupled_duplicate,
        count(*) filter (where from_pattern_origin) as segments_from_pattern_origin,
        count(*) filter (where from_trip_start) as segments_from_trip_start,
        count(*) filter (where from_holding_point) as segments_from_holding_point,
        count(*) filter (
            where start_hold_status in ('too_few_mid_trip', 'too_few_starts', 'no_pool_starts')
        ) as segments_start_unchecked,
        count(*) filter (where implausible_duration) as segments_implausible_duration,
        count(*) filter (where overtaken_by > 0) as segments_implausible_overtaken,
        count(*) filter (where in_baseline) as segments_in_baseline
    from {{ ref('segment_travel_times') }}
    group by service_date
),

held as (
    select coalesce(list(pair order by pair), []::varchar[]) as held_pairs
    from (
        select concat(route_id, '/', direction_id, '/', from_station, '>', to_station) as pair
        from {{ ref('trip_start_holds') }}
        where status = 'held'
    )
)

select
    d.service_date,
    d.complete,
    d.snapshot_id,
    d.baseline_status,
    d.modified_routes,
    coalesce(a.arrivals, 0) as arrivals,
    coalesce(a.arrivals_inferred, 0) as arrivals_inferred,
    coalesce(a.arrivals_no_station, 0) as arrivals_no_station,
    coalesce(a.arrivals_repeat, 0) as arrivals_repeat,
    coalesce(a.arrivals_trunk_only, 0) as arrivals_trunk_only,
    coalesce(a.arrivals_conflict, 0) as arrivals_conflict,
    coalesce(a.arrivals_off_pattern, 0) as arrivals_off_pattern,
    coalesce(a.arrivals_off_branch, 0) as arrivals_off_branch,
    coalesce(ha.headway_arrivals, 0) as headway_arrivals,
    coalesce(ha.headway_groups, 0) as headway_groups,
    coalesce(c.coupled_dropped, 0) as coupled_dropped,
    coalesce(c.coupled_not_persistent, 0) as coupled_not_persistent,
    coalesce(h.headways, 0) as headways,
    coalesce(h.headways_spans_excluded, 0) as headways_spans_excluded,
    coalesce(h.headways_in_baseline, 0) as headways_in_baseline,
    coalesce(p.pairs_same_trip, 0) as pairs_same_trip,
    coalesce(p.pairs_not_adjacent, 0) as pairs_not_adjacent,
    coalesce(p.pairs_trip_changed_adjacent, 0) as pairs_trip_changed_adjacent,
    coalesce(l.pairs_linked_by_departure, 0) as pairs_linked_by_departure,
    coalesce(s.segments, 0) as segments,
    coalesce(s.segments_linked_by_departure, 0) as segments_linked_by_departure,
    coalesce(s.segments_coupled_duplicate, 0) as segments_coupled_duplicate,
    coalesce(s.segments_from_pattern_origin, 0) as segments_from_pattern_origin,
    coalesce(s.segments_from_trip_start, 0) as segments_from_trip_start,
    coalesce(s.segments_from_holding_point, 0) as segments_from_holding_point,
    coalesce(s.segments_start_unchecked, 0) as segments_start_unchecked,
    coalesce(s.segments_implausible_duration, 0) as segments_implausible_duration,
    coalesce(s.segments_implausible_overtaken, 0) as segments_implausible_overtaken,
    coalesce(s.segments_in_baseline, 0) as segments_in_baseline,
    h.held_pairs
from days as d
cross join held as h
left join arrivals as a on a.service_date = d.service_date
left join headway_arrivals as ha on ha.service_date = d.service_date
left join coupled as c on c.service_date = d.service_date
left join headways as h on h.service_date = d.service_date
left join pairs as p on p.service_date = d.service_date
left join linked as l on l.service_date = d.service_date
left join segments as s on s.service_date = d.service_date
order by d.service_date
