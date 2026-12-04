-- ADR 0003, decision 6: the station pairs a segment may join, one row per
-- pair of consecutive stations on any selected pattern of a route and
-- direction, with the patterns it is on.
with stations as (
    select
        snapshot_id,
        route_id,
        direction_id,
        route_pattern_id,
        unnest(parent_station_ids) as parent_station,
        generate_subscripts(parent_station_ids, 1) as position
    from {{ ref('stg_route_stop_order') }}
)

select
    a.snapshot_id,
    a.route_id,
    a.direction_id,
    a.parent_station as from_station,
    b.parent_station as to_station,
    list_sort(list(a.route_pattern_id)) as route_pattern_ids
from stations as a
join stations as b
    on b.snapshot_id = a.snapshot_id
    and b.route_pattern_id = a.route_pattern_id
    and b.position = a.position + 1
group by all
