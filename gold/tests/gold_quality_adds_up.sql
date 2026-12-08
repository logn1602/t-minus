-- The counts in gold_quality account for every arrival and pair: each row
-- returned is a service date where they do not add up.
select *
from {{ ref('gold_quality') }}
where arrivals <> headway_arrivals + arrivals_repeat + arrivals_trunk_only + arrivals_conflict
        + arrivals_off_pattern + arrivals_off_branch
    or headway_arrivals <> headway_groups + coupled_dropped + headways
    or pairs_same_trip + pairs_linked_by_departure <> segments + pairs_not_adjacent
    or pairs_linked_by_departure > pairs_trip_changed_adjacent
    or segments_linked_by_departure <> pairs_linked_by_departure
