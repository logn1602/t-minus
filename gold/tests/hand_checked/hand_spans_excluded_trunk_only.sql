-- ADR 0003, decision 5: headways spanning a trunk-only Red train.
-- Silver: R-548CF0EB, trip 77871064, direction 0, arrives at stations from
-- Kendall/MIT to Andrew only, all on both branches, so its branch is
-- unknown. At Park Street it arrives at 12:06:26, between
--   Ashmont   R-548CE8AC 11:57:49 and R-548CDFBC 12:16:50 (1141 s)
--   Braintree R-548CF0CA 12:02:20 and R-548CEBFE 12:13:45 (685 s)
-- Both headways are flagged and left out of the baseline. (Its trip number
-- sits in the Ashmont series 77871058, 064, 070, so it was most likely an
-- Ashmont train and the true Ashmont headways were about 8.5 and 10.5 min.)
with got as (
    select vehicle_id, branch, prev_vehicle_id, headway_s, spans_excluded, spanned_vehicle_ids, in_baseline
    from {{ ref('headways') }}
    where service_date = '2026-11-30' and parent_station = 'place-pktrm'
        and vehicle_id in ('R-548CDFBC', 'R-548CEBFE')
        and arrival_time between '2026-11-30 12:10:00+00' and '2026-11-30 12:20:00+00'
),

expected as (
    select * from (values
        ('R-548CDFBC', 'Red-1-0', 'R-548CE8AC', 1141.0, true, ['R-548CF0EB'], false),
        ('R-548CEBFE', 'Red-3-0', 'R-548CF0CA', 685.0, true, ['R-548CF0EB'], false)
    ) as t(vehicle_id, branch, prev_vehicle_id, headway_s, spans_excluded, spanned_vehicle_ids, in_baseline)
)

(select * from expected except select * from got)
union all
(select * from got except select * from expected)
union all
select vehicle_id, branch_unresolved, null, null, null, null, null
from {{ ref('station_arrivals') }}
where service_date = '2026-11-30' and vehicle_id = 'R-548CF0EB' and trip_id = '77871064'
    and branch_unresolved is distinct from 'trunk_only'
