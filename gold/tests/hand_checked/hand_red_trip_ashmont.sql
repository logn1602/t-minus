-- ADR 0003, decision 3: a Red trip resolves to the Ashmont branch.
-- Silver: R-548CE8AC, trip 77871058, 16 arrivals at 16 stations from
-- Alewife (11:36:37) to Shawmut (12:19:34), including Savin Hill and Fields
-- Corner. All 16 are on Red-1-0 (Alewife - Ashmont), not all on Red-3-0.
select 16::bigint as arrivals, 'Red-1-0' as branch, 0::bigint as unresolved, true as all_on_branch
except
select count(*), max(branch), count(branch_unresolved), bool_and(on_branch)
from {{ ref('station_arrivals') }}
where service_date = '2026-11-30' and vehicle_id = 'R-548CE8AC' and trip_id = '77871058'
having min(branch) = max(branch)
