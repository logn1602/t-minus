-- One row per silver service date: the snapshot it uses (ADR 0002), whether
-- gold uses it, and whether the baseline does (ADR 0003, decision 7).
--   partial      bronze does not cover the whole day: left out of all of gold
--   no_snapshot  no snapshot covers the day: the not_null test fails the build
--   no_calendar  the snapshot lists no service that day, so holidays are unknown
--   holiday      a light rail or subway service that day has typicality 3
--   included     in the baseline, except for routes in modified_routes
-- modified_routes have planned modified service (typicality 4) that day and
-- are left out of the baseline for that day only.
with days as (
    select * from {{ ref('int_service_date_snapshot') }}
),

calendar as (
    select
        d.service_date,
        count(*) as services,
        bool_or(c.typicality = 3) as holiday,
        string_agg(distinct c.service_description, '; ' order by c.service_description)
            filter (where c.typicality = 3) as holiday_description,
        list_sort(list_distinct(list(c.route_id) filter (where c.typicality = 4))) as modified_routes
    from days as d
    join {{ ref('stg_service_days') }} as c
        on c.snapshot_id = d.snapshot_id and c.service_date = d.service_date
    group by d.service_date
)

select
    d.service_date,
    d.complete,
    d.snapshot_id,
    coalesce(c.holiday, false) as holiday,
    c.holiday_description,
    coalesce(c.modified_routes, []::varchar[]) as modified_routes,
    case
        when not d.complete then 'partial'
        when d.snapshot_id is null then 'no_snapshot'
        when c.service_date is null then 'no_calendar'
        when c.holiday then 'holiday'
        else 'included'
    end as baseline_status,
    baseline_status = 'included' as in_baseline
from days as d
left join calendar as c on c.service_date = d.service_date
order by d.service_date
