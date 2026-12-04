-- ADR 0002: service date D uses the snapshot whose feed covers it
-- (feed_start_date <= D <= feed_end_date) with the latest feed_start_date;
-- ties go to the later fetch, then the id. Null when no snapshot covers D,
-- which fails the not_null test on service_days for a complete day.
with candidates as (
    select
        d.service_date,
        s.snapshot_id,
        row_number() over (
            partition by d.service_date
            order by s.feed_start_date desc, s.fetched_at desc, s.snapshot_id desc
        ) as pick
    from {{ ref('stg_silver_days') }} as d
    join {{ ref('stg_snapshots') }} as s
        on d.service_date between s.feed_start_date and s.feed_end_date
)

select
    d.service_date,
    d.complete,
    c.snapshot_id
from {{ ref('stg_silver_days') }} as d
left join candidates as c
    on c.service_date = d.service_date and c.pick = 1
