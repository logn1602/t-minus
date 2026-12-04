-- ADR 0003, decision 5: a coupled Green pair, dropped and found persistent.
-- Silver, Green-E direction 1: G-10092 at Magoun Square 11:07:14 and Ball
-- Square 11:08:22; G-10093 at Magoun Square 11:07:18, Ball Square 11:08:26
-- and Medford/Tufts 11:10:26. Their trip_ids differ at both stations.
-- G-10092 never reaches Medford/Tufts that day. So G-10093 is dropped at
-- Magoun Square (confirmed 4 s apart at Ball Square, its next station) and
-- at Ball Square (no G-10092 at Medford/Tufts; confirmed at Magoun Square).
-- The next headway at Magoun Square, G-10005 (trip 77744917) at 11:09:57, is
-- measured from G-10092: 163 s.
with pairs as (
    select parent_station, kept_vehicle_id, gap_s, persistence, next_station, next_gap_s,
        prev_station, prev_gap_s, persistent
    from {{ ref('coupled_pairs') }}
    where service_date = '2026-11-30' and vehicle_id = 'G-10093'
),

expected as (
    select * from (values
        ('place-mgngl', 'G-10092', 4.0, 'next_station', 'place-balsq', 4.0, null, null, true),
        ('place-balsq', 'G-10092', 4.0, 'previous_station', 'place-mdftf', null, 'place-mgngl', 4.0, true)
    ) as t(parent_station, kept_vehicle_id, gap_s, persistence, next_station, next_gap_s,
           prev_station, prev_gap_s, persistent)
)

(select * from expected except select * from pairs)
union all
(select * from pairs except select * from expected)
union all
select 'headway', prev_vehicle_id, headway_s, null, null, null, null, null, null
from {{ ref('headways') }}
where service_date = '2026-11-30' and parent_station = 'place-mgngl'
    and vehicle_id = 'G-10005' and trip_id = '77744917'
    and not (prev_vehicle_id = 'G-10092' and headway_s = 163)
