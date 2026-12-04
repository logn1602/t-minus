-- ADR 0003, decision 4: a Park Street berth move is a repeat, not a train.
-- Silver: G-10132, Green-D trip 77745189, arrives at Park Street stop 70198
-- at 13:06:58, then at 70199 (also Park Street) at 13:07:03, then Boylston
-- at 13:09:50. The 70199 arrival is the repeat; the segment to Boylston
-- runs from the first arrival, 172 s; the repeat has no headway.
with got as (
    select stop_id, is_repeat, null::double as travel_s
    from {{ ref('station_arrivals') }}
    where service_date = '2026-11-30' and vehicle_id = 'G-10132' and trip_id = '77745189'
        and parent_station = 'place-pktrm'
    union all
    select from_stop_id, null, travel_s
    from {{ ref('segment_travel_times') }}
    where service_date = '2026-11-30' and vehicle_id = 'G-10132' and trip_id = '77745189'
        and from_station = 'place-pktrm' and to_station = 'place-boyls'
    union all
    select stop_id, null, -1
    from {{ ref('headways') }}
    where service_date = '2026-11-30' and vehicle_id = 'G-10132' and stop_id = '70199'
),

expected as (
    select * from (values
        ('70198', false, null::double),
        ('70199', true, null::double),
        ('70198', null, 172.0)
    ) as t(stop_id, is_repeat, travel_s)
)

(select * from expected except select * from got)
union all
(select * from got except select * from expected)
