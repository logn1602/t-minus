"""ADDED trips, trip id changes and trip-start segments.

    python -m scripts.trip_change_check [--data data] [--gold data/gold]
        [--bronze data/bronze/mbta] > report.md

The checks behind the NOTES.md entry of 2026-12-03 with that title. They
measure the segment rules gold had before branch gold-trip-starts:

- a segment joins a vehicle's arrival to its next non-repeat arrival on the
  same trip, route and direction, at stations adjacent on a selected pattern
- from_trip_start: the from arrival is the first of its trip
- in_baseline: the day and route rules, not a coupled duplicate and not
  from_trip_start

The script rebuilds those rules in its own SQL from gold's station_arrivals,
coupled_pairs and service_days, which that branch does not change, so its
numbers do not move when gold's segment rules do. Departures come from
silver, stations and patterns from the reference tables. Chain breaks come
from replaying bronze through a VehicleTracker that logs every trip_change
break (ADR 0001, rule 7).

The last two sections measure the thresholds that branch adds, on segments
rebuilt the same way with its link (a trip-changed pair with a departure
between the two arrivals is a segment too): the hold check for trip starts
away from a pattern origin, and the upper bound on a segment's duration.

Read-only: nothing under data/ is written.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa

from processing import silver_events as se
from processing.bronze import read_events, service_window

# Light rail terminals that turn trains around in place (section 2).
TURNAROUNDS = ("Medford/Tufts", "Cleveland Circle", "Boston College")
# A from station is listed as a holding point when at least this many trip
# starts there run more than 120 s over the segment's mid-trip median.
HOLDING_MIN_OVER_120 = 5

# The thresholds gold uses from branch gold-trip-starts on, as in
# gold/dbt_project.yml (the tests check they are the same).
MAX_SEGMENT_S = 3600
HOLD_EXCESS_S = 40
HOLD_MIN_STARTS = 20
HOLD_MIN_MID = 20
# Bootstrap draws per station pair for the noise of the hold check.
BOOTSTRAP_DRAWS = 1000
# Segments away from an origin from this long up to MAX_SEGMENT_S are listed
# with their overtaking count.
LONG_RUN_S = 1200

BREAK_SCHEMA = pa.schema([
    ("service_date", pa.date32()), ("vehicle_id", pa.string()),
    ("old_trip", pa.string()), ("new_trip", pa.string()),
    ("old_route", pa.string()), ("new_route", pa.string()),
    ("old_direction", pa.int8()), ("new_direction", pa.int8()),
    ("old_stop", pa.string()), ("new_stop", pa.string()),
    ("old_time", pa.timestamp("us", tz="UTC")), ("new_time", pa.timestamp("us", tz="UTC")),
    ("new_first_status", pa.string()), ("new_arrival", pa.string()),
])


# ---------------------------------------------------------------- replay

class BreakLog(se.VehicleTracker):
    """Rule 7 with a log: keeps every trip_change chain break with the visit
    after it, whose arrival status is final once the day is finished."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.trip_changes: list[tuple[se.Visit, se.Visit]] = []

    def _confirm(self, v: se.VehicleState, how: str) -> None:
        if self._chain_break(v.current, v.candidate) == "trip_change":
            self.trip_changes.append((v.current, v.candidate))
        super()._confirm(v, how)


def replay(bronze: Path, quality_dir: Path, log=None) -> tuple[list[dict], dict[date, bool]]:
    """Replay bronze for every service date with a silver quality file.

    Returns the trip_change breaks and, per date, whether the replay's event
    and chain-break counts equal the stored quality file, which shows the
    replay is the same run as silver."""
    breaks, same = [], {}
    for path in sorted(quality_dir.glob("service_date=*.json")):
        t0 = time.monotonic()
        stored = json.loads(path.read_text(encoding="utf-8"))
        day = date.fromisoformat(stored["service_date"])
        start, end = service_window(day)
        tracker = BreakLog(day, end)
        for rec, received_at in read_events(bronze, start, end):
            tracker.feed(rec, received_at)
        tracker.finish()
        q = tracker.quality()
        same[day] = (q["events"], q["chain_breaks"]) == (stored.get("events"), stored.get("chain_breaks"))
        for left, new in tracker.trip_changes:
            a, b = left.last, new.first
            breaks.append({
                "service_date": day, "vehicle_id": a.vehicle_id,
                "old_trip": a.trip_id, "new_trip": b.trip_id,
                "old_route": a.route_id, "new_route": b.route_id,
                "old_direction": a.direction_id, "new_direction": b.direction_id,
                "old_stop": left.stop_id, "new_stop": new.stop_id,
                "old_time": a.time, "new_time": b.time,
                "new_first_status": b.status, "new_arrival": new.arrival,
            })
        if log:
            log(f"replayed {day}: {len(tracker.trip_changes)} trip_change breaks, "
                f"matches silver quality: {same[day]}, {time.monotonic() - t0:.1f}s")
    return breaks, same


# ---------------------------------------------------------------- tables

SETUP = """
create table days as
    select service_date, complete, snapshot_id, in_baseline, modified_routes
    from read_parquet('{gold}/service_days.parquet');

create table arrivals as
    select * from read_parquet('{gold}/station_arrivals.parquet');

create table coupled as
    select service_date, vehicle_id, trip_id, stop_id, visit_index
    from read_parquet('{gold}/coupled_pairs.parquet');

create table patterns as
    select snapshot as snapshot_id, route_id, direction_id, route_pattern_id, parent_station_ids
    from read_parquet('{data}/reference/route_stop_order/*/*.parquet', hive_partitioning = true);

create table stops as
    select snapshot as snapshot_id, stop_id, parent_station, parent_station_name
    from read_parquet('{data}/reference/stops/*/*.parquet', hive_partitioning = true);

create table names as
    select parent_station as station, max(parent_station_name) as name
    from stops where parent_station is not null group by 1;

-- Consecutive stations on any selected pattern (gold's int_pattern_adjacency).
create table adjacent as
    with s as (
        select snapshot_id, route_id, direction_id, route_pattern_id,
            unnest(parent_station_ids) as station,
            generate_subscripts(parent_station_ids, 1) as position
        from patterns
    )
    select distinct a.snapshot_id, a.route_id, a.direction_id,
        a.station as from_station, b.station as to_station
    from s as a
    join s as b
        on b.snapshot_id = a.snapshot_id
        and b.route_pattern_id = a.route_pattern_id
        and b.position = a.position + 1;

-- The first station of every selected pattern.
create table origins as
    select distinct snapshot_id, route_id, direction_id, parent_station_ids[1] as station
    from patterns;

create table events as
    select e.*, s.parent_station, s.parent_station_name
    from read_parquet('{data}/silver/stop_events/*/*.parquet', hive_partitioning = false) as e
    join days as d on d.service_date = e.service_date and d.complete
    left join stops as s on s.snapshot_id = d.snapshot_id and s.stop_id = e.stop_id;

-- Each vehicle's non-repeat arrivals in order (gold's int_vehicle_steps).
create table steps as
    select
        *,
        lead(trip_id) over v as next_trip_id,
        lead(route_id) over v as next_route_id,
        lead(direction_id) over v as next_direction_id,
        lead(parent_station) over v as next_station,
        lead(parent_station_name) over v as next_station_name,
        lead(arrival_time) over v as next_arrival_time,
        coalesce(lag(trip_id) over v = trip_id and lag(route_id) over v = route_id
            and lag(direction_id) over v = direction_id, false) as prev_same_trip
    from arrivals
    where not is_repeat
    window v as (partition by service_date, vehicle_id order by arrival_time, seq, stop_sequence);

-- Every pair of consecutive arrivals on one route and direction at adjacent
-- stations, on the same trip or not.
create table pairs as
    select
        s.service_date, s.snapshot_id, s.vehicle_id, s.trip_id, s.next_trip_id,
        s.route_id, s.direction_id,
        s.parent_station as from_station, s.parent_station_name as from_station_name,
        s.next_station as to_station, s.next_station_name as to_station_name,
        s.stop_id, s.visit_index, s.arrival_time, s.next_arrival_time,
        epoch(s.next_arrival_time) - epoch(s.arrival_time) as travel_s,
        (isodow(timezone('America/New_York', s.arrival_time)) - 1) * 24
            + hour(timezone('America/New_York', s.arrival_time)) as hour_of_week,
        coalesce(s.next_trip_id = s.trip_id, false) as same_trip,
        coalesce(s.next_trip_id <> s.trip_id, false) as trip_changed,
        s.prev_same_trip,
        o.station is not null as at_origin,
        c.vehicle_id is not null as coupled,
        d.in_baseline and not list_contains(d.modified_routes, s.route_id) as day_in_baseline,
        coalesce(s.trip_id like 'ADDED%', false) as from_added,
        coalesce(s.next_trip_id like 'ADDED%', false) as to_added
    from steps as s
    join days as d on d.service_date = s.service_date
    join adjacent as a
        on a.snapshot_id = s.snapshot_id
        and a.route_id = s.route_id
        and a.direction_id = s.direction_id
        and a.from_station = s.parent_station
        and a.to_station = s.next_station
    left join origins as o
        on o.snapshot_id = s.snapshot_id
        and o.route_id = s.route_id
        and o.direction_id = s.direction_id
        and o.station = s.parent_station
    left join coupled as c
        on c.service_date = s.service_date
        and c.vehicle_id = s.vehicle_id
        and c.trip_id is not distinct from s.trip_id
        and c.stop_id = s.stop_id
        and c.visit_index = s.visit_index
    where s.next_route_id = s.route_id and s.next_direction_id = s.direction_id;

-- The segments as gold had them before branch gold-trip-starts.
create view old_segments as
    select *,
        not prev_same_trip as from_trip_start,
        day_in_baseline and not coupled and prev_same_trip as in_baseline
    from pairs
    where same_trip;

-- Each segment's mid-trip runs (not a trip start, not coupled), any complete day.
create table mid_median as
    select route_id, direction_id, from_station, to_station, median(travel_s) as med
    from old_segments
    where not from_trip_start and not coupled
    group by all;

-- Trip-changed pairs, with the silver departures from the from station
-- between the two arrivals and whether a trip_change break fell between them.
create table changed as
    select
        p.*,
        (select list(x.trip_id order by x.event_time)
         from events as x
         where x.event_type = 'departure'
            and x.service_date = p.service_date
            and x.vehicle_id = p.vehicle_id
            and x.parent_station = p.from_station
            and x.event_time > p.arrival_time
            and x.event_time <= p.next_arrival_time) as departure_trips,
        exists (
            select 1 from breaks as b
            where b.service_date = p.service_date
                and b.vehicle_id = p.vehicle_id
                and b.new_time > p.arrival_time
                and b.new_time <= p.next_arrival_time) as break_between
    from pairs as p
    where p.trip_changed;

-- departure: the trip_id of the last departure between the two arrivals, or
-- why there is none.
create view changed_linked as
    select *,
        coalesce(len(departure_trips), 0) > 0 as linked,
        case
            when coalesce(len(departure_trips), 0) = 0 and break_between then 'none_break'
            when coalesce(len(departure_trips), 0) = 0 then 'none_other'
            when departure_trips[-1] = next_trip_id then 'to_trip'
            when departure_trips[-1] = trip_id then 'from_trip'
            else 'third_trip'
        end as departure
    from changed;

create view breaks_k as
    select *,
        coalesce(old_trip like 'ADDED%', false) or coalesce(new_trip like 'ADDED%', false) as added,
        coalesce(old_route = new_route and old_direction = new_direction, false) as same_line,
        new_arrival <> 'emitted' as no_arrival
    from breaks;

-- The segments as on branch gold-trip-starts: on one trip, or a trip change
-- with a departure between the two arrivals.
create table runs as
    select p.*, coalesce(c.linked, false) as linked
    from pairs as p
    left join changed_linked as c
        on c.service_date = p.service_date
        and c.vehicle_id = p.vehicle_id
        and c.trip_id = p.trip_id
        and c.stop_id = p.stop_id
        and c.visit_index = p.visit_index
    where p.same_trip or coalesce(c.linked, false);
"""

# The hold check on the runs table.
HOLD_SETUP = """
-- The pool: baseline days and routes, no coupled duplicates, nothing over
-- the duration bound. Starts are trip starts away from a pattern origin,
-- linked or not; mid-trip runs are on one trip and not the first of it.
-- excess is travel_s minus the median of the pair's mid-trip runs in the
-- same hour of week, null when that hour has none.
create or replace table hold_runs as
    with pool as (
        select *,
            not prev_same_trip and not at_origin as is_start,
            prev_same_trip and same_trip as is_mid
        from runs
        where day_in_baseline and not coupled and travel_s <= {max_s}
    ),

    cells as (
        select route_id, direction_id, from_station, to_station, hour_of_week,
            median(travel_s) as mid_median
        from pool where is_mid
        group by all
    )

    select p.*, p.travel_s - c.mid_median as excess
    from pool as p
    left join cells as c using (route_id, direction_id, from_station, to_station, hour_of_week);

-- One row per station pair with starts in the pool. diff compares the p90
-- of hour-matched excess of starts with that of mid-trip runs; raw_diff the
-- p90 of travel_s itself.
create or replace table hold_pairs as
    with g as (
        select route_id, direction_id, from_station, to_station,
            max(from_station_name) as from_name, max(to_station_name) as to_name,
            count(*) filter (where is_start) as n_starts,
            count(*) filter (where is_start and same_trip) as n_starts_same,
            count(excess) filter (where is_start) as n_matched,
            count(excess) filter (where is_start and same_trip) as n_matched_same,
            count(*) filter (where is_mid) as n_mid,
            quantile_cont(travel_s, 0.9) filter (where is_start)
                - quantile_cont(travel_s, 0.9) filter (where is_mid) as raw_diff,
            quantile_cont(excess, 0.9) filter (where is_start)
                - quantile_cont(excess, 0.9) filter (where is_mid) as diff,
            quantile_cont(excess, 0.9) filter (where is_start and same_trip)
                - quantile_cont(excess, 0.9) filter (where is_mid) as diff_same,
            quantile_cont(excess, 0.9) filter (where is_mid) as mid_x90
        from hold_runs
        group by route_id, direction_id, from_station, to_station
        having count(*) filter (where is_start) > 0
    )

    select *,
        case
            when n_mid < {min_mid} then 'too_few_mid_trip'
            when n_matched < {min_starts} then 'too_few_starts'
            when diff > {excess_s} then 'held'
            else 'normal'
        end as status
    from g;
"""

HOLD_PAIR_COLUMNS = (
    "route_id", "direction_id", "from_station", "to_station", "from_name", "to_name",
    "n_starts", "n_starts_same", "n_matched", "n_matched_same", "n_mid",
    "raw_diff", "diff", "diff_same", "mid_x90", "status",
)
HOLD_STATUSES = ("held", "normal", "too_few_starts", "too_few_mid_trip")

DEPARTURE_LABELS = {
    "to_trip": "carries the to-arrival's trip_id",
    "from_trip": "carries the from-arrival's trip_id",
    "third_trip": "carries a third trip_id",
    "none_break": "none: a trip_change chain break between the stops",
    "none_other": "none: other (the vehicle dropped out of the feed and came back)",
}


def connect(data: Path, gold: Path, breaks: list[dict]) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB with the tables above."""
    con = duckdb.connect()
    con.execute("set TimeZone = 'UTC'")
    con.register("breaks_in", pa.Table.from_pylist(breaks, schema=BREAK_SCHEMA))
    con.execute("create table breaks as select * from breaks_in")
    con.unregister("breaks_in")
    con.execute(SETUP.format(data=data.as_posix(), gold=gold.as_posix()))
    return con


def _one(con, sql):
    return con.sql(sql).fetchone()


def _all(con, sql):
    return con.sql(sql).fetchall()


# ---------------------------------------------------------------- sections

def added_share(con, quality_dir: Path) -> dict:
    """ADDED trips: their share of arrivals and how many arrivals a trip_id has."""
    total, added = _one(con, """
        select count(*), count(*) filter (where trip_id like 'ADDED%') from arrivals""")
    lines = _all(con, """
        with trips as (
            select case when route_id like 'Green-%' then 'Green' else route_id end as line,
                route_id, service_date, trip_id, count(*) as n
            from arrivals
            where trip_id like 'ADDED%'
            group by all
        ),
        line_arrivals as (
            select case when route_id like 'Green-%' then 'Green' else route_id end as line,
                count(*) as arrivals
            from arrivals group by 1
        )
        select t.line, count(*), sum(t.n), median(t.n), count(*) filter (where t.n = 1),
            any_value(a.arrivals)
        from trips as t join line_arrivals as a using (line)
        group by t.line order by t.line""")
    complete = {r[0] for r in _all(con, "select service_date from days where complete")}
    in_place = {}
    for path in sorted(quality_dir.glob("service_date=*.json")):
        q = json.loads(path.read_text(encoding="utf-8"))
        day = date.fromisoformat(q["service_date"])
        if day in complete:
            in_place[day] = q.get("in_place", {}).get("trip_changed", 0)
    return {
        "arrivals": total, "added": added, "in_place_trip_changed": in_place,
        "lines": [dict(zip(("line", "trip_ids", "arrivals", "median", "one_arrival",
                            "line_arrivals"), r)) for r in lines],
    }


def trip_changed_pairs(con) -> dict:
    """Section 1: adjacent pairs dropped because the trip_id changes."""
    n, from_only, to_only, both, neither, linked, at_origin, linked_at_origin = _one(con, """
        select count(*),
            count(*) filter (where from_added and not to_added),
            count(*) filter (where to_added and not from_added),
            count(*) filter (where from_added and to_added),
            count(*) filter (where not from_added and not to_added),
            count(*) filter (where linked),
            count(*) filter (where at_origin),
            count(*) filter (where linked and at_origin)
        from changed_linked""")
    by_departure = {r[0]: r[1:] for r in _all(con, """
        select departure, count(*), count(*) filter (where from_added or to_added)
        from changed_linked group by 1""")}
    origins = _all(con, """
        select from_station_name, list(distinct route_id order by route_id), count(*),
            median(travel_s)
        from changed_linked where at_origin
        group by 1 order by 3 desc, 1""")
    excess = {r[0]: r[1:] for r in _all(con, """
        select p.departure, count(*), count(m.med),
            quantile_cont(p.travel_s - m.med, 0.5), quantile_cont(p.travel_s - m.med, 0.9),
            count(*) filter (where p.travel_s - m.med > 60),
            count(*) filter (where p.travel_s - m.med > 300)
        from changed_linked as p
        left join mid_median as m using (route_id, direction_id, from_station, to_station)
        where not p.at_origin
        group by 1""")}
    longest = _one(con, """
        select service_date, route_id, vehicle_id, from_station_name, to_station_name,
            trip_id, next_trip_id, travel_s
        from changed_linked where linked
        order by travel_s desc, service_date, vehicle_id limit 1""")
    return {
        "pairs": n, "from_added_only": from_only, "to_added_only": to_only,
        "both_added": both, "scheduled": neither, "linked": linked,
        "at_origin": at_origin, "linked_at_origin": linked_at_origin,
        "by_departure": by_departure, "origins": origins, "excess": excess,
        "mid": mid_trip_reference(con), "longest": longest,
    }


def mid_trip_reference(con) -> tuple:
    """Mid-trip segments against their own median: n, p50, p90, over 60 s, over 300 s."""
    return _one(con, """
        select count(*), quantile_cont(s.travel_s - m.med, 0.5),
            quantile_cont(s.travel_s - m.med, 0.9),
            count(*) filter (where s.travel_s - m.med > 60),
            count(*) filter (where s.travel_s - m.med > 300)
        from old_segments as s
        join mid_median as m using (route_id, direction_id, from_station, to_station)
        where not s.from_trip_start and not s.coupled""")


def trip_starts(con) -> dict:
    """Section 2: segments the baseline left out as from_trip_start."""
    by_origin = {r[0]: r[1:] for r in _all(con, """
        select at_origin, count(*), count(*) filter (where from_added),
            count(*) filter (where coupled)
        from old_segments where from_trip_start group by 1""")}
    origin_not_start = _all(con, """
        select route_id, from_station_name, to_station_name, count(*)
        from old_segments where at_origin and not from_trip_start
        group by all order by 4 desc, 1, 2""")
    excess = {r[0]: r[1:] for r in _all(con, """
        select s.from_added, count(*), count(m.med),
            quantile_cont(s.travel_s - m.med, 0.5), quantile_cont(s.travel_s - m.med, 0.9),
            count(*) filter (where s.travel_s - m.med > 60),
            count(*) filter (where s.travel_s - m.med > 300)
        from old_segments as s
        left join mid_median as m using (route_id, direction_id, from_station, to_station)
        where s.from_trip_start and not s.at_origin and not s.coupled
        group by 1""")}
    no_mid = _all(con, """
        select s.route_id, s.direction_id, s.from_station_name, s.to_station_name, count(*)
        from old_segments as s
        where s.from_trip_start and not s.at_origin and not s.coupled
            and not exists (
                select 1 from mid_median as m
                where m.route_id = s.route_id and m.direction_id = s.direction_id
                    and m.from_station = s.from_station and m.to_station = s.to_station)
        group by all order by 5 desc, 1, 3""")
    names = ", ".join(f"'{t}'" for t in TURNAROUNDS)
    turnarounds = _all(con, f"""
        select parent_station_name, event_type, direction_id, count(*)
        from events where parent_station_name in ({names})
        group by all order by all""")
    holding = _all(con, f"""
        select s.route_id, s.direction_id, s.from_station_name, count(*),
            count(*) filter (where s.travel_s - m.med > 120),
            quantile_cont(s.travel_s - m.med, 0.9)
        from old_segments as s
        join mid_median as m using (route_id, direction_id, from_station, to_station)
        where s.from_trip_start and not s.at_origin and not s.coupled
        group by all
        having count(*) filter (where s.travel_s - m.med > 120) >= {HOLDING_MIN_OVER_120}
        order by 5 desc, 4 desc, 1, 3""")
    return {
        "starts": by_origin, "origin_not_start": origin_not_start, "excess": excess,
        "mid": mid_trip_reference(con), "no_mid": no_mid, "turnarounds": turnarounds,
        "holding": holding,
    }


def chain_breaks(con, same: dict[date, bool]) -> dict:
    """Section 3: trip_change chain breaks from the replay."""
    per_day = _all(con, """
        select b.service_date, count(*),
            count(*) filter (where added),
            count(*) filter (where added and same_line),
            count(*) filter (where added and no_arrival),
            count(*) filter (where added and same_line and no_arrival),
            count(*) filter (where not added and no_arrival)
        from breaks_k as b
        join days as d on d.service_date = b.service_date and d.complete
        group by 1 order by 1""")
    added_all_days = _one(con, "select count(*) from breaks_k where added")[0]
    days_complete, arrivals = _one(con, """
        select count(*), (select count(*) from arrivals) from days where complete""")
    mid_line_by_route = _all(con, """
        select b.old_route, count(*)
        from breaks_k as b
        join days as d on d.service_date = b.service_date and d.complete
        where added and same_line and no_arrival
        group by 1 order by 2 desc, 1""")
    return {
        "per_day": per_day, "added_all_days": added_all_days,
        "replayed_days": len(same), "days_complete": days_complete,
        "arrivals_complete": arrivals, "mid_line_by_route": mid_line_by_route,
        "replay_matches": same,
    }


def both_changes(con) -> dict:
    """The segment baseline with the pattern start rule, then with the
    departure link as well, against the baseline as it was."""
    con.execute("""
        create or replace table s_now as
            select route_id, direction_id, from_station, to_station, hour_of_week, travel_s
            from old_segments where in_baseline;
        create or replace table s_pattern as
            select route_id, direction_id, from_station, to_station, hour_of_week, travel_s
            from old_segments where day_in_baseline and not coupled and not at_origin;
        create or replace table s_both as
            select * from s_pattern
            union all
            select route_id, direction_id, from_station, to_station, hour_of_week, travel_s
            from changed_linked
            where linked and day_in_baseline and not coupled and not at_origin;
    """)
    for name in ("now", "pattern", "both"):
        con.execute(f"""
            create or replace table c_{name} as
                select route_id, direction_id, from_station, to_station, hour_of_week,
                    count(*) as n, median(travel_s) as p50
                from s_{name} group by all""")
    sizes = {name: _one(con, f"""
        select (select count(*) from s_{name}), (select count(*) from c_{name}),
            (select count(distinct (route_id, direction_id, from_station, to_station)) from c_{name})""")
        for name in ("now", "pattern", "both")}
    lost = _one(con, "select count(*) from old_segments where in_baseline and at_origin")[0]
    shared, moved_10 = _one(con, """
        select count(*), count(*) filter (where abs(b.p50 - n.p50) > 10)
        from c_both as b join c_now as n
            using (route_id, direction_id, from_station, to_station, hour_of_week)""")
    by_thickness = {r[0]: r[1:] for r in _all(con, """
        select n.n >= 5, count(*),
            count(*) filter (where b.p50 - n.p50 > 10), count(*) filter (where n.p50 - b.p50 > 10),
            count(*) filter (where b.p50 - n.p50 > 30), count(*) filter (where n.p50 - b.p50 > 30)
        from c_both as b join c_now as n
            using (route_id, direction_id, from_station, to_station, hour_of_week)
        group by 1""")}
    big_moves = _all(con, """
        select route_id, direction_id, f.name, t.name, hour_of_week, n.n, b.n, n.p50, b.p50
        from c_both as b
        join c_now as n using (route_id, direction_id, from_station, to_station, hour_of_week)
        left join names as f on f.station = from_station
        left join names as t on t.station = to_station
        where n.n >= 5 and abs(b.p50 - n.p50) > 30
        order by b.p50 - n.p50 desc, 1, 3, 5""")
    segment_diff = """
        select x.route_id, x.direction_id, f.name, t.name, sum(x.n)
        from c_{a} as x
        left join names as f on f.station = x.from_station
        left join names as t on t.station = x.to_station
        where not exists (
            select 1 from c_{b} as y
            where y.route_id = x.route_id and y.direction_id = x.direction_id
                and y.from_station = x.from_station and y.to_station = x.to_station)
        group by all order by 5 desc, 1, 3"""
    return {
        "sizes": sizes, "lost": lost, "shared": shared, "moved_10": moved_10,
        "by_thickness": by_thickness, "big_moves": big_moves,
        "new_segments": _all(con, segment_diff.format(a="both", b="now")),
        "dropped_segments": _all(con, segment_diff.format(a="now", b="both")),
    }


def _quantile(values, q: float) -> float:
    """quantile_cont: linear between the two nearest ranks."""
    s = sorted(values)
    pos = (len(s) - 1) * q
    lo = int(pos)
    hi = min(lo + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def _bootstrap(mid_excess: list[float], n: int, mid_x90: float, seed: str,
               draws: int = BOOTSTRAP_DRAWS) -> tuple[float, float]:
    """The noise of diff when starts run like mid-trip runs: the p90 of n
    mid-trip excesses drawn with replacement, minus the mid-trip p90, over
    `draws` draws. Returns its 95th and 99th percentiles. Seeded by the pair,
    so a rerun gives the same numbers."""
    rng = random.Random(seed)
    null = [_quantile(rng.choices(mid_excess, k=n), 0.9) - mid_x90 for _ in range(draws)]
    return _quantile(null, 0.95), _quantile(null, 0.99)


def hold_check(con, min_starts: int = HOLD_MIN_STARTS, min_mid: int = HOLD_MIN_MID,
               excess_s: float = HOLD_EXCESS_S, draws: int = BOOTSTRAP_DRAWS) -> dict:
    """The hold rule for trip starts away from a pattern origin, per station
    pair: which pairs it holds, how close the others come, and the noise."""
    con.execute(HOLD_SETUP.format(max_s=MAX_SEGMENT_S, min_starts=min_starts,
                                  min_mid=min_mid, excess_s=excess_s))
    pairs = [dict(zip(HOLD_PAIR_COLUMNS, r)) for r in _all(con, f"""
        select {', '.join(HOLD_PAIR_COLUMNS)} from hold_pairs
        order by diff desc nulls last, route_id, direction_id, from_station, to_station""")]
    mids = {tuple(r[:4]): r[4] for r in _all(con, """
        select route_id, direction_id, from_station, to_station, list(excess order by excess)
        from hold_runs where is_mid group by all""")}
    checked = [p for p in pairs if p["status"] in ("held", "normal")]
    for p in checked:
        key = (p["route_id"], p["direction_id"], p["from_station"], p["to_station"])
        p["null_p95"], p["null_p99"] = _bootstrap(
            mids[key], p["n_matched"], p["mid_x90"], "/".join(map(str, key)), draws)
    by_status = {}
    for s in HOLD_STATUSES:
        group = [p for p in pairs if p["status"] == s]
        by_status[s] = (len(group), sum(p["n_starts"] for p in group),
                        sum(p["n_matched"] for p in group))

    def gap(key):
        held = [p[key] for p in checked if p["status"] == "held" and p[key] is not None]
        normal = [p[key] for p in checked if p["status"] == "normal" and p[key] is not None]
        return (min(held) if held else None, max(normal) if normal else None)

    # Unchecked starts, against the pair's mid-trip median over all hours:
    # few of them have a mid-trip median in their own hour.
    unchecked = """
        with m as (
            select route_id, direction_id, from_station, to_station, median(travel_s) as med
            from hold_runs where is_mid
            group by all
        )
        select {cols}
        from hold_runs as r
        join hold_pairs as p using (route_id, direction_id, from_station, to_station)
        left join m using (route_id, direction_id, from_station, to_station)
        where r.is_start and p.status in ('too_few_starts', 'too_few_mid_trip') {extra}"""
    few = _one(con, unchecked.format(extra="and p.n_mid > 0", cols="""
        count(distinct (r.route_id, r.direction_id, r.from_station, r.to_station)), count(*),
        quantile_cont(r.travel_s - m.med, 0.5), quantile_cont(r.travel_s - m.med, 0.9),
        count(*) filter (where r.travel_s - m.med > 120),
        count(*) filter (where r.travel_s - m.med > 300)"""))
    few_over_300 = _all(con, unchecked.format(extra="and r.travel_s - m.med > 300", cols="""
        r.route_id, r.direction_id, r.from_station_name, r.to_station_name, r.service_date,
        r.vehicle_id, r.travel_s, r.travel_s - m.med, p.n_starts, p.status""")
        + " order by 8 desc, 5, 6")
    return {
        "pairs": pairs, "checked": checked, "by_status": by_status,
        "gap": gap("diff"), "gap_same": gap("diff_same"),
        "noisy_held": [p for p in checked if p["status"] == "held" and p["diff"] <= p["null_p99"]],
        "few": few, "few_over_300": few_over_300,
        "no_mid": [p for p in pairs if p["n_mid"] == 0],
        "min_starts": min_starts, "min_mid": min_mid, "excess_s": excess_s, "draws": draws,
    }


def duration_tail(con) -> dict:
    """The upper bound on a segment's duration, and the overtaking check on
    every segment past it and on the long ones away from an origin.

    started_during counts the other runs of the pair whose from arrival falls
    inside the segment, overtakers included. On a segment nobody overtook it
    tells a held-up line (others started behind it) from a pair nobody else
    ran, where the check says nothing."""
    same_trip_max = _one(con, "select max(travel_s) from runs where same_trip")[0]
    below, above = _one(con, f"""
        select max(travel_s) filter (where travel_s <= {MAX_SEGMENT_S}),
            min(travel_s) filter (where travel_s > {MAX_SEGMENT_S})
        from runs where not at_origin""")
    others = """
        (select count(*) from runs as o
         where o.service_date = r.service_date
            and o.route_id = r.route_id
            and o.direction_id = r.direction_id
            and o.from_station = r.from_station
            and o.to_station = r.to_station
            and o.vehicle_id <> r.vehicle_id
            and not o.coupled
            and o.arrival_time > r.arrival_time
            and {cond})"""
    listed = _all(con, f"""
        select r.route_id, r.direction_id, r.from_station_name, r.to_station_name,
            r.service_date, r.vehicle_id, r.travel_s, r.at_origin, r.linked,
            {others.format(cond="o.next_arrival_time < r.next_arrival_time")} as overtaken_by,
            {others.format(cond="o.arrival_time < r.next_arrival_time")} as started_during
        from runs as r
        where r.travel_s > {MAX_SEGMENT_S} or (r.travel_s >= {LONG_RUN_S} and not r.at_origin)
        order by r.travel_s desc, r.service_date, r.vehicle_id""")
    return {
        "same_trip_max": same_trip_max, "longest_below": below, "shortest_above": above,
        "over": [r for r in listed if r[6] > MAX_SEGMENT_S],
        "long": [r for r in listed if r[6] <= MAX_SEGMENT_S],
    }


# ---------------------------------------------------------------- report

def _n(x) -> str:
    return f"{x:,}"


def _pct(a, b) -> str:
    if not b:
        return "n/a"
    share = 100 * a / b
    return f"{share:.2f}%" if 0 < share < 1 else f"{share:.1f}%"


def _s(x, sign: bool = True) -> str:
    """Seconds: whole numbers without decimals, a sign on excesses."""
    if x is None:
        return ""
    x = round(float(x), 1)
    if x == 0:
        return "0"
    text = f"{x:,.0f}" if x == round(x) else f"{x:,.1f}"
    return f"+{text}" if sign and x > 0 else text


def _table(header, body) -> list[str]:
    out = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    out += ["| " + " | ".join(str(c) for c in row) + " |" for row in body]
    return out


def _direction(route, direction) -> str:
    return f"{route} {direction}"


def render(r: dict) -> str:
    out = ["# ADDED trips, trip id changes and trip-start segments", ""]

    a = r["added"]
    out += ["## ADDED trips", "",
            f"ADDED trips carry {_n(a['added'])} of the {_n(a['arrivals'])} arrivals "
            f"({_pct(a['added'], a['arrivals'])}).", ""]
    out += _table(["line", "ADDED trip_ids", "ADDED arrivals", "share of the line",
                   "median arrivals per trip_id", "trip_ids with one arrival"],
                  [(x["line"], _n(x["trip_ids"]), _n(x["arrivals"]),
                    _pct(x["arrivals"], x["line_arrivals"]), _s(x["median"], sign=False),
                    _n(x["one_arrival"])) for x in a["lines"]])
    ip = a["in_place_trip_changed"]
    if ip:
        out += ["", f"Silver trip changes at a stop (`in_place.trip_changed`) on complete days: "
                f"{_n(min(ip.values()))} to {_n(max(ip.values()))} a day."]
    out.append("")

    p = r["pairs"]
    out += ["## 1. Adjacent pairs dropped for a trip change", "",
            f"{_n(p['pairs'])} pairs. ADDED: {_n(p['from_added_only'])} from an ADDED trip, "
            f"{_n(p['to_added_only'])} to one, {_n(p['both_added'])} both. "
            f"{_n(p['scheduled'])} are scheduled to scheduled.", ""]
    out += _table(["silver departure between the arrivals", "pairs", "ADDED"],
                  [(label, _n(p["by_departure"].get(k, (0, 0))[0]),
                    _n(p["by_departure"].get(k, (0, 0))[1]))
                   for k, label in DEPARTURE_LABELS.items()])
    out += ["", f"A departure exists in {_n(p['linked'])} pairs ({_pct(p['linked'], p['pairs'])}). "
            f"{_n(p['at_origin'])} pairs start at a pattern's first station "
            f"({_n(p['linked_at_origin'])} of them with a departure):", ""]
    out += _table(["from station", "routes", "pairs", "p50, s"],
                  [(name, ", ".join(routes), _n(k), _s(med, sign=False))
                   for name, routes, k, med in p["origins"]])
    out += ["", "Travel time against the median of the same segment's mid-trip runs, "
            "for pairs not at a pattern origin:", ""]
    body = []
    for k, label in DEPARTURE_LABELS.items():
        if k in p["excess"]:
            n, with_med, x50, x90, o60, o300 = p["excess"][k]
            body.append((label, _n(n), _n(with_med), _s(x50), _s(x90), _n(o60), _n(o300)))
    n, x50, x90, o60, o300 = p["mid"]
    body.append(("mid-trip segments, for reference", _n(n), _n(n), _s(x50), _s(x90),
                 f"{_n(o60)} ({_pct(o60, n)})", f"{_n(o300)} ({_pct(o300, n)})"))
    out += _table(["pairs", "n", "with a median", "excess p50, s", "excess p90, s",
                   "over +60 s", "over +300 s"], body)
    if p["longest"]:
        d, route, vehicle, f, t, trip, next_trip, s = p["longest"]
        out += ["", f"Longest linked pair: {vehicle} ({route}) on {d}, {f} on trip {trip} to {t} "
                f"on trip {next_trip}, {_n(round(s))} s."]
    out.append("")

    st = r["starts"]
    at_o = st["starts"].get(True, (0, 0, 0))
    away = st["starts"].get(False, (0, 0, 0))
    out += ["## 2. Segments kept out of the baseline by from_trip_start", "",
            f"{_n(at_o[0] + away[0])} segments start a trip:",
            f"- {_n(at_o[0])} at the first station of a selected pattern ({_n(at_o[1])} of them ADDED).",
            f"- {_n(away[0])} elsewhere ({_n(away[1])} ADDED, {_n(away[2])} also coupled duplicates).",
            f"- Segments at a pattern origin that are not trip starts: "
            + (", ".join(f"{_n(k)} {f} to {t} ({route})" for route, f, t, k in st["origin_not_start"])
               or "none") + ".", ""]
    body = []
    for added, label in ((False, "scheduled"), (True, "ADDED")):
        if added in st["excess"]:
            n, with_med, x50, x90, o60, o300 = st["excess"][added]
            body.append((label, f"{_n(n)} ({_n(with_med)})", _s(x50), _s(x90),
                         _pct(o60, with_med), _n(o300)))
    n, x50, x90, o60, o300 = st["mid"]
    body.append(("mid-trip segments, for reference", _n(n), _s(x50), _s(x90), _pct(o60, n), _n(o300)))
    out += ["Trip starts not at a pattern origin and not coupled, against the mid-trip median "
            "of the same segment:", ""]
    out += _table(["trip starts not at a pattern origin", "n (with a mid-trip median)",
                   "excess p50, s", "excess p90, s", "share over +60 s", "over +300 s"], body)
    no_mid_total = sum(row[-1] for row in st["no_mid"])
    out += ["", f"Segments with no mid-trip runs to compare with: {_n(no_mid_total)}."]
    out += [f"- {f} to {t} ({_direction(route, d)}): {_n(k)}" for route, d, f, t, k in st["no_mid"]]
    if st["turnarounds"]:
        out += ["", "Silver events at the terminals that turn around in place, by direction:"]
        seen = {}
        for name, kind, d, k in st["turnarounds"]:
            seen.setdefault(name, []).append(f"{kind} direction {d}: {_n(k)}")
        out += [f"- {name}: " + ", ".join(v) for name, v in seen.items()]
    out += ["", f"Holding points: from stations with at least {HOLDING_MIN_OVER_120} trip starts "
            "more than 120 s over the mid-trip median.", ""]
    out += _table(["route", "direction", "from station", "starts", "over +120 s", "excess p90"],
                  [(route, d, f, _n(n), _n(o120), _s(x90)) for route, d, f, n, o120, x90 in st["holding"]])
    out.append("")

    b = r["breaks"]
    tot = [sum(row[i] for row in b["per_day"]) for i in range(1, 7)]
    out += ["## 3. Chain breaks from trip changes on ADDED trips", "",
            "Complete days:", ""]
    out += _table(["day", "trip_change breaks", "involving ADDED", "ADDED, same route and direction",
                   "no arrival after an ADDED break", "of those, same route and direction",
                   "no arrival after a scheduled-only break"],
                  [(d.strftime("%a %m-%d"), *(_n(x) for x in row)) for d, *row in b["per_day"]]
                  + [("total", *(_n(x) for x in tot))])
    k = b["days_complete"] or 1
    out += ["",
            f"- Over all {b['replayed_days']} replayed days, {_n(b['added_all_days'])} trip_change "
            "breaks involve an ADDED trip.",
            f"- On complete days, {_n(tot[1] - tot[2])} of the {_n(tot[1])} ADDED breaks change route "
            f"or direction too. Scheduled-only breaks lose {_n(round(tot[5] / k))} arrivals a day.",
            f"- ADDED breaks lose {_n(round(tot[3] / k))} arrivals a day out of "
            f"{_n(round(b['arrivals_complete'] / k))} ({_pct(tot[3], b['arrivals_complete'])}); "
            f"mid-line ones {_n(round(tot[4] / k))} a day: "
            + (", ".join(f"{route} {_n(n)}" for route, n in b["mid_line_by_route"]) or "none") + ".",
            f"- Each ADDED break also loses the departure from the old stop: "
            f"{_n(round(tot[1] / k))} a day."]
    m = b["replay_matches"]
    bad = [str(d) for d, ok in m.items() if not ok]
    out += [f"- The replay's event and chain-break counts equal the stored silver quality files on "
            f"{sum(m.values())} of {len(m)} days" + (f" (not on {', '.join(bad)})." if bad else ".")]
    out.append("")

    c = r["both"]
    out += ["## Both changes together", "",
            "The segment baseline with segments from a pattern origin left out instead of trip "
            "starts, then with trip-changed pairs linked by any departure as well:", ""]
    labels = {"now": "now", "pattern": "pattern-based start rule",
              "both": "pattern rule and departure link"}
    out += _table(["", "samples", "cells", "segments"],
                  [(labels[k], *(_n(x) for x in c["sizes"][k])) for k in labels])
    thick = c["by_thickness"].get(True, (0, 0, 0, 0, 0))
    thin = c["by_thickness"].get(False, (0, 0, 0, 0, 0))
    net = c["sizes"]["pattern"][0] - c["sizes"]["now"][0]
    out += ["",
            f"- The pattern rule adds {_n(net + c['lost'])} samples and loses {_n(c['lost'])} "
            f"(net {net:+,}); the link adds {_n(c['sizes']['both'][0] - c['sizes']['pattern'][0])}.",
            f"- Of the {_n(c['shared'])} cells in both baselines, {_n(c['moved_10'])} move their p50 "
            "by more than 10 s.",
            f"- Cells with n >= 5 ({_n(thick[0])}): {_n(thick[1])} up and {_n(thick[2])} down by more "
            f"than 10 s; {_n(thick[3])} up and {_n(thick[4])} down by more than 30 s.",
            f"- Cells with n < 5 ({_n(thin[0])}): {_n(thin[3])} up and {_n(thin[4])} down by more "
            "than 30 s.", ""]
    if c["big_moves"]:
        out += _table(["route", "direction", "from", "to", "hour of week", "n now", "n after",
                       "p50 now", "p50 after"],
                      [(route, d, f, t, h, _n(n0), _n(n1), _s(p0, sign=False), _s(p1, sign=False))
                       for route, d, f, t, h, n0, n1, p0, p1 in c["big_moves"]])
        out.append("")
    out += ["Segments that get a baseline: "
            + (", ".join(f"{f} to {t} ({_direction(route, d)}, {_n(k)})"
                         for route, d, f, t, k in c["new_segments"]) or "none") + ".",
            "Segments that lose it: "
            + (", ".join(f"{f} to {t} ({_direction(route, d)}, {_n(k)})"
                         for route, d, f, t, k in c["dropped_segments"]) or "none") + ".", ""]

    out += _render_holds(r["holds"]) + _render_duration(r["duration"])
    return "\n".join(out).rstrip("\n") + "\n"


def _render_holds(h: dict) -> list[str]:
    out = ["## Holds at trip starts, per station pair", "",
           "Segments on one trip or linked by a departure, on baseline days, not coupled "
           f"duplicates and not over {_n(MAX_SEGMENT_S)} s. A trip start is the first arrival of "
           "a trip away from a pattern origin, linked or not; a mid-trip run is on one trip and "
           "not the first of it. A run's excess is its travel_s minus the median of the pair's "
           "mid-trip runs in the same hour of week, so only hour-matched starts have one. "
           f"A pair is held when the p90 of its starts' excess is more than {_s(h['excess_s'], sign=False)} s "
           "over the p90 of its mid-trip runs' excess, given at least "
           f"{_n(h['min_starts'])} hour-matched starts and {_n(h['min_mid'])} mid-trip runs.", ""]
    labels = {"held": "held", "normal": "normal", "too_few_starts": "too few hour-matched starts",
              "too_few_mid_trip": "too few mid-trip runs"}
    out += _table(["status", "pairs", "starts", "hour-matched starts"],
                  [(labels[s], *(_n(x) for x in h["by_status"][s])) for s in HOLD_STATUSES])
    out += ["", f"The pairs checked. Noise: the same p90 difference for as many mid-trip runs, "
            f"drawn with replacement, as the pair has hour-matched starts ({_n(h['draws'])} draws, "
            "seeded by the pair), at its 95th and 99th percentiles.", ""]
    out += _table(["route", "direction", "from", "to", "starts (same trip)", "hour-matched (same trip)",
                   "mid-trip runs", "raw p90 diff, s", "excess p90 diff, s (same-trip starts)",
                   "noise p95, s", "noise p99, s", "status"],
                  [(p["route_id"], p["direction_id"], p["from_name"], p["to_name"],
                    f"{_n(p['n_starts'])} ({_n(p['n_starts_same'])})",
                    f"{_n(p['n_matched'])} ({_n(p['n_matched_same'])})", _n(p["n_mid"]),
                    _s(p["raw_diff"]), f"{_s(p['diff'])} ({_s(p['diff_same'])})",
                    _s(p["null_p95"]), _s(p["null_p99"]), p["status"]) for p in h["checked"]])
    (held, normal), (held_same, normal_same) = h["gap"], h["gap_same"]
    out += ["",
            f"- Lowest held pair {_s(held)} s, highest normal pair {_s(normal)} s; with same-trip "
            f"starts only, {_s(held_same)} s and {_s(normal_same)} s.",
            "- Held pairs inside their own noise (diff at or below the noise p99): "
            + (", ".join(f"{p['from_name']} to {p['to_name']} ({_direction(p['route_id'], p['direction_id'])}, "
                         f"n {_n(p['n_matched'])}, {_s(p['diff'])} s against {_s(p['null_p99'])} s)"
                         for p in h["noisy_held"]) or "none") + "."]
    pairs, n, x50, x90, o120, o300 = h["few"]
    out += [f"- Unchecked starts at pairs with some mid-trip runs, against the pair's mid-trip "
            f"median over all hours: {_n(n)} at {_n(pairs)} pairs, excess p50 {_s(x50)} s, "
            f"p90 {_s(x90)} s, {_n(o120)} over +120 s and {_n(o300)} over +300 s."]
    out += [f"  - {f} to {t} ({_direction(route, d)}) on {day}, {vehicle}: {_n(round(s))} s, "
            f"{_s(x)} s ({_n(k)} starts, {status})"
            for route, d, f, t, day, vehicle, s, x, k, status in h["few_over_300"]]
    no_mid = h["no_mid"]
    out += [f"- Pairs with no mid-trip runs at all: {_n(len(no_mid))}, with "
            f"{_n(sum(p['n_starts'] for p in no_mid))} starts."]
    out += [f"  - {p['from_name']} to {p['to_name']} ({_direction(p['route_id'], p['direction_id'])}): "
            f"{_n(p['n_starts'])}" for p in no_mid]
    out.append("")
    return out


def _render_duration(d: dict) -> list[str]:
    def rows(listed, origin):
        return [(route, direction, f, t, day, vehicle, _n(round(s)),
                 *(("yes" if at_origin else "no",) if origin else ()),
                 "yes" if linked else "no", _n(k), _n(started))
                for route, direction, f, t, day, vehicle, s, at_origin, linked, k, started in listed]

    over, long = d["over"], d["long"]
    below, above = d["longest_below"], d["shortest_above"]
    out = ["## Duration bound", "",
           f"Segments on one trip or linked by a departure, coupled duplicates included. A segment "
           f"over {_n(MAX_SEGMENT_S)} s is implausible. It is overtaken when another vehicle, not "
           "a coupled duplicate, runs the same pair on the same day with a later from arrival "
           "and an earlier to arrival.", "",
           f"- Segments on one trip take at most {_n(round(d['same_trip_max'] or 0))} s.",
           f"- Away from a pattern origin, the longest segment up to the bound takes "
           + (f"{_n(round(below))} s" if below is not None else "none")
           + " and the shortest over it "
           + (f"{_n(round(above))} s" if above is not None else "none") + "."
           + (f" The bound is {MAX_SEGMENT_S / below:.1f} times the longest one below it." if below else ""),
           f"- {_n(sum(1 for r in over if r[9] > 0))} of the {_n(len(over))} segments over the "
           "bound are overtaken.",
           "- started during: other runs of the pair whose from arrival falls inside the segment, "
           "overtakers included.", ""]
    out += _table(["route", "direction", "from", "to", "day", "vehicle", "travel, s",
                   "from an origin", "linked", "overtaken by", "started during"], rows(over, True))
    behind = sum(1 for r in long if r[9] == 0 and r[10] > 0)
    alone = sum(1 for r in long if r[10] == 0)
    out += ["", f"Segments away from a pattern origin from {_n(LONG_RUN_S)} s up to the bound: "
            f"{_n(len(long))}, {_n(sum(1 for r in long if r[9] > 0))} of them overtaken. In "
            f"{_n(behind)} another train started the pair during the segment without passing it; in "
            f"{_n(alone)} no other train ran the pair meanwhile, so the check says nothing.", ""]
    out += _table(["route", "direction", "from", "to", "day", "vehicle", "travel, s", "linked",
                   "overtaken by", "started during"], rows(long, False))
    out.append("")
    return out


def report(data: Path, gold: Path, bronze: Path, log=None) -> str:
    quality_dir = data / "silver" / "stop_events_quality"
    breaks, same = replay(bronze, quality_dir, log=log)
    con = connect(data, gold, breaks)
    return render({
        "added": added_share(con, quality_dir),
        "pairs": trip_changed_pairs(con),
        "starts": trip_starts(con),
        "breaks": chain_breaks(con, same),
        "both": both_changes(con),
        "holds": hold_check(con),
        "duration": duration_tail(con),
    })


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ADDED trips, trip id changes and trip-start segments.")
    parser.add_argument("--data", type=Path, default=Path("data"),
                        help="root holding silver/ and reference/")
    parser.add_argument("--gold", type=Path, help="gold Parquet directory (default <data>/gold)")
    parser.add_argument("--bronze", type=Path, help="bronze root (default <data>/bronze/mbta)")
    args = parser.parse_args(argv)
    gold = args.gold or args.data / "gold"
    bronze = args.bronze or args.data / "bronze" / "mbta"
    missing = [str(p) for p in (gold / "station_arrivals.parquet", gold / "coupled_pairs.parquet",
                                gold / "service_days.parquet") if not p.exists()]
    if missing:
        print("missing " + ", ".join(missing) + "; run dbt build first", file=sys.stderr)
        return 1
    print(report(args.data, gold, bronze, log=lambda s: print(s, file=sys.stderr)), end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
