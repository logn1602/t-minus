"""Hand-written silver and reference data for the gold dbt models, and a way
to run dbt on it.

The network is tests/gtfs_fixtures.py: Red runs Alpha (place-a) - Beta
(place-b) and then Gamma (place-c, pattern Red-1-0) or Delta (place-d,
Red-3-0); Green-X runs Gee (place-g) - Aitch (place-h). Two snapshots:
A (feed 11-15 to 03-01, fetched 11-20) and B (feed 11-26 to 04-03, fetched
12-03), so 11-24 uses A and later days use B.

Days, all with arrivals at 08:00 Boston plus the offsets below:
  11-24 Tue  A, typical
  11-26 Thu  B, Thanksgiving (holiday)
  11-30 Mon  B, typical: the main case, see MAIN
  12-01 Tue  B, typical for Red, modified service for Green-X; trip starts
             held at Beta northbound
  12-02 Wed  partial (bronze did not cover the day)

The hold check needs 20 starts and 20 mid-trip runs per station pair; the
fixture has two of each, so the builds pass HOLD_VARS.
"""

import json
import os
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from processing import gtfs_snapshots
from processing.build_silver import SCHEMA
from processing.gtfs_tables import build_tables
from tests.gtfs_fixtures import write_gtfs

GOLD_PROJECT = Path(__file__).resolve().parents[1] / "gold"
ROUTES = ["Red", "Green-X"]

SNAP_A = "2026-11-20_fall-2026-2026-11-20t12-00-00-00-00-version-a"
SNAP_B = "2026-12-03_winter-2027-2026-12-03t14-41-27-00-00-version-d"

HOLD_VARS = {"hold_min_starts": 2, "hold_min_mid": 2}


# 08:00 Boston (EST, UTC-5) on each day.
def at_8(d):
    return datetime(d.year, d.month, d.day, 13, 0, tzinfo=timezone.utc)


# A trip: (vehicle, route, direction, trip, [(stop_id, seconds after 08:00), ...]).
# A stop given as (stop_id, prev_s, event_s, "inferred") is an inferred arrival,
# and one given as (stop_id, "departure", event_s) is a departure on that trip.
MAIN = [
    ("v1", "Red", 0, "t1", [("a1", 0), ("a1", "departure", 30),                 # same trip: not used
                            ("b0", 120), ("b1", 150), ("c0", 300)]),             # b1: berth repeat
    ("v3", "Red", 0, "t3", [("a1", 300), ("b0", 420), ("d0", 600)]),
    ("v5", "Red", 0, "t5", [("a1", 450), ("b0", 570)]),                           # trunk only
    ("v2", "Red", 0, "t2", [("a1", 600), ("b0", 720, 760, "inferred"), ("c0", 900)]),
    ("v4", "Red", 0, "t4", [("a1", 900), ("b0", 1020), ("d0", 1200)]),
    ("v6", "Red", 0, "t6", [("a1", 1500), ("d0", 1800)]),                         # skips Beta
    ("v7", "Red", 0, "t7", [("g0", 2000)]),                                       # off pattern
    ("v12", "Red", 0, "t8", [("c0", 1000), ("d0", 1300)]),                        # both branches: conflict
    ("v8", "Green-X", 0, "x1", [("g0", 100), ("h0", 400)]),
    ("v9", "Green-X", 0, "x2", [("g0", 105), ("h0", 404)]),                       # coupled with v8
    ("v10", "Green-X", 0, "x3", [("g0", 700), ("h0", 1000)]),
    ("v11", "Green-X", 0, "x4", [("g0", 706), ("h0", 1100)]),                     # with v10 at Gee only
    ("v13", "Green-X", 0, "x5", [("g0", 1300), ("h0", 1600)]),
    ("v14", "Green-X", 0, "x5", [("g0", 1300), ("h0", 1603)]),                    # coupled, same trip
    ("v15", "Green-X", 0, "x6", [("g0", 1900), ("h0", 2200)]),
    ("v16", "Green-X", 0, "x7", [("g0", 1905)]),                                  # coupled, nothing to check
    ("v17", "Green-X", 0, "x8", [("g0", 2500)]),                                  # new trip_id at the
    ("v17", "Green-X", 0, "x9", [("h0", 2800)]),                                  # next station
    ("v19", "Red", 1, "n6", [("c1", 2000), ("b1", 2180)]),                        # the same at Beta, but
    ("v19", "Red", 1, "ADDED-n7", [("b1", "departure", 5800), ("a1", 5950)]),     # parked: v20 passes it
    ("v20", "Red", 1, "n8", [("d1", 2400), ("b1", 2580)]),                        # new trip_id at Beta,
    ("v20", "Red", 1, "ADDED-n9", [("b1", "departure", 2620), ("a1", 2700)]),     # then departs on it
]

DAYS = {
    date(2026, 11, 24): (True, [
        ("v1", "Red", 0, "t1", [("a1", 0), ("b0", 120), ("c0", 300)]),
        ("v2", "Red", 0, "t2", [("a1", 600), ("b0", 720), ("c0", 900)]),
    ]),
    date(2026, 11, 26): (True, [
        ("v1", "Red", 0, "t1", [("a1", 0), ("b0", 120), ("c0", 300)]),
        ("v2", "Red", 0, "t2", [("a1", 900), ("b0", 1020), ("c0", 1200)]),
        ("v27", "Red", 0, "t11", [("b0", 2000), ("c0", 2180)]),                    # starts at Beta
    ]),
    date(2026, 11, 30): (True, MAIN),
    date(2026, 12, 1): (True, [
        ("v1", "Red", 0, "t1", [("a1", 0), ("b0", 130), ("c0", 310)]),
        ("v2", "Red", 0, "t2", [("a1", 540), ("b0", 660), ("c0", 850)]),
        ("v26", "Red", 0, "t10", [("b0", 2000), ("d0", 2190)]),                    # starts one station out
        ("v8", "Green-X", 0, "x1", [("g0", 100), ("h0", 400)]),
        ("v10", "Green-X", 0, "x3", [("g0", 700), ("h0", 1000)]),
        ("v21", "Red", 1, "n21", [("c1", 0), ("b1", 180), ("a1", 300)]),
        ("v23", "Red", 1, "n23", [("d1", 1200), ("b1", 1400), ("a1", 1530)]),
        ("v24", "Red", 1, "n24", [("b1", 2000), ("a1", 2300)]),                    # trip starts at Beta,
        ("v25", "Red", 1, "n25", [("b1", 2600), ("a1", 2860)]),                    # held there
    ]),
    date(2026, 12, 2): (False, [
        ("v1", "Red", 0, "t1", [("a1", 0), ("b0", 100)]),
    ]),
}

CALENDAR_A = """
    service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date
    s1,1,1,1,1,1,0,0,20261115,20270301
    s2,0,0,0,0,0,1,1,20261115,20270301
    b1,1,1,1,1,1,1,1,20261115,20270301
    """


def is_departure(stop):
    return len(stop) == 3 and stop[1] == "departure"


def _silver_rows(day, trips):
    t0, rows, seq = at_8(day), [], 0
    for vehicle, route, direction, trip, stops in trips:
        for i, stop in enumerate(stops):
            seq += 1
            event_type, inferred = "arrival", False
            if len(stop) == 4:
                stop_id, prev_s, event_s, _ = stop
                inferred = True
            elif is_departure(stop):
                stop_id, event_type, event_s = stop
                prev_s = event_s - 10
            else:
                stop_id, event_s = stop
                prev_s = event_s - 10
            rows.append({
                "service_date": day, "event_type": event_type, "vehicle_id": vehicle,
                "route_id": route, "direction_id": direction, "trip_id": trip,
                "stop_id": stop_id, "stop_sequence": i + 1, "visit_index": 0,
                "event_time": t0 + timedelta(seconds=event_s),
                "prev_time": t0 + timedelta(seconds=prev_s), "inferred": inferred,
                "received_at": t0 + timedelta(seconds=event_s + 1),
                "conn": "aaaaaaaa", "seq": seq,
            })
    return rows


def write_silver(data, days=DAYS):
    for day, (complete, trips) in days.items():
        part = data / "silver" / "stop_events" / f"service_date={day}" / "part-0.parquet"
        part.parent.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist(_silver_rows(day, trips), schema=SCHEMA), part)
        qpath = data / "silver" / "stop_events_quality" / f"service_date={day}.json"
        qpath.parent.mkdir(parents=True, exist_ok=True)
        qpath.write_text(json.dumps({"service_date": day.isoformat(), "complete": complete}))


def write_reference(data, tmp, snapshots=("A", "B")):
    root, ref = data / "reference" / "gtfs", data / "reference"
    made = []
    if "A" in snapshots:
        src = write_gtfs(tmp / "src" / "a.zip", version="Fall 2026, 2026-11-20T12:00:00+00:00, version A",
                         start="20261115", end="20270301", calendar=CALENDAR_A)
        made.append(gtfs_snapshots.fetch(root, src.as_uri(),
                                         now=datetime(2026, 11, 20, 18, tzinfo=timezone.utc)).snapshot)
    if "B" in snapshots:
        src = write_gtfs(tmp / "src" / "b.zip")
        made.append(gtfs_snapshots.fetch(root, src.as_uri(),
                                         now=datetime(2026, 12, 3, 18, tzinfo=timezone.utc)).snapshot)
    for snap in made:
        build_tables(snap.path, ref)
    return root


@contextmanager
def _env(**values):
    old = {k: os.environ.get(k) for k in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def run_dbt(data, gold, *args, extra_vars=None):
    """dbt build over data, writing gold to gold/, with extra_vars added to
    --vars. Returns the dbtRunnerResult."""
    from dbt.cli.main import dbtRunner

    gold.mkdir(parents=True, exist_ok=True)
    dbt_vars = {"data_dir": str(data), "routes": ROUTES, **(extra_vars or {})}
    with _env(GOLD_DUCKDB=str(gold / "gold.duckdb"), GOLD_DIR=str(gold), DO_NOT_TRACK="1"):
        return dbtRunner().invoke([
            "build", "--project-dir", str(GOLD_PROJECT), "--profiles-dir", str(GOLD_PROJECT),
            "--target-path", str(gold / "target"), "--log-path", str(gold / "logs"),
            "--vars", json.dumps(dbt_vars),
            "--exclude", "tag:hand_checked", "--quiet", *args,
        ])
