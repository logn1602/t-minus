"""Gold dbt models on hand-written silver and reference data (tests/gold_fixtures.py).

dbt builds once per module into a temp directory; each test reads the
Parquet marts it wrote. No network: dbt usage stats are off in the project.
"""

from datetime import date, timedelta

import pyarrow.parquet as pq
import pytest

from processing import gtfs_snapshots
from tests.gold_fixtures import (
    DAYS, SNAP_A, SNAP_B, at_8, run_dbt, write_reference, write_silver,
)

D24, D26, D30, D01, D02 = (date(2026, 11, 24), date(2026, 11, 26), date(2026, 11, 30),
                           date(2026, 12, 1), date(2026, 12, 2))
T0 = at_8(D30)


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("gold")
    data = tmp / "data"
    root = write_reference(data, tmp)
    write_silver(data)
    result = run_dbt(data, tmp / "out")
    assert result.success, result.exception
    return {"data": data, "out": tmp / "out", "gtfs": root}


def rows(built, model):
    return pq.read_table(built["out"] / f"{model}.parquet").to_pylist()


def arrival(arrivals, day, vehicle, stop_id):
    [row] = [r for r in arrivals
             if r["service_date"] == day and r["vehicle_id"] == vehicle and r["stop_id"] == stop_id]
    return row


# service_days

def test_each_day_says_whether_the_baseline_uses_it(built):
    days = {r["service_date"]: r for r in rows(built, "service_days")}
    assert list(days) == [D24, D26, D30, D01, D02]
    assert {d: r["baseline_status"] for d, r in days.items()} == {
        D24: "included", D26: "holiday", D30: "included", D01: "included", D02: "partial",
    }
    assert [d for d, r in days.items() if r["in_baseline"]] == [D24, D30, D01]
    assert days[D26]["holiday_description"] == "Holiday (Sunday schedule)"
    assert days[D01]["modified_routes"] == ["Green-X"]
    assert days[D30]["modified_routes"] == []


def test_each_day_uses_the_snapshot_adr_0002_picks(built):
    snaps = gtfs_snapshots.list_snapshots(built["gtfs"])
    assert sorted(s.id for s in snaps) == [SNAP_A, SNAP_B]
    days = {r["service_date"]: r["snapshot_id"] for r in rows(built, "service_days")}
    assert days == {d: gtfs_snapshots.snapshot_for(d, snaps).id for d in days}
    assert days[D24] == SNAP_A and days[D26] == SNAP_B


def test_a_complete_day_no_snapshot_covers_fails_the_build(tmp_path):
    data = tmp_path / "data"
    write_reference(data, tmp_path, snapshots=("B",))
    write_silver(data, {d: DAYS[d] for d in (D24, D30)})  # 11-24 is before B starts
    result = run_dbt(data, tmp_path / "out")
    assert not result.success
    failed = sorted(r.node.name for r in result.result if r.status in ("fail", "error"))
    assert failed == ["not_null_service_days_snapshot_id", "not_null_station_arrivals_snapshot_id"]


# station_arrivals

def test_one_row_per_silver_arrival_on_complete_days(built):
    arrivals = rows(built, "station_arrivals")
    expected = {d: sum(len(stops) for *_, stops in trips)
                for d, (complete, trips) in DAYS.items() if complete}
    got = {}
    for r in arrivals:
        got[r["service_date"]] = got.get(r["service_date"], 0) + 1
    assert got == expected
    assert D02 not in got


def test_arrivals_are_at_their_parent_station_with_the_days_snapshot(built):
    arrivals = rows(built, "station_arrivals")
    assert {r["snapshot_id"] for r in arrivals if r["service_date"] == D24} == {SNAP_A}
    assert {r["snapshot_id"] for r in arrivals if r["service_date"] != D24} == {SNAP_B}
    r = arrival(arrivals, D30, "v1", "b1")
    assert (r["parent_station"], r["parent_station_name"]) == ("place-b", "Beta")


def test_observed_arrivals_use_event_time_and_inferred_ones_prev_time(built):
    arrivals = rows(built, "station_arrivals")
    observed = arrival(arrivals, D30, "v1", "a1")
    assert observed["arrival_time"] == T0
    assert (observed["arrival_estimate"], observed["window_s"]) == ("event_time", 10)
    inferred = arrival(arrivals, D30, "v2", "b0")
    assert inferred["inferred"]
    assert inferred["arrival_time"] == T0 + timedelta(seconds=720)
    assert inferred["event_time"] == T0 + timedelta(seconds=760)
    assert (inferred["arrival_estimate"], inferred["window_s"]) == ("prev_time", 40)
    assert str(inferred["arrival_time"].tzinfo) == "UTC"


def test_a_second_arrival_at_the_same_station_on_one_trip_is_a_repeat(built):
    arrivals = rows(built, "station_arrivals")
    repeats = [(r["service_date"], r["vehicle_id"], r["stop_id"]) for r in arrivals if r["is_repeat"]]
    assert repeats == [(D30, "v1", "b1")]


def test_each_trip_gets_the_one_pattern_that_fits_its_stations(built):
    arrivals = [r for r in rows(built, "station_arrivals") if r["service_date"] == D30]
    trips = {r["trip_id"]: (r["branch"], r["branch_unresolved"]) for r in arrivals}
    assert trips == {
        "t1": ("Red-1-0", None), "t2": ("Red-1-0", None),
        "t3": ("Red-3-0", None), "t4": ("Red-3-0", None),
        "t5": (None, "trunk_only"),
        "t6": ("Red-3-0", None),       # skips Beta, Delta still decides it
        "t7": (None, "off_pattern"),
        "t8": (None, "conflict"),      # Gamma and Delta on one trip
        "x1": ("Green-X-1-0", None), "x2": ("Green-X-1-0", None),
        "x3": ("Green-X-1-0", None), "x4": ("Green-X-1-0", None),
    }
    off = [(r["vehicle_id"], r["stop_id"]) for r in arrivals if not r["on_branch"]]
    assert sorted(off) == [("v12", "c0"), ("v12", "d0"), ("v5", "a1"), ("v5", "b0"), ("v7", "g0")]
