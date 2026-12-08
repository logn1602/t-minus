"""Gold dbt models on hand-written silver and reference data (tests/gold_fixtures.py).

dbt builds once per module into a temp directory; each test reads the
Parquet marts it wrote. No network: dbt usage stats are off in the project.
"""

from datetime import date, timedelta

import pyarrow.parquet as pq
import pytest

from processing import gtfs_snapshots
from tests.gold_fixtures import (
    DAYS, HOLD_VARS, SNAP_A, SNAP_B, at_8, is_departure, run_dbt, write_reference, write_silver,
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
    result = run_dbt(data, tmp / "out", extra_vars=HOLD_VARS)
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
    expected = {d: sum(not is_departure(s) for *_, stops in trips for s in stops)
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
        "x5": ("Green-X-1-0", None), "x6": ("Green-X-1-0", None), "x7": ("Green-X-1-0", None),
        "x8": ("Green-X-1-0", None), "x9": ("Green-X-1-0", None),
        "n6": ("Red-1-1", None), "ADDED-n7": (None, "trunk_only"),   # the ADDED trips only
        "n8": ("Red-3-1", None), "ADDED-n9": (None, "trunk_only"),   # reach Alpha
    }
    off = [(r["vehicle_id"], r["stop_id"]) for r in arrivals if not r["on_branch"]]
    assert sorted(off) == [("v12", "c0"), ("v12", "d0"), ("v19", "a1"), ("v20", "a1"),
                           ("v5", "a1"), ("v5", "b0"), ("v7", "g0")]


# headways

def headway_rows(built, day=D30):
    return {(r["parent_station"], r["branch"], r["vehicle_id"]): r
            for r in rows(built, "headways") if r["service_date"] == day}


def test_headways_per_station_and_branch_measured_from_the_previous_kept_arrival(built):
    got = {k: (r["prev_vehicle_id"], r["headway_s"]) for k, r in headway_rows(built).items()}
    assert got == {
        ("place-a", "Red-1-0", "v2"): ("v1", 600),
        ("place-a", "Red-3-0", "v4"): ("v3", 600),
        ("place-a", "Red-3-0", "v6"): ("v4", 600),
        ("place-b", "Red-1-0", "v2"): ("v1", 600),   # v1's berth repeat at b1 is not a train
        ("place-b", "Red-3-0", "v4"): ("v3", 600),
        ("place-c", "Red-1-0", "v2"): ("v1", 600),
        ("place-d", "Red-3-0", "v4"): ("v3", 600),
        ("place-d", "Red-3-0", "v6"): ("v4", 600),
        # v9, v11, v14 and v16 are dropped as coupled: measured from the first of each pair
        ("place-g", "Green-X-1-0", "v10"): ("v8", 600),
        ("place-g", "Green-X-1-0", "v13"): ("v10", 600),
        ("place-g", "Green-X-1-0", "v15"): ("v13", 600),
        ("place-g", "Green-X-1-0", "v17"): ("v15", 600),
        ("place-h", "Green-X-1-0", "v10"): ("v8", 600),
        ("place-h", "Green-X-1-0", "v11"): ("v10", 100),
        ("place-h", "Green-X-1-0", "v13"): ("v11", 500),
        ("place-h", "Green-X-1-0", "v15"): ("v13", 600),
        ("place-h", "Green-X-1-0", "v17"): ("v15", 600),
    }


def test_a_headway_from_an_inferred_arrival_says_so(built):
    h = headway_rows(built)[("place-b", "Red-1-0", "v2")]
    assert (h["arrival_estimate"], h["inferred_any"], h["max_window_s"]) == ("prev_time", True, 40)
    assert h["arrival_time"] == T0 + timedelta(seconds=720)


def test_headways_spanning_an_unresolved_train_are_flagged(built):
    flagged = {k: r["spanned_vehicle_ids"] for k, r in headway_rows(built).items() if r["spans_excluded"]}
    assert flagged == {
        # v5 was only seen at Alpha and Beta: it belongs to one branch, so both are flagged
        ("place-a", "Red-1-0", "v2"): ["v5"],
        ("place-a", "Red-3-0", "v4"): ["v5"],
        ("place-b", "Red-1-0", "v2"): ["v5"],
        ("place-b", "Red-3-0", "v4"): ["v5"],
        ("place-d", "Red-3-0", "v6"): ["v12"],   # conflict trip, between v4 and v6 at Delta
    }
    assert not any(r["spans_excluded"] for d in (D24, D26, D01) for r in headway_rows(built, d).values())


def test_hour_of_week_is_the_boston_clock_hour_from_monday(built):
    assert {r["service_date"]: r["hour_of_week"] for r in rows(built, "headways")} == {
        D24: 32, D26: 80, D30: 8, D01: 32,   # 08:00 Tuesday, Thursday, Monday, Tuesday
    }


def test_every_dropped_coupled_pair_is_checked_for_persistence(built):
    cols = ["parent_station", "kept_vehicle_id", "vehicle_id", "gap_s", "persistence",
            "next_station", "next_gap_s", "prev_station", "prev_gap_s", "persistent"]
    pairs = sorted(tuple(r[c] for c in cols) for r in rows(built, "coupled_pairs"))
    assert pairs == [
        # v11 reaches Aitch 100 s after v10: two trains that met at Gee
        ("place-g", "v10", "v11", 6, "apart", "place-h", 100, None, None, False),
        ("place-g", "v13", "v14", 0, "same_trip", "place-h", 3, None, None, True),
        ("place-g", "v15", "v16", 5, "no_other_arrival", None, None, None, None, False),
        # different trip_ids, together at the next station
        ("place-g", "v8", "v9", 5, "next_station", "place-h", 4, None, None, True),
        ("place-h", "v13", "v14", 3, "same_trip", None, None, "place-g", 0, True),
        ("place-h", "v8", "v9", 4, "previous_station", None, None, "place-g", 5, True),
    ]


# segment_travel_times

def test_segments_join_consecutive_pattern_stations_of_one_vehicle(built):
    got = {(r["vehicle_id"], r["from_station"], r["to_station"]): r["travel_s"]
           for r in rows(built, "segment_travel_times") if r["service_date"] == D30}
    assert got == {
        ("v1", "place-a", "place-b"): 120, ("v1", "place-b", "place-c"): 180,  # from b0, not the b1 repeat
        ("v3", "place-a", "place-b"): 120, ("v3", "place-b", "place-d"): 180,
        ("v5", "place-a", "place-b"): 120,                                       # trunk only still counts
        ("v2", "place-a", "place-b"): 120, ("v2", "place-b", "place-c"): 180,
        ("v4", "place-a", "place-b"): 120, ("v4", "place-b", "place-d"): 180,
        # v6 skips Beta and v12 goes Gamma to Delta: not adjacent on any pattern
        ("v8", "place-g", "place-h"): 300, ("v9", "place-g", "place-h"): 299,
        ("v10", "place-g", "place-h"): 300, ("v11", "place-g", "place-h"): 394,
        ("v13", "place-g", "place-h"): 300, ("v14", "place-g", "place-h"): 303,
        ("v15", "place-g", "place-h"): 300,
        # v17 changes trip between Gee and Aitch with no departure: not a segment.
        # v19 and v20 change trip at Beta and silver saw them depart: linked.
        ("v19", "place-c", "place-b"): 180, ("v19", "place-b", "place-a"): 3770,
        ("v20", "place-d", "place-b"): 180, ("v20", "place-b", "place-a"): 120,
    }


def test_a_trip_change_with_a_departure_in_between_links_the_segment(built):
    segs = {(r["vehicle_id"], r["from_station"]): r
            for r in rows(built, "segment_travel_times") if r["service_date"] == D30}
    seg = segs[("v20", "place-b")]
    assert (seg["trip_id"], seg["to_trip_id"], seg["linked_by_departure"]) == ("n8", "ADDED-n9", True)
    assert (seg["from_trip_start"], seg["from_pattern_origin"], seg["in_baseline"]) == (False, False, True)
    assert seg["from_arrival_time"] == T0 + timedelta(seconds=2580)   # arrival to arrival
    assert {k for k, r in segs.items() if r["linked_by_departure"]} == {
        ("v19", "place-b"), ("v20", "place-b"),
    }
    assert ("v17", "place-g") not in segs


def test_a_segment_over_an_hour_is_implausible_and_checked_for_overtaking(built):
    segs = {(r["service_date"], r["vehicle_id"], r["from_station"]): r
            for r in rows(built, "segment_travel_times")}
    cols = ("travel_s", "implausible_duration", "overtaken_by", "in_baseline")
    # v19 waits at Beta from 08:36 to 09:39; v20 reaches Beta after it and Alpha before it
    assert tuple(segs[(D30, "v19", "place-b")][c] for c in cols) == (3770, True, 1, False)
    assert tuple(segs[(D30, "v20", "place-b")][c] for c in cols) == (120, False, None, True)
    assert [k for k, r in segs.items() if r["implausible_duration"]] == [(D30, "v19", "place-b")]
    assert all(r["overtaken_by"] is None for k, r in segs.items() if k != (D30, "v19", "place-b"))


def test_a_segment_through_an_inferred_arrival_says_so(built):
    [seg] = [r for r in rows(built, "segment_travel_times")
             if r["service_date"] == D30 and r["vehicle_id"] == "v2" and r["from_station"] == "place-b"]
    assert (seg["from_arrival_estimate"], seg["to_arrival_estimate"]) == ("prev_time", "event_time")
    assert (seg["inferred_any"], seg["max_window_s"], seg["hour_of_week"]) == (True, 40, 8)


def test_segments_from_a_dropped_coupled_arrival_are_duplicates(built):
    dup = sorted(r["vehicle_id"] for r in rows(built, "segment_travel_times") if r["coupled_duplicate"])
    assert dup == ["v11", "v14", "v9"]


def test_segments_from_the_first_arrival_of_a_trip_are_marked(built):
    starts = {(r["vehicle_id"], r["from_station"]): r["from_trip_start"]
              for r in rows(built, "segment_travel_times") if r["service_date"] == D30}
    assert starts[("v1", "place-a")] and starts[("v8", "place-g")]
    assert not starts[("v1", "place-b")] and not starts[("v3", "place-b")]


def test_only_segments_from_a_pattern_origin_leave_the_baseline_as_starts(built):
    segs = {(r["service_date"], r["vehicle_id"], r["from_station"]): r
            for r in rows(built, "segment_travel_times")}
    flags = ("from_trip_start", "from_pattern_origin", "in_baseline")
    # Alpha and Gee are the first stations of their direction 0 patterns
    assert tuple(segs[(D30, "v1", "place-a")][f] for f in flags) == (True, True, False)
    assert tuple(segs[(D30, "v8", "place-g")][f] for f in flags) == (True, True, False)
    assert tuple(segs[(D30, "v1", "place-b")][f] for f in flags) == (False, False, True)
    # v26 starts its trip at Beta, one station out: a running segment
    assert tuple(segs[(D01, "v26", "place-b")][f] for f in flags) == (True, False, True)
    # Gamma and Delta are the first stations of Red-1-1 and Red-3-1
    assert {(r["route_id"], r["direction_id"], r["from_station"])
            for r in segs.values() if r["from_pattern_origin"]} == {
        ("Red", 0, "place-a"), ("Green-X", 0, "place-g"), ("Red", 1, "place-c"), ("Red", 1, "place-d"),
    }


def test_trip_starts_at_a_holding_point_leave_the_baseline(built):
    def num(x):
        return round(x, 6) if isinstance(x, float) else x

    cols = ("n_starts", "n_starts_matched", "n_mid", "start_excess_p90", "mid_excess_p90",
            "excess_diff_s", "status")
    holds = {(r["route_id"], r["direction_id"], r["from_station"], r["to_station"]):
             tuple(num(r[c]) for c in cols) for r in rows(built, "trip_start_holds")}
    assert holds == {
        # 12-01, hour 32: v24 and v25 start at Beta and take 300 and 260 s to Alpha;
        # v21 and v23 run it mid-trip in 120 and 130 s (median 125)
        ("Red", 1, "place-b", "place-a"): (2, 2, 2, 171, 4, 167, "held"),
        # v26's start has no mid-trip run in its hour
        ("Red", 0, "place-b", "place-d"): (1, 0, 2, None, 0, None, "too_few_starts"),
    }
    segs = {(r["service_date"], r["vehicle_id"], r["from_station"]): r
            for r in rows(built, "segment_travel_times")}
    flags = ("from_trip_start", "start_hold_status", "from_holding_point", "in_baseline")
    assert tuple(segs[(D01, "v24", "place-b")][f] for f in flags) == (True, "held", True, False)
    assert tuple(segs[(D01, "v25", "place-b")][f] for f in flags) == (True, "held", True, False)
    assert tuple(segs[(D01, "v26", "place-b")][f] for f in flags) == (True, "too_few_starts", False, True)
    assert tuple(segs[(D01, "v21", "place-b")][f] for f in flags) == (False, None, False, True)
    assert tuple(segs[(D01, "v21", "place-c")][f] for f in flags) == (True, None, False, False)  # origin
    # Thanksgiving is out of the pool, and no start in it shares v27's pair
    assert tuple(segs[(D26, "v27", "place-b")][f] for f in flags) == (True, "no_pool_starts", False, False)
    assert sorted(k for k, r in segs.items() if r["from_holding_point"]) == [
        (D01, "v24", "place-b"), (D01, "v25", "place-b"),
    ]


# baselines and gold_quality

def test_station_headway_baseline_leaves_out_holidays_modified_routes_and_spans(built):
    cells = {(r["route_id"], r["branch"], r["parent_station"], r["hour_of_week"]): r
             for r in rows(built, "baseline_station_headways")}
    assert {k: (r["n"], r["n_days"], r["p50"]) for k, r in cells.items()} == {
        # 11-30, Monday 08:00: the four headways spanning v5 and the one spanning v12 are out
        ("Red", "Red-1-0", "place-c", 8): (1, 1, 600),
        ("Red", "Red-3-0", "place-a", 8): (1, 1, 600),
        ("Red", "Red-3-0", "place-d", 8): (1, 1, 600),
        ("Green-X", "Green-X-1-0", "place-g", 8): (4, 1, 600),
        ("Green-X", "Green-X-1-0", "place-h", 8): (5, 1, 600),
        # Tuesdays 11-24 (snapshot A) and 12-01; Green-X has modified service on 12-01
        ("Red", "Red-1-0", "place-a", 32): (2, 2, 570),
        ("Red", "Red-1-0", "place-b", 32): (2, 2, 565),
        ("Red", "Red-1-0", "place-c", 32): (2, 2, 570),
        # nothing from Thanksgiving (hour 80) or the partial 12-02
    }
    h = cells[("Green-X", "Green-X-1-0", "place-h", 8)]
    assert (h["p10"], h["p25"], h["p75"], h["p90"], h["mean"]) == (260, 500, 600, 600, 480)
    assert (h["first_date"], h["last_date"], h["n_inferred"]) == (D30, D30, 0)
    a = cells[("Red", "Red-1-0", "place-a", 32)]
    assert (a["first_date"], a["last_date"], a["parent_station_name"]) == (D24, D01, "Alpha")


def test_segment_baseline_leaves_out_origins_and_coupled_duplicates(built):
    cells = {(r["route_id"], r["from_station"], r["to_station"], r["hour_of_week"]): r
             for r in rows(built, "baseline_segment_travel_times")}
    assert {k: (r["n"], r["n_days"], r["p50"], r["mean"]) for k, r in cells.items()} == {
        ("Red", "place-b", "place-c", 8): (2, 1, 180, 180),
        ("Red", "place-b", "place-d", 8): (2, 1, 180, 180),
        ("Red", "place-b", "place-c", 32): (4, 2, 180, 182.5),
        ("Red", "place-b", "place-d", 32): (1, 1, 190, 190),   # v26's trip start
        ("Red", "place-b", "place-a", 8): (1, 1, 120, 120),    # v20, linked at Beta
        ("Red", "place-b", "place-a", 32): (2, 1, 125, 125),   # v21 and v23; v24 and v25 held
    }
    c = cells[("Red", "place-b", "place-c", 8)]
    assert (c["from_station_name"], c["to_station_name"], c["n_inferred"]) == ("Beta", "Gamma", 1)
    assert {k: (r["n_linked"], r["n_trip_start"]) for k, r in cells.items()
            if r["n_linked"] or r["n_trip_start"]} == {
        ("Red", "place-b", "place-d", 32): (0, 1),
        ("Red", "place-b", "place-a", 8): (1, 0),
    }


def test_gold_quality_counts_every_cause(built):
    q = {r["service_date"]: r for r in rows(built, "gold_quality")}
    assert list(q) == [D24, D26, D30, D01, D02]
    main = {k: v for k, v in q[D30].items()
            if k not in ("service_date", "complete", "snapshot_id", "baseline_status", "modified_routes")}
    assert main == {
        "arrivals": 43, "arrivals_inferred": 1, "arrivals_no_station": 0,
        "arrivals_repeat": 1, "arrivals_trunk_only": 4, "arrivals_conflict": 2,
        "arrivals_off_pattern": 1, "arrivals_off_branch": 0,
        "headway_arrivals": 35, "headway_groups": 12,
        "coupled_dropped": 6, "coupled_not_persistent": 2,
        "headways": 17, "headways_spans_excluded": 5, "headways_in_baseline": 12,
        "pairs_same_trip": 20, "pairs_not_adjacent": 2, "pairs_trip_changed_adjacent": 3,
        "pairs_linked_by_departure": 2,
        "segments": 20, "segments_linked_by_departure": 2, "segments_coupled_duplicate": 3,
        "segments_from_pattern_origin": 14, "segments_from_trip_start": 14,
        "segments_from_holding_point": 0, "segments_start_unchecked": 0,
        "segments_implausible_duration": 1, "segments_implausible_overtaken": 1,
        "segments_in_baseline": 5, "held_pairs": ["Red/1/place-b>place-a"],
    }
    assert [(q[d]["headways"], q[d]["headways_in_baseline"]) for d in (D24, D26, D01, D02)] == [
        (3, 3), (5, 0), (5, 3), (0, 0),   # holiday: none; 12-01: Red only
    ]
    # v24 and v25 held at Beta; v26 and Thanksgiving's v27 unchecked
    assert [(q[d]["segments_from_holding_point"], q[d]["segments_start_unchecked"])
            for d in (D24, D26, D01, D02)] == [(0, 0), (0, 1), (2, 1), (0, 0)]
    assert all(r["held_pairs"] == ["Red/1/place-b>place-a"] for r in q.values())
    assert (q[D02]["arrivals"], q[D02]["baseline_status"]) == (0, "partial")
