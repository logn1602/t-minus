import gzip
import json
from datetime import datetime, timedelta, timezone

import pytest

from scripts.profile_bronze import connect, find_files, profile, render

SUN = datetime(2026, 11, 29, 14, 0, tzinfo=timezone.utc)  # 09:00 Boston, weekend
MON = datetime(2026, 11, 30, 14, 0, tzinfo=timezone.utc)  # 09:00 Boston, weekday
BOSTON_WINTER = timezone(timedelta(hours=-5))


class Feed:
    """Bronze lines for one connection, built in order. Times are seconds
    after the feed's start; updated_at is given the same way."""

    def __init__(self, conn, start):
        self.conn, self.t0, self.seq, self.lines = conn, start, 0, []

    def at(self, s):
        return self.t0 + timedelta(seconds=s)

    def v(self, vid, status, stop_seq, ua, trip="t1", route="Red", direction=0,
          stop=None, revenue="REVENUE"):
        if stop is None and stop_seq is not None:
            stop = f"s{stop_seq}"
        return {
            "attributes": {
                "current_status": status, "current_stop_sequence": stop_seq,
                "direction_id": direction, "revenue": revenue, "carriages": [],
                "updated_at": self.at(ua).astimezone(BOSTON_WINTER).isoformat(),
            },
            "id": vid,
            "relationships": {
                "route": {"data": {"id": route, "type": "route"}},
                "stop": {"data": {"id": stop, "type": "stop"} if stop else None},
                "trip": {"data": {"id": trip, "type": "trip"}},
            },
            "type": "vehicle",
        }

    def emit(self, s, event, data):
        self.lines.append(json.dumps({
            "received_at": self.at(s).isoformat(), "stream": "vehicles",
            "conn": self.conn, "seq": self.seq, "event": event, "data": data,
        }))
        self.seq += 1
        return self

    def reset(self, s, *vehicles):
        return self.emit(s, "reset", list(vehicles))

    def update(self, s, vehicle):
        return self.emit(s, "update", vehicle)

    def add(self, s, vehicle):
        return self.emit(s, "add", vehicle)

    def remove(self, s, vid):
        return self.emit(s, "remove", {"id": vid, "type": "vehicle"})


def part_dir(root):
    d = root / "stream=vehicles" / "date=2026-11-30" / "hour=14"
    d.mkdir(parents=True, exist_ok=True)
    return d


def write_gz(root, name, lines):
    with gzip.open(part_dir(root) / f"{name}.jsonl.gz", "wt", encoding="utf-8") as fh:
        fh.write("".join(line + "\n" for line in lines))


def run(root, *feeds, **kwargs):
    for i, feed in enumerate(feeds):
        write_gz(root, f"part-{i}", feed.lines)
    return profile(root, **kwargs)


def by_key(rows, *keys):
    return {tuple(r[k] for k in keys) if len(keys) > 1 else r[keys[0]]: r for r in rows}


# ---------------------------------------------------------------- reading

def test_find_files_prefers_the_gz_copy_and_ignores_temp_files(tmp_path):
    d = part_dir(tmp_path)
    for name in ["part-a.jsonl", "part-a.jsonl.gz", "part-b.jsonl", "part-c.jsonl.gz.tmp"]:
        (d / name).write_bytes(b"")
    files, skipped = find_files(tmp_path)
    assert [f.rsplit("/", 1)[1] for f in files] == ["part-a.jsonl.gz", "part-b.jsonl"]
    assert [f.rsplit("/", 1)[1] for f in skipped] == ["part-a.jsonl"]


def test_reads_gz_and_open_files_and_counts_bad_lines(tmp_path):
    f = Feed("aaaaaaaa", MON)
    f.reset(0, f.v("v1", "STOPPED_AT", 10, -5)).update(10, f.v("v1", "IN_TRANSIT_TO", 20, 6))
    write_gz(tmp_path, "part-0", f.lines)

    f.lines = []
    f.update(20, f.v("v1", "INCOMING_AT", 20, 16))
    f.lines.append(json.dumps({"received_at": f.at(25).isoformat(), "stream": "vehicles",
                               "conn": f.conn, "seq": f.seq, "event": "update",
                               "data_raw": "{not json", "parse_error": True}))
    f.lines.append('{"received_at": "2026-11-30T14:00:30')  # cut off mid-write
    (part_dir(tmp_path) / "part-1.jsonl").write_text("\n".join(f.lines), encoding="utf-8")

    o = profile(tmp_path)["overview"]
    assert o["files"] == 2
    assert (o["lines"], o["malformed"], o["parse_errors"], o["duplicates"]) == (5, 1, 1, 0)
    assert by_key(o["events_by_type"], "event") == {
        "reset": {"event": "reset", "n": 1}, "update": {"event": "update", "n": 3}}
    assert o["observations"] == 3
    assert o["seq_gaps"] == 0


def test_service_dates_and_day_types():
    con = connect()
    rows = con.execute("""
        SELECT service_date(TIMESTAMPTZ '2026-11-29 07:30:00+00'),  -- 02:30 Sun in Boston
               service_date(TIMESTAMPTZ '2026-11-29 08:30:00+00'),  -- 03:30 Sun
               service_date(TIMESTAMPTZ '2026-12-01 00:30:00+00'),  -- 19:30 Mon
               day_type(DATE '2026-11-26'), day_type(DATE '2026-11-29'),
               day_type(DATE '2026-11-30'), day_group(DATE '2026-11-27')
    """).fetchone()
    assert [str(d) for d in rows[:3]] == ["2026-11-28", "2026-11-29", "2026-11-30"]
    assert rows[3:] == ("holiday", "weekend", "weekday", "weekend/holiday")


# ---------------------------------------------------------------- pairing and resets

def test_pair_kinds_and_mid_connection_resets(tmp_path):
    a = Feed("aaaaaaaa", SUN)
    a.reset(0, a.v("v1", "STOPPED_AT", 10, -5))
    a.update(10, a.v("v1", "IN_TRANSIT_TO", 20, 6))
    a.reset(20)                                       # overnight style: empty
    a.reset(30, a.v("v2", "STOPPED_AT", 10, 25))      # and again right after
    a.add(40, a.v("v1", "STOPPED_AT", 20, 36))        # v1 was dropped by the reset
    a.remove(50, "v1")
    a.add(60, a.v("v1", "IN_TRANSIT_TO", 30, 56))
    b = Feed("bbbbbbbb", SUN + timedelta(hours=1))
    b.reset(0, b.v("v1", "STOPPED_AT", 30, -5), b.v("v2", "STOPPED_AT", 10, -5))

    res = run(tmp_path, a, b)
    kinds = {r["kind"]: r["n"] for r in res["overview"]["pair_kinds"]}
    assert kinds == {"first sighting": 2, "contiguous": 1, "reset_gap": 1,
                     "remove": 1, "connection": 2}

    z = res["resets"]
    assert (z["resets"], z["first_in_conn"], z["mid_connection"], z["mid_right_after_reset"]) \
        == (4, 2, 2, 1)
    assert (z["conns"], z["conns_starting_with_reset"]) == (2, 2)
    assert z["first_sizes"] == {"min_vehicles": 1, "max_vehicles": 2}
    assert [(m["seq"], m["vehicles"], m["after_reset"], m["since_prev_s"]) for m in z["mid"]] \
        == [(2, 0, False, 10.0), (3, 1, True, 10.0)]
    assert [c["starts_with_reset"] for c in res["overview"]["conns"]] == [True, True]


# ---------------------------------------------------------------- metrics

def test_cadence_and_latency_split_by_day_group(tmp_path):
    sun = Feed("aaaaaaaa", SUN)
    sun.reset(0, sun.v("v1", "STOPPED_AT", 10, -5))
    sun.update(10, sun.v("v1", "IN_TRANSIT_TO", 20, 6))
    sun.update(20, sun.v("v1", "INCOMING_AT", 20, 16))
    sun.update(50, sun.v("v1", "INCOMING_AT", 20, 16))   # updated_at unchanged
    mon = Feed("bbbbbbbb", MON)
    mon.reset(0, mon.v("v2", "STOPPED_AT", 10, -5))
    mon.update(5, mon.v("v2", "IN_TRANSIT_TO", 20, 3))
    mon.update(10, mon.v("v2", "INCOMING_AT", 20, 8))

    res = run(tmp_path, sun, mon)
    c = res["cadence"]
    # update pairs: sunday 10 s and 30 s, monday 5 s
    assert c["all"][0]["pairs"] == 3
    assert c["all"][0]["gap_p50"] == pytest.approx(10)
    assert c["all"][0]["gap_p95"] == pytest.approx(28)
    assert c["all"][0]["ua_same"] == 1
    assert c["all"][0]["ua_gap_p50"] == pytest.approx(7.5)
    groups = by_key(c["by_day_group"], "grp")
    assert groups["weekday"]["gap_p50"] == pytest.approx(5)
    assert groups["weekend/holiday"]["gap_p50"] == pytest.approx(20)
    assert groups["weekend/holiday"]["gap_p95"] == pytest.approx(29)

    lat = res["latency"]
    # first sightings: 4, 4 on sunday and 2, 2 on monday. The repeated
    # updated_at at 50 s (34 s old) counts only in the "all" columns.
    top = lat["all"][0]
    assert (top["n"], top["negative"], top["n_all"]) == (4, 0, 5)
    assert top["p50"] == pytest.approx(3)
    assert (top["min_s"], top["max_s"]) == (pytest.approx(2), pytest.approx(4))
    assert top["p50_all"] == pytest.approx(4)
    lat_groups = by_key(lat["by_day_group"], "grp")
    assert lat_groups["weekday"]["p50"] == pytest.approx(2)
    assert lat_groups["weekend/holiday"]["p50"] == pytest.approx(4)
    assert lat["over_60s"] == []


def test_status_transitions_count_stop_and_trip_changes(tmp_path):
    f = Feed("aaaaaaaa", MON)
    f.reset(0, f.v("v1", "STOPPED_AT", 10, -5))
    f.update(10, f.v("v1", "IN_TRANSIT_TO", 20, 6))
    f.update(20, f.v("v1", "INCOMING_AT", 20, 16))
    f.update(30, f.v("v1", "STOPPED_AT", 20, 26))
    f.update(40, f.v("v1", "STOPPED_AT", 20, 36, trip="t2"))

    got = {(r["from_status"], r["to_status"]): (r["n"], r["stop_changed"], r["trip_changed"])
           for r in run(tmp_path, f)["transitions"]}
    assert got == {
        ("STOPPED_AT", "IN_TRANSIT_TO"): (1, 1, 0),
        ("IN_TRANSIT_TO", "INCOMING_AT"): (1, 0, 0),
        ("INCOMING_AT", "STOPPED_AT"): (1, 0, 0),
        ("STOPPED_AT", "STOPPED_AT"): (1, 0, 1),
    }


def skip_feed():
    """Five vehicles on one line with stops 10, 20, 30, 40 (and 50 on a branch).

    v3 (trip t2) stops everywhere, then falls one stop back.
    v1 (trip t1) goes 20 -> 40 without being seen at 30, then gets
        renumbered to sequence 1 at the same stop, like at a terminal.
    v4 (trip t3) goes 10 -> 50; no trip saw 50 together with anything
        between, so that is a branch, not a skip.
    v5 (trip t4) jumps 10 -> 40, then shows 20 and 30 anyway.
    """
    f = Feed("cccccccc", MON)
    f.reset(0, f.v("v3", "STOPPED_AT", 10, -5, trip="t2"),
            f.v("v1", "STOPPED_AT", 10, -5, trip="t1"),
            f.v("v4", "STOPPED_AT", 10, -5, trip="t3"))
    f.update(10, f.v("v3", "STOPPED_AT", 20, 6, trip="t2"))
    f.update(11, f.v("v1", "STOPPED_AT", 20, 7, trip="t1"))
    f.update(12, f.v("v4", "IN_TRANSIT_TO", 50, 8, trip="t3"))
    f.add(13, f.v("v5", "STOPPED_AT", 10, 9, trip="t4"))
    f.update(20, f.v("v3", "STOPPED_AT", 30, 16, trip="t2"))
    f.update(21, f.v("v1", "IN_TRANSIT_TO", 40, 17, trip="t1"))
    f.update(23, f.v("v5", "STOPPED_AT", 40, 19, trip="t4"))
    f.update(30, f.v("v3", "STOPPED_AT", 40, 26, trip="t2"))
    f.update(31, f.v("v1", "STOPPED_AT", 1, 27, trip="t1", stop="s40"))
    f.update(33, f.v("v5", "STOPPED_AT", 20, 29, trip="t4"))
    f.update(40, f.v("v3", "INCOMING_AT", 30, 36, trip="t2"))
    f.update(43, f.v("v5", "STOPPED_AT", 30, 39, trip="t4"))
    return f


def test_skips_need_witness_trips_and_skip_branches_and_walk_backs(tmp_path):
    s = run(tmp_path, skip_feed(), min_witness_trips=1)["skips"]
    assert s["same_trip_pairs"] == 11
    assert s["advances"] == 8
    assert (s["skip_pairs"], s["stops_skipped"]) == (1, 1)      # v1 skipped 30
    assert s["jumps_walked_back"] == 1                           # v5
    assert (s["renumbered_up"], s["renumbered_down"]) == (0, 1)  # v1 at s40
    assert s["stop_seq_decreased"] == 2
    assert {r["pattern"]: r["n"] for r in s["decreases"]} == {"one stop back": 1, "further back": 1}
    assert {r["skipped"]: r["pairs"] for r in s["by_size"]} == {"0": 7, "1": 1}
    assert [(e["vehicle_id"], e["from_seq"], e["to_seq"]) for e in s["examples"]] \
        == [("v1", 20, 40)]
    # v3 back at 30 and v4 at 50 are never STOPPED_AT
    assert s["visits"] == {"visits": 14, "without_stopped": 2}


def test_skip_needs_enough_witness_trips(tmp_path):
    # stop 30 was seen between 20 and 40 by two trips (t2 and t4)
    s = run(tmp_path, skip_feed(), min_witness_trips=3)["skips"]
    assert (s["skip_pairs"], s["skip_pairs_any_witness"]) == (0, 1)


def test_sequence_one_and_in_place_renumbering_are_not_skips(tmp_path):
    # Sequence 1 means "first stop of the trip". A short-turn trip starting
    # at s30 is numbered 1 there, while the full trip has 1 at s10. And at a
    # terminal the feed can renumber a vehicle without it moving.
    f = Feed("aaaaaaaa", MON)
    f.reset(0, f.v("vw", "STOPPED_AT", 1, -5, trip="tw", stop="s10"),
            f.v("vs", "STOPPED_AT", 1, -5, trip="ts", stop="s30"),
            f.v("vr", "STOPPED_AT", 1, -5, trip="tr", stop="s99"))
    f.update(10, f.v("vw", "STOPPED_AT", 20, 6, trip="tw"))
    f.update(11, f.v("vs", "STOPPED_AT", 40, 7, trip="ts"))
    f.update(12, f.v("vr", "STOPPED_AT", 50, 8, trip="tr", stop="s99"))
    f.update(20, f.v("vw", "STOPPED_AT", 30, 16, trip="tw"))
    f.update(30, f.v("vw", "STOPPED_AT", 40, 26, trip="tw"))

    s = run(tmp_path, f, min_witness_trips=1)["skips"]
    assert s["advances"] == 4
    assert s["skip_pairs"] == 0
    assert (s["renumbered_up"], s["renumbered_down"]) == (1, 0)


def test_updated_at_going_backwards(tmp_path):
    f = Feed("aaaaaaaa", MON)
    f.reset(0, f.v("v1", "IN_TRANSIT_TO", 10, -5))
    f.update(10, f.v("v1", "IN_TRANSIT_TO", 10, 8))
    f.update(20, f.v("v1", "IN_TRANSIT_TO", 10, 6))    # 2 s back
    f.update(30, f.v("v1", "IN_TRANSIT_TO", 10, 26))
    f.remove(40, "v1")
    f.add(50, f.v("v1", "IN_TRANSIT_TO", 10, 20))      # 6 s back, across a remove

    got = by_key(run(tmp_path, f)["updated_at"]["by_kind"], "kind", "sources")
    assert got[("contiguous", "update->update")]["pairs"] == 2
    assert got[("contiguous", "update->update")]["backwards"] == 1
    assert got[("contiguous", "update->update")]["back_p50_s"] == pytest.approx(2)
    assert got[("contiguous", "reset->update")]["backwards"] == 0
    assert got[("remove", "update->add")]["back_max_s"] == pytest.approx(6)


def test_non_revenue_counts(tmp_path):
    f = Feed("aaaaaaaa", MON)
    f.reset(0, f.v("v1", "STOPPED_AT", 10, -5),
            f.v("v2", "STOPPED_AT", 10, -5, revenue="NON_REVENUE"),
            f.v("v3", "STOPPED_AT", 10, -5))
    f.update(10, f.v("v1", "STOPPED_AT", 10, 6, revenue="NON_REVENUE"))

    r = run(tmp_path, f)["revenue"]
    assert (r["vehicles"], r["ever_non_revenue"], r["only_non_revenue"], r["both"]) == (3, 2, 1, 1)
    assert (r["observations"], r["non_revenue_observations"]) == (4, 2)
    assert r["flips"] == [{"from_revenue": "REVENUE", "to_revenue": "NON_REVENUE", "n": 1}]


def test_null_stop_runs_and_what_surrounds_them(tmp_path):
    f = Feed("aaaaaaaa", MON)
    f.reset(0, f.v("v1", "STOPPED_AT", 10, -5, trip="t1"),
            f.v("v2", "STOPPED_AT", 30, -5, trip="t2"))
    f.update(10, f.v("v1", "IN_TRANSIT_TO", 20, 6, trip="t1"))
    f.update(15, f.v("v2", "STOPPED_AT", 40, 11, trip="t2"))
    f.update(20, f.v("v1", "IN_TRANSIT_TO", None, 16, trip="t1"))
    f.update(25, f.v("v2", "IN_TRANSIT_TO", None, 21, trip="t3"))
    f.update(30, f.v("v1", "IN_TRANSIT_TO", None, 26, trip="t1"))
    f.update(35, f.v("v2", "STOPPED_AT", 10, 31, trip="t3"))
    f.update(40, f.v("v1", "STOPPED_AT", 30, 36, trip="t1"))
    f.update(45, f.v("v2", "STOPPED_AT", 20, 41, trip="t3"))

    n = run(tmp_path, f)["null_stops"]
    assert (n["add_update_rows"], n["reset_rows"], n["vehicles"]) == (3, 0, 2)
    assert n["breakdown"] == [{"route_id": "Red", "current_status": "IN_TRANSIT_TO",
                               "revenue": "REVENUE", "rows": 3, "vehicles": 2}]
    runs = n["runs"]
    assert (runs["runs"], runs["rows"], runs["ended_at_stop"]) == (2, 3, 2)
    assert runs["duration_p50"] == pytest.approx(15)  # 20 s for v1, 10 s for v2
    ctx = {(r["before"], r["after"], r["trip"]): r["runs"] for r in n["run_context"]}
    assert ctx == {("mid-trip stop", "mid-trip stop", "same trip"): 1,
                   ("last stop of trip", "first stop of trip", "trip changed"): 1}


def test_report_is_the_same_on_every_run(tmp_path):
    write_gz(tmp_path, "part-0", skip_feed().lines)
    first = render(profile(tmp_path))
    assert first == render(profile(tmp_path))
    assert "## 8. Rows with no stop" in first
