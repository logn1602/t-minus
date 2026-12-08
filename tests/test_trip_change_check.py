"""scripts/trip_change_check.py on the gold fixture (tests/gold_fixtures.py),
and its bronze replay on a small hand-written run."""

import json
from datetime import date, timedelta

import duckdb
import pytest
import yaml

from processing.build_silver import build_day
from scripts import trip_change_check as tcc
from tests.bronze_fixtures import MON, Feed, write_part
from tests.gold_fixtures import GOLD_PROJECT, at_8, run_dbt, write_reference, write_silver

D30 = date(2026, 11, 30)


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("check")
    data = tmp / "data"
    write_reference(data, tmp)
    write_silver(data)
    result = run_dbt(data, tmp / "gold")
    assert result.success, result.exception
    return data, tmp / "gold"


def con(built, breaks=()):
    data, gold = built
    return tcc.connect(data, gold, list(breaks))


def a_break(day, vehicle, seconds):
    """A trip_change break whose new visit starts `seconds` after 08:00 Boston."""
    t = at_8(day) + timedelta(seconds=seconds)
    return {"service_date": day, "vehicle_id": vehicle, "old_trip": "x8", "new_trip": "x9",
            "old_route": "Green-X", "new_route": "Green-X", "old_direction": 0, "new_direction": 0,
            "old_stop": "g0", "new_stop": "h0", "old_time": t - timedelta(seconds=60), "new_time": t,
            "new_first_status": "STOPPED_AT", "new_arrival": "unknown"}


def test_old_segments_follow_gold_before_the_branch(built):
    c = con(built)
    got = c.sql("""select service_date, count(*), count(*) filter (where from_trip_start),
                   count(*) filter (where in_baseline) from old_segments group by 1 order by 1""").fetchall()
    assert got == [
        (date(2026, 11, 24), 4, 2, 2), (date(2026, 11, 26), 4, 2, 0),   # holiday
        (D30, 18, 14, 4), (date(2026, 12, 1), 7, 5, 2),                 # Green-X modified on 12-01
    ]


def test_trip_changed_pairs_are_split_by_the_departure_between_them(built):
    p = tcc.trip_changed_pairs(con(built))
    # v17 on 11-30: Gee on x8, Aitch on x9, and silver has no departure between.
    # v19 and v20: Beta on n6 and n8, depart Beta on an ADDED trip and reach Alpha on it.
    assert (p["pairs"], p["linked"], p["at_origin"], p["linked_at_origin"]) == (3, 2, 1, 0)
    assert (p["from_added_only"], p["to_added_only"], p["both_added"], p["scheduled"]) == (0, 2, 0, 1)
    assert p["by_departure"] == {"none_other": (1, 0), "to_trip": (2, 2)}
    assert p["longest"] == (D30, "Red", "v19", "Beta", "Alpha", "n6", "ADDED-n7", 3770.0)


def test_a_trip_change_break_between_the_two_arrivals_is_named(built):
    inside = tcc.trip_changed_pairs(con(built, [a_break(D30, "v17", 2700)]))
    assert inside["by_departure"] == {"none_break": (1, 0), "to_trip": (2, 2)}
    after = tcc.trip_changed_pairs(con(built, [a_break(D30, "v17", 2900)]))   # after Aitch
    assert after["by_departure"] == {"none_other": (1, 0), "to_trip": (2, 2)}


def test_trip_starts_are_split_by_pattern_origin(built):
    s = tcc.trip_starts(con(built))
    # (n, ADDED, coupled): v9, v11 and v14 are coupled duplicates at Gee;
    # v26 starts at Beta on 12-01, one station out
    assert s["starts"] == {True: (22, 0, 3), False: (1, 0, 0)}
    # Beta to Delta's mid-trip runs (v3 and v4 on 11-30) have a median of 180 s; v26 took 190
    assert s["excess"] == {False: (1, 1, 10.0, 10.0, 0, 0)}
    assert s["origin_not_start"] == [] and s["no_mid"] == [] and s["holding"] == []


def test_both_changes_compare_the_baseline_samples(built):
    b = tcc.both_changes(con(built))
    # the pattern rule brings in v26's start, the link v19's and v20's Beta to Alpha
    # (this check has no duration bound, as in the notes)
    assert b["sizes"] == {"now": (8, 3, 2), "pattern": (9, 4, 2), "both": (11, 5, 3)}
    assert (b["lost"], b["shared"], b["moved_10"]) == (0, 3, 0)
    assert b["new_segments"] == [("Red", 1, "Beta", "Alpha", 2)] and b["dropped_segments"] == []


def test_added_share_counts_arrivals_on_complete_days(built):
    data, _ = built
    a = tcc.added_share(con(built), data / "silver" / "stop_events_quality")
    assert (a["arrivals"], a["added"]) == (67, 2)   # 6 + 6 + 43 + 12; v19's and v20's at Alpha
    assert a["lines"] == [{"line": "Red", "trip_ids": 2, "arrivals": 2, "median": 1.0,
                           "one_arrival": 2, "line_arrivals": 46}]


def test_the_thresholds_are_the_ones_gold_uses():
    gold_vars = yaml.safe_load((GOLD_PROJECT / "dbt_project.yml").read_text())["vars"]
    assert gold_vars["max_segment_s"] == tcc.MAX_SEGMENT_S


def test_the_hold_check_needs_enough_runs_on_both_sides(built):
    # The one trip start away from an origin: v26 at Beta on 12-01, against
    # two mid-trip runs of Beta to Delta (v3 and v4, 11-30, another hour).
    c = con(built)
    h = tcc.hold_check(c)
    assert [(p["route_id"], p["direction_id"], p["from_station"], p["to_station"], p["n_starts"],
             p["n_starts_same"], p["n_matched"], p["n_mid"], p["status"]) for p in h["pairs"]] == [
        ("Red", 0, "place-b", "place-d", 1, 1, 0, 2, "too_few_mid_trip"),
    ]
    assert h["checked"] == [] and h["no_mid"] == [] and h["few_over_300"] == []
    assert h["by_status"]["too_few_mid_trip"] == (1, 1, 0)
    assert h["few"] == (1, 1, 10.0, 10.0, 0, 0)   # 190 s against their median of 180
    assert tcc.hold_check(c, min_starts=1, min_mid=1)["pairs"][0]["status"] == "too_few_starts"


def test_quantile_is_duckdbs_quantile_cont():
    c = duckdb.connect()
    for values in ([5.0], [3.0, 1.0], [0.0, 10.0, 20.0, 40.0], [float(x * x % 17) for x in range(23)]):
        for q in (0.0, 0.5, 0.9, 0.95, 1.0):
            want = c.sql(f"select quantile_cont(x, {q}) from unnest({values}::double[]) as t(x)").fetchone()[0]
            assert tcc._quantile(values, q) == pytest.approx(want)


def test_the_bootstrap_is_seeded_by_the_pair():
    mid = [float(x) for x in range(40)]
    x90 = tcc._quantile(mid, 0.9)
    p95, p99 = tcc._bootstrap(mid, 10, x90, "Red/0/place-b/place-d", draws=200)
    assert (p95, p99) == tcc._bootstrap(mid, 10, x90, "Red/0/place-b/place-d", draws=200)
    assert 0 < p95 <= p99 <= max(mid) - x90


def test_the_duration_tail_lists_every_segment_over_the_bound(built):
    d = tcc.duration_tail(con(built))
    # v11 at Gee, 394 s; away from an origin the longest is 190 s (v2 and v26 on 12-01)
    assert (d["same_trip_max"], d["longest_below"], d["shortest_above"]) == (394.0, 190.0, 3770.0)
    # v19 parked at Beta while v20 went by
    assert d["over"] == [("Red", 1, "Beta", "Alpha", D30, "v19", 3770.0, False, True, 1)]
    assert d["long"] == []


def test_the_report_renders_every_section(built):
    data, gold = built
    c = con(built)
    text = tcc.render({
        "added": tcc.added_share(c, data / "silver" / "stop_events_quality"),
        "pairs": tcc.trip_changed_pairs(c), "starts": tcc.trip_starts(c),
        "breaks": tcc.chain_breaks(c, {}), "both": tcc.both_changes(c),
        "holds": tcc.hold_check(c), "duration": tcc.duration_tail(c),
    })
    for heading in ("## ADDED trips", "## 1. Adjacent pairs", "## 2. Segments kept out",
                    "## 3. Chain breaks", "## Both changes together",
                    "## Holds at trip starts, per station pair", "## Duration bound"):
        assert heading in text


# ---------------------------------------------------------------- replay

def bronze(root):
    """v1 changes trip between two stops and is STOPPED_AT when first seen at
    the new one, so silver has no arrival there; v2 changes trip the same way
    but is first seen IN_TRANSIT_TO, so the arrival is kept."""
    f = Feed("aaaaaaaa", MON)
    f.reset(0, f.v("v1", "INCOMING_AT", 40, 0, trip="t1"), f.v("v2", "INCOMING_AT", 40, 0, trip="u1"))
    f.update(10, f.v("v1", "STOPPED_AT", 40, 10, trip="t1"))
    f.update(11, f.v("v2", "STOPPED_AT", 40, 11, trip="u1"))
    f.update(20, f.v("v1", "STOPPED_AT", 10, 20, trip="t2"))
    f.update(21, f.v("v2", "IN_TRANSIT_TO", 10, 21, trip="u2"))
    f.update(30, f.v("v1", "IN_TRANSIT_TO", 20, 30, trip="t2"))
    f.update(90, f.v("v2", "STOPPED_AT", 10, 90, trip="u2"))
    f.update(100, f.v("v1", "STOPPED_AT", 20, 100, trip="t2"))
    f.update(110, f.v("v2", "IN_TRANSIT_TO", 20, 110, trip="u2"))
    f.update(180, f.v("v2", "STOPPED_AT", 20, 180, trip="u2"))
    write_part(root, MON, "part-0", f.lines)


def test_the_replay_logs_each_trip_change_break_and_matches_silver(tmp_path):
    bronze(tmp_path / "bronze")
    build_day(tmp_path / "bronze", tmp_path / "silver", D30)
    quality = tmp_path / "silver" / "stop_events_quality"
    breaks, same = tcc.replay(tmp_path / "bronze", quality)
    assert same == {D30: True}
    assert [(b["vehicle_id"], b["old_trip"], b["new_trip"], b["old_stop"], b["new_stop"],
             b["new_first_status"], b["new_arrival"]) for b in breaks] == [
        ("v1", "t1", "t2", "s40", "s10", "STOPPED_AT", "unknown"),
        ("v2", "u1", "u2", "s40", "s10", "IN_TRANSIT_TO", "emitted"),
    ]
    assert breaks[0]["new_time"] == MON + timedelta(seconds=20)
    stored = json.loads((quality / f"service_date={D30}.json").read_text())
    assert stored["chain_breaks"] == {"trip_change": 2}


def test_the_replay_says_when_it_does_not_match_the_stored_quality(tmp_path):
    bronze(tmp_path / "bronze")
    build_day(tmp_path / "bronze", tmp_path / "silver", D30)
    path = tmp_path / "silver" / "stop_events_quality" / f"service_date={D30}.json"
    q = json.loads(path.read_text())
    q["chain_breaks"] = {"trip_change": 1}
    path.write_text(json.dumps(q))
    _, same = tcc.replay(tmp_path / "bronze", path.parent)
    assert same == {D30: False}
