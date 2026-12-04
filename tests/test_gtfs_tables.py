import json
from datetime import date, datetime, timezone

import pyarrow.parquet as pq

from processing import gtfs_snapshots
from processing.gtfs_tables import (
    ORDER_SCHEMA, SERVICE_DAYS_SCHEMA, STOPS_SCHEMA, build_tables, main,
)
from tests.gtfs_fixtures import FILES, write_gtfs

NOW = datetime(2026, 12, 3, 22, 0, tzinfo=timezone.utc)
SID = "2026-12-03_winter-2027-2026-12-03t14-41-27-00-00-version-d"


def kept(tmp_path, **files):
    """Fetch the fixture feed into a snapshot root and return the snapshot."""
    src = write_gtfs(tmp_path / "src" / "feed.zip", **files)
    return gtfs_snapshots.fetch(tmp_path / "gtfs", src.as_uri(), now=NOW).snapshot


def stops(out):
    return pq.read_table(out / "stops" / f"snapshot={SID}" / "part-0.parquet")


def order(out):
    return pq.read_table(out / "route_stop_order" / f"snapshot={SID}" / "part-0.parquet")


def quality(out):
    return json.loads((out / "quality" / f"snapshot={SID}.json").read_text())


def test_stops_map_track_ids_and_platforms_to_their_parent_station(tmp_path):
    out = tmp_path / "ref"
    build_tables(kept(tmp_path).path, out)
    t = stops(out)
    assert t.schema == STOPS_SCHEMA
    rows = {r["stop_id"]: r for r in t.to_pylist()}
    assert len(rows) == 22
    assert t.column("stop_id").to_pylist() == sorted(rows)

    assert rows["A-01"] == {
        "stop_id": "A-01", "stop_name": "Alpha", "location_type": 0,
        "parent_station": "place-a", "parent_station_name": "Alpha",
        "platform_code": "1", "platform_name": "Track 1", "vehicle_type": 1,
        "stop_lat": 42.3962, "stop_lon": -71.1422,
    }
    assert rows["a1"]["parent_station"] == "place-a"
    assert rows["c0"]["platform_name"] == "Exit Only"
    assert rows["door-a"]["location_type"] == 2
    assert rows["place-a"]["location_type"] == 1
    assert rows["place-a"]["parent_station"] is None
    assert rows["bus1"]["parent_station"] is None and rows["bus1"]["vehicle_type"] == 3


def test_route_stop_order_has_typical_patterns_with_branches_as_rows(tmp_path):
    out = tmp_path / "ref"
    build_tables(kept(tmp_path).path, out)
    t = order(out)
    assert t.schema == ORDER_SCHEMA
    got = [(r["route_id"], r["direction_id"], r["route_pattern_id"], r["selected_by"],
            r["parent_station_ids"]) for r in t.to_pylist()]
    assert got == [
        ("Green-X", 0, "Green-X-1-0", "typical", ["place-g", "place-h"]),
        ("Green-X", 1, "Green-X-1-1", "canonical", ["place-h", "place-g"]),
        ("Red", 0, "Red-1-0", "typical", ["place-a", "place-b", "place-c"]),
        ("Red", 0, "Red-3-0", "typical", ["place-a", "place-b", "place-d"]),
        ("Red", 1, "Red-1-1", "typical", ["place-c", "place-b", "place-a"]),
        ("Red", 1, "Red-3-1", "typical", ["place-d", "place-b", "place-a"]),
    ]
    red = t.to_pylist()[2]
    # stop_sequence 1, 9, 10 in numeric order, from the representative trip only
    assert red["stop_ids"] == ["a1", "b0", "c0"]
    assert red["representative_trip_id"] == "r1-0"
    assert (red["typicality"], red["canonical"], red["sort_order"]) == (1, 1, 100010)


def test_quality_counts(tmp_path):
    out = tmp_path / "ref"
    q = build_tables(kept(tmp_path).path, out)
    assert q == quality(out)
    assert q["snapshot"] == SID and q["feed_start_date"] == "2026-11-26"
    assert q["stops"] == {"rows": 22, "with_parent": 14, "parent_not_in_stops": 0,
                          "by_location_type": {"0": 15, "1": 6, "2": 1}}
    p = q["patterns"]
    assert p["routes"] == ["Green-X", "Red"]
    assert p["selected"] == {"typical": 5, "canonical": 1}
    assert p["excluded_by_typicality"] == {"3": 1, "4": 1}
    assert p["by_route"] == {"Green-X": 2, "Red": 4}
    assert p["route_directions_without_pattern"] == []
    assert p["representative_trip_missing"] == []
    assert p["stops_without_parent"] == {"n": 0, "examples": []}
    assert p["repeated_parent"] == []


def test_odd_patterns_are_counted(tmp_path):
    # Red-1-0's trip is gone, Red-3-0 passes Beta twice, h0 lost its parent,
    # and Green-X direction 1 has only a diversion.
    patterns = FILES["route_patterns.txt"].replace(",r1-0,", ",nope,").replace(
        "Green-X-1-1,Green-X,1,Aitch - Gee,,5,200020,g-1,1", "")
    times = FILES["stop_times.txt"].replace(
        "r3-0,05:30:00,05:30:00,d0,3", "r3-0,05:20:00,05:20:00,b1,3\n        r3-0,05:30:00,05:30:00,d0,4")
    stop_rows = FILES["stops.txt"].replace("Westbound,42.3401,-71.1201,0,place-h,0",
                                           "Westbound,42.3401,-71.1201,0,,0")
    out = tmp_path / "ref"
    q = build_tables(kept(tmp_path, route_patterns=patterns, stop_times=times, stops=stop_rows).path, out)

    p = q["patterns"]
    assert p["representative_trip_missing"] == ["Red-1-0"]
    assert p["repeated_parent"] == ["Red-3-0 place-b"]
    assert p["stops_without_parent"] == {"n": 1, "examples": ["Green-X-1-0 h0"]}
    assert p["route_directions_without_pattern"] == ["Green-X 1"]
    ids = order(out).column("route_pattern_id").to_pylist()
    assert ids == ["Green-X-1-0", "Red-3-0", "Red-1-1", "Red-3-1"]
    assert order(out).to_pylist()[0]["parent_station_ids"] == ["place-g", "h0"]


def service_days(out):
    return pq.read_table(out / "service_days" / f"snapshot={SID}" / "part-0.parquet")


def test_service_days_list_the_services_running_each_date(tmp_path):
    out = tmp_path / "ref"
    q = build_tables(kept(tmp_path).path, out)
    t = service_days(out)
    assert t.schema == SERVICE_DAYS_SCHEMA
    rows = t.to_pylist()
    on = lambda d: [(r["route_id"], r["service_id"], r["typicality"]) for r in rows
                    if r["service_date"] == d]

    assert on(date(2026, 11, 26)) == [("Green-X", "h1", 3), ("Red", "h1", 3)]     # Thanksgiving
    assert on(date(2026, 11, 27)) == [("Green-X", "s1", 1), ("Red", "s1", 1)]
    assert on(date(2026, 11, 28)) == [("Green-X", "s2", 1), ("Red", "s2", 1)]     # Saturday
    assert on(date(2026, 12, 1)) == [("Green-X", "m1", 4), ("Green-X", "s1", 1), ("Red", "s1", 1)]
    assert rows[0]["service_description"] == "Holiday (Sunday schedule)"
    assert {r["route_id"] for r in rows} == {"Red", "Green-X"}                     # no bus
    assert (rows[0]["service_date"], rows[-1]["service_date"]) == (date(2026, 11, 26), date(2027, 4, 3))
    # 129 days with 2 rows each, plus Green-X's modified service on 12-01
    assert q["service_days"] == {"rows": 259, "services": 4, "services_without_attributes": [],
                                 "by_typicality": {"1": 256, "3": 2, "4": 1},
                                 "files_missing": [], "unknown_exception_type": 0}


def test_service_days_without_a_calendar_is_empty_and_says_so(tmp_path):
    out = tmp_path / "ref"
    q = build_tables(kept(tmp_path, calendar=None, calendar_dates=None).path, out)
    assert service_days(out).num_rows == 0
    assert q["service_days"]["files_missing"] == ["calendar.txt", "calendar_dates.txt"]


def test_rebuild_is_byte_identical_and_replaces_the_partition(tmp_path):
    snap = kept(tmp_path)
    a, b = tmp_path / "a", tmp_path / "b"
    build_tables(snap.path, a)
    stray = a / "stops" / f"snapshot={SID}" / "part-old.parquet"
    stray.write_bytes(b"old")
    build_tables(snap.path, a)
    build_tables(snap.path, b)
    files = sorted(p.relative_to(a) for p in a.rglob("*") if p.is_file())
    assert [str(f) for f in files] == [
        f"quality/snapshot={SID}.json",
        f"route_stop_order/snapshot={SID}/part-0.parquet",
        f"service_days/snapshot={SID}/part-0.parquet",
        f"stops/snapshot={SID}/part-0.parquet",
    ]
    for f in files:
        assert (a / f).read_bytes() == (b / f).read_bytes()


def test_the_snapshot_is_only_read(tmp_path):
    snap = kept(tmp_path)
    before = {p.name: p.read_bytes() for p in snap.path.iterdir()}
    build_tables(snap.path, tmp_path / "ref")
    assert {p.name: p.read_bytes() for p in snap.path.iterdir()} == before


def test_cli(tmp_path, capsys):
    kept(tmp_path)
    root, out = str(tmp_path / "gtfs"), str(tmp_path / "ref")
    assert main(["--all", "--root", root, "--out", out]) == 0
    assert capsys.readouterr().out.startswith(f"{SID}  stops 22  patterns 6 (5 typical, 1 canonical)  issues 0")
    assert main(["--snapshot", "nope", "--root", root, "--out", out]) == 1
    assert "nope" in capsys.readouterr().err


def test_fetch_build_builds_tables_only_for_a_new_snapshot(tmp_path, capsys):
    src = write_gtfs(tmp_path / "src" / "feed.zip")
    root, out = tmp_path / "gtfs", tmp_path / "ref"
    args = ["fetch", "--url", src.as_uri(), "--root", str(root), "--build", "--out", str(out)]
    assert gtfs_snapshots.main(args) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].startswith("new snapshot ") and " patterns 6 " in lines[1]
    built = list(out.rglob("*.parquet"))
    assert len(built) == 3

    assert gtfs_snapshots.main(args) == 0
    assert capsys.readouterr().out.startswith("same bytes as ")
    assert sorted(out.rglob("*.parquet")) == sorted(built)
