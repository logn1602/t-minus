import json
from datetime import date, datetime, timedelta, timezone

import pyarrow.parquet as pq

from processing.build_silver import SCHEMA, build_day, main
from tests.bronze_fixtures import MON, Feed, write_part

DAY = date(2026, 11, 30)


def bronze(root, complete=True):
    """A small run on 11-30 (Monday 09:00 Boston), plus, if complete, a line
    from the service day before and one from the day after, so bronze covers
    the whole 11-30 window."""
    f = Feed("aaaaaaaa", MON)
    f.reset(0, f.v("v1", "STOPPED_AT", 10, 0), f.v("v2", "INCOMING_AT", 10, 0, route="Green-B"))
    f.update(5, f.v("v2", "STOPPED_AT", 10, 5, route="Green-B"))
    f.update(10, f.v("v1", "IN_TRANSIT_TO", 20, 10))
    f.update(20, f.v("v1", "IN_TRANSIT_TO", 30, 20))
    f.update(90, f.v("v1", "STOPPED_AT", 30, 90))
    f.update(95, f.v("v1", "STOPPED_AT", 30, 95))
    write_part(root, MON, "part-0", f.lines)
    if complete:
        before = datetime(2026, 11, 30, 8, tzinfo=timezone.utc)     # 03:00 Boston: 11-29
        write_part(root, before, "part-0", Feed("cccccccc", before).remove(0, "v1").lines)
        after = datetime(2026, 12, 1, 9, tzinfo=timezone.utc)       # 04:00 Boston: 12-01
        write_part(root, after, "part-0", Feed("bbbbbbbb", after).remove(0, "v1").lines)


def table(out):
    return pq.read_table(out / "stop_events" / f"service_date={DAY}" / "part-0.parquet")


def quality(out):
    path = out / "stop_events_quality" / f"service_date={DAY}.json"
    return json.loads(path.read_text(encoding="utf-8"))


def test_writes_events_with_the_schema_and_in_time_order(tmp_path):
    bronze(tmp_path / "bronze")
    build_day(tmp_path / "bronze", tmp_path / "silver", DAY)
    t = table(tmp_path / "silver")
    assert t.schema.equals(SCHEMA)
    assert str(t.schema.field("event_time").type) == "timestamp[us, tz=UTC]"
    rows = t.to_pylist()
    assert [(r["event_type"], r["vehicle_id"], r["stop_id"], r["inferred"]) for r in rows] == [
        ("arrival", "v2", "s10", False),
        ("departure", "v1", "s10", False),
        ("arrival", "v1", "s20", True),
        ("departure", "v1", "s20", False),
        ("arrival", "v1", "s30", False),
    ]
    keys = [(r["vehicle_id"], r["trip_id"], r["stop_id"], r["event_type"], r["visit_index"])
            for r in rows]
    assert len(keys) == len(set(keys))
    first = rows[1]
    assert first["service_date"] == DAY
    assert first["event_time"] == MON + timedelta(seconds=10)
    assert first["prev_time"] == MON
    assert first["event_time"].tzinfo is not None
    assert (first["conn"], first["seq"], first["route_id"], first["direction_id"]) \
        == ("aaaaaaaa", 2, "Red", 0)


def test_quality_file(tmp_path):
    bronze(tmp_path / "bronze")
    build_day(tmp_path / "bronze", tmp_path / "silver", DAY)
    q = quality(tmp_path / "silver")
    assert q["complete"] is True
    assert q["window"] == {"start": "2026-11-30T09:00:00+00:00", "end": "2026-12-01T09:00:00+00:00"}
    assert (q["read"]["files"], q["read"]["events"], q["read"]["malformed"]) == (1, 6, 0)
    assert q["events"] == {"arrival": 2, "arrival_inferred": 1, "departure": 2}
    assert q["suppressed"] == {"n": 0, "by_cause": {}}
    assert q["thresholds"]["REMOVE_GRACE_S"] == 30
    assert set(q["cutoff"]) == {"from", "to", "vehicles_observed", "tracked_at_cutoff",
                                "changed_stop", "events", "candidates_discarded",
                                "last_event_at"}


def test_day_not_covered_on_both_sides_is_partial(tmp_path):
    bronze(tmp_path / "bronze", complete=False)
    assert build_day(tmp_path / "bronze", tmp_path / "silver", DAY)["complete"] is False
    after = datetime(2026, 12, 1, 9, tzinfo=timezone.utc)
    write_part(tmp_path / "bronze", after, "part-0", Feed("bbbbbbbb", after).remove(0, "v1").lines)
    # still partial: collection started during the day
    assert build_day(tmp_path / "bronze", tmp_path / "silver", DAY)["complete"] is False


def test_rebuild_replaces_the_partition_and_leaves_no_temp_files(tmp_path):
    out = tmp_path / "silver"
    part_dir = out / "stop_events" / f"service_date={DAY}"
    part_dir.mkdir(parents=True)
    (part_dir / "part-0.parquet").write_bytes(b"old")
    (part_dir / "part-1.parquet").write_bytes(b"left over from an older layout")
    bronze(tmp_path / "bronze")
    build_day(tmp_path / "bronze", out, DAY)
    assert sorted(p.name for p in part_dir.iterdir()) == ["part-0.parquet"]
    assert table(out).num_rows == 5
    assert not list(out.rglob("*.tmp"))


def test_rebuild_is_byte_identical(tmp_path):
    bronze(tmp_path / "bronze")
    build_day(tmp_path / "bronze", tmp_path / "a", DAY)
    build_day(tmp_path / "bronze", tmp_path / "b", DAY)
    for rel in [f"stop_events/service_date={DAY}/part-0.parquet",
                f"stop_events_quality/service_date={DAY}.json"]:
        assert (tmp_path / "a" / rel).read_bytes() == (tmp_path / "b" / rel).read_bytes()


def test_cli_builds_every_service_date(tmp_path, capsys):
    bronze(tmp_path / "bronze")
    assert main(["--root", str(tmp_path / "bronze"), "--out", str(tmp_path / "silver"),
                 "--all"]) == 0
    built = sorted(p.name for p in (tmp_path / "silver" / "stop_events").iterdir())
    assert built == ["service_date=2026-11-29", "service_date=2026-11-30",
                     "service_date=2026-12-01"]
    lines = capsys.readouterr().out.splitlines()
    assert "PARTIAL" in lines[0] and "PARTIAL" in lines[2]
    assert lines[1].startswith("2026-11-30  arrivals 2 (+1 inferred)  departures 2")
    assert "complete" in lines[1]


def test_cli_without_bronze_fails(tmp_path, capsys):
    assert main(["--root", str(tmp_path), "--out", str(tmp_path / "silver"), "--all"]) == 1
