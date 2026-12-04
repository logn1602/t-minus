from datetime import date, datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from processing import gtfs_snapshots
from processing.build_silver import SCHEMA
from processing.gtfs_tables import build_tables
from scripts.gtfs_coverage import coverage, main, render
from tests.gtfs_fixtures import write_gtfs

T = datetime(2026, 11, 30, 14, 0, tzinfo=timezone.utc)
SID = "2026-12-03_winter-2027-2026-12-03t14-41-27-00-00-version-d"


def silver_day(root, day, rows):
    """rows: (stop_id, route_id, direction_id, how many)."""
    events = []
    for stop_id, route, direction, n in rows:
        for i in range(n):
            events.append({
                "service_date": day, "event_type": "arrival", "vehicle_id": "v1",
                "route_id": route, "direction_id": direction, "trip_id": "t1",
                "stop_id": stop_id, "stop_sequence": 1, "visit_index": i,
                "event_time": T, "prev_time": T, "inferred": False,
                "received_at": T, "conn": "aaaaaaaa", "seq": i,
            })
    path = root / "stop_events" / f"service_date={day}" / "part-0.parquet"
    path.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(events, schema=SCHEMA), path)


def setup(tmp_path):
    ref = tmp_path / "reference"
    src = write_gtfs(tmp_path / "src" / "feed.zip")       # covers 2026-11-26 to 2027-04-03
    snap = gtfs_snapshots.fetch(ref / "gtfs", src.as_uri(),
                                now=datetime(2026, 12, 3, 22, tzinfo=timezone.utc)).snapshot
    build_tables(snap.path, ref)
    silver = tmp_path / "silver"
    silver_day(silver, date(2026, 11, 30), [
        ("a1", "Red", 0, 3),          # platform, on Red-1-0
        ("A-01", "Red", 0, 2),        # track id, parent Alpha is on the pattern
        ("zzz", "Red", 0, 1),         # not in stops.txt
        ("c0", "Green-X", 0, 4),      # Gamma is not on Green-X
    ])
    silver_day(silver, date(2026, 12, 1), [("b1", "Red", 1, 5)])
    silver_day(silver, date(2026, 11, 20), [("a1", "Red", 0, 1)])   # before the feed
    return silver, ref


def test_coverage_counts_by_service_date(tmp_path):
    silver, ref = setup(tmp_path)
    c = coverage(silver, ref)

    assert [(x["date"], x["snapshot"]) for x in c["days"]] == [
        (date(2026, 11, 20), None), (date(2026, 11, 30), SID), (date(2026, 12, 1), SID)]
    nov30 = c["days"][1]
    assert (nov30["stop_ids"], nov30["mapped_stop_ids"]) == (4, 3)
    assert (nov30["rows"], nov30["mapped_rows"], nov30["on_pattern_rows"]) == (10, 9, 5)
    assert c["days"][2]["on_pattern_rows"] == 5
    assert c["total"] == {"stop_ids": 5, "mapped_stop_ids": 3, "rows": 16,
                          "mapped_rows": 14, "on_pattern_rows": 10}

    # a1 maps on 11-30 but has no snapshot on 11-20, so it is listed for that date
    assert c["unmapped"] == [
        {"stop_id": "a1", "rows": 1, "routes": ["Red"], "dates": [date(2026, 11, 20)]},
        {"stop_id": "zzz", "rows": 1, "routes": ["Red"], "dates": [date(2026, 11, 30)]},
    ]
    assert c["off_pattern"] == [{"route_id": "Green-X", "direction_id": 0, "stop_id": "c0",
                                 "parent": "place-c", "parent_name": "Gamma", "rows": 4}]


def test_render_and_cli(tmp_path, capsys):
    silver, ref = setup(tmp_path)
    text = render(coverage(silver, ref))
    assert "| 2026-11-20 | none covers it |" in text
    assert f"| 2026-11-30 | {SID} | 3/4 (75.0%) | 9/10 (90.0%) | 5/9 (55.5%) |" in text
    assert "| all |  | 3/5 (60.0%) | 14/16 (87.5%) | 10/14 (71.4%) |" in text
    assert "| zzz | 1 | Red | 2026-11-30 |" in text
    assert "| Green-X | 0 | c0 | place-c (Gamma) | 4 |" in text

    assert main(["--silver", str(silver), "--reference", str(ref)]) == 0
    assert capsys.readouterr().out.strip() == text
    assert main(["--silver", str(tmp_path / "none"), "--reference", str(ref)]) == 1


def test_missing_tables_are_reported(tmp_path, capsys):
    silver, ref = setup(tmp_path)
    for p in (ref / "stops").rglob("*.parquet"):
        p.unlink()
    assert main(["--silver", str(silver), "--reference", str(ref)]) == 1
    assert "python -m processing.gtfs_tables --snapshot" in capsys.readouterr().err
