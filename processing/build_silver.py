"""Build silver stop events from bronze, one service date at a time.

    python -m processing.build_silver --all
    python -m processing.build_silver --date 2026-12-02 [--date 2026-12-03 ...]

For each service date D this writes, replacing whatever was there:
    <out>/stop_events/service_date=D/part-0.parquet
    <out>/stop_events_quality/service_date=D.json

Rerunning over the same bronze gives byte-identical files (for the same
pyarrow version). A day whose window bronze does not cover on both sides
(collection started during it, or has not got past it yet) is marked
"complete": false in its quality file.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from processing import silver_events as se
from processing.bronze import ReadStats, hour_range, read_events, service_dates_in, service_window

UTC_US = pa.timestamp("us", tz="UTC")
SCHEMA = pa.schema([
    pa.field("service_date", pa.date32(), nullable=False),
    pa.field("event_type", pa.string(), nullable=False),
    pa.field("vehicle_id", pa.string(), nullable=False),
    pa.field("route_id", pa.string()),
    pa.field("direction_id", pa.int8()),
    pa.field("trip_id", pa.string()),
    pa.field("stop_id", pa.string(), nullable=False),
    pa.field("stop_sequence", pa.int32()),
    pa.field("visit_index", pa.int16(), nullable=False),
    pa.field("event_time", UTC_US, nullable=False),
    pa.field("prev_time", UTC_US),
    pa.field("inferred", pa.bool_(), nullable=False),
    pa.field("received_at", UTC_US, nullable=False),
    pa.field("conn", pa.string(), nullable=False),
    pa.field("seq", pa.int64(), nullable=False),
])


def _replace_file(path: Path, write) -> None:
    """Write through a temp file next to path, then swap it in."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    write(tmp)
    os.replace(tmp, path)


def build_day(root: Path, out: Path, service_date: date) -> dict:
    """Build one service date. Returns its quality summary."""
    start, end = service_window(service_date)
    stats = ReadStats()
    tracker = se.VehicleTracker(service_date, end)
    for rec, received_at in read_events(root, start, end, stats=stats):
        tracker.feed(rec, received_at)
    events = tracker.finish()

    hours = hour_range(root)
    quality = tracker.quality()
    quality["read"] = stats.as_dict()
    quality["window"] = {"start": start.isoformat(), "end": end.isoformat()}
    # Covered if bronze has an hour before the window and one after it.
    quality["complete"] = hours is not None and hours[0] < start and hours[1] >= end
    quality["thresholds"] = {
        "FLIP_WINDOW_S": se.FLIP_WINDOW_S, "MAX_SPEED_MPS": se.MAX_SPEED_MPS,
        "MIN_JUMP_M": se.MIN_JUMP_M, "REMOVE_GRACE_S": se.REMOVE_GRACE_S,
        "REVISIT_MIN_STOPS": se.REVISIT_MIN_STOPS,
    }

    # Column by column: dataclasses.asdict deep-copies every value and was a
    # fifth of the run time.
    table = pa.Table.from_pydict(
        {f.name: [getattr(e, f.name) for e in events] for f in SCHEMA}, schema=SCHEMA)
    part_dir = out / "stop_events" / f"service_date={service_date.isoformat()}"
    part = part_dir / "part-0.parquet"
    _replace_file(part, lambda tmp: pq.write_table(table, tmp, compression="zstd"))
    for other in part_dir.glob("*.parquet"):
        if other != part:
            other.unlink()

    qpath = out / "stop_events_quality" / f"service_date={service_date.isoformat()}.json"
    text = json.dumps(quality, indent=2, sort_keys=True) + "\n"
    _replace_file(qpath, lambda tmp: tmp.write_text(text, encoding="utf-8"))
    return quality


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build silver stop events from bronze.")
    parser.add_argument("--root", type=Path, default=Path("data/bronze/mbta"),
                        help="bronze root holding stream=vehicles/")
    parser.add_argument("--out", type=Path, default=Path("data/silver"), help="silver root")
    which = parser.add_mutually_exclusive_group(required=True)
    which.add_argument("--date", type=date.fromisoformat, action="append",
                       help="service date to build (YYYY-MM-DD), repeatable")
    which.add_argument("--all", action="store_true", help="every service date in bronze")
    args = parser.parse_args(argv)

    dates = service_dates_in(args.root) if args.all else sorted(set(args.date))
    if not dates:
        print(f"no bronze vehicle files under {args.root}", file=sys.stderr)
        return 1
    for d in dates:
        t0 = time.monotonic()
        q = build_day(args.root, args.out, d)
        ev = q["events"]
        print(f"{d}  arrivals {ev.get('arrival', 0)} (+{ev.get('arrival_inferred', 0)} inferred)"
              f"  departures {ev.get('departure', 0)}  suppressed {q['suppressed']['n']}"
              f"  {'complete' if q['complete'] else 'PARTIAL'}  {time.monotonic() - t0:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
