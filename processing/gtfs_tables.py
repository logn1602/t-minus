"""Reference tables built from one kept GTFS snapshot.

    python -m processing.gtfs_tables --all
    python -m processing.gtfs_tables --snapshot ID [--snapshot ID ...]

For snapshot S this writes, replacing whatever was there:
    <out>/stops/snapshot=S/part-0.parquet
    <out>/route_stop_order/snapshot=S/part-0.parquet
    <out>/service_days/snapshot=S/part-0.parquet
    <out>/quality/snapshot=S.json

The snapshot itself is only read (processing/gtfs_snapshots.py keeps it).
Which snapshot a service date uses is docs/decisions/0002. Rebuilding from
the same snapshot gives byte-identical files for the same pyarrow version.

stops: every row of stops.txt with its parent station's id and name.
route_stop_order: for light rail and subway routes (route_type 0 and 1, what
ingest collects), each typical route pattern (typicality 1) with the stops of
its representative trip in stop_sequence order and their parent stations.
Branches are separate patterns. A route and direction with no typical
pattern gets its canonical ones instead (selected_by says which).
service_days: for each date in the feed's range, the services that run on
it for those routes (calendar.txt, then calendar_dates.txt), with their
description and service_schedule_typicality from calendar_attributes.txt
(1 typical, 3 holiday, 4 planned modified service, ...).
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import sys
import time
import zipfile
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from processing.gtfs_snapshots import DEFAULT_ROOT, list_snapshots, load_snapshot

ROUTE_TYPES = (0, 1)          # light rail, subway
TYPICAL = 1                   # route_pattern_typicality
CANONICAL = 1                 # canonical_route_pattern
EXAMPLES = 5

STOPS_SCHEMA = pa.schema([
    pa.field("stop_id", pa.string(), nullable=False),
    pa.field("stop_name", pa.string()),
    pa.field("location_type", pa.int8(), nullable=False),
    pa.field("parent_station", pa.string()),
    pa.field("parent_station_name", pa.string()),
    pa.field("platform_code", pa.string()),
    pa.field("platform_name", pa.string()),
    pa.field("vehicle_type", pa.int8()),
    pa.field("stop_lat", pa.float64()),
    pa.field("stop_lon", pa.float64()),
])

ORDER_SCHEMA = pa.schema([
    pa.field("route_id", pa.string(), nullable=False),
    pa.field("direction_id", pa.int8(), nullable=False),
    pa.field("route_pattern_id", pa.string(), nullable=False),
    pa.field("route_pattern_name", pa.string()),
    pa.field("typicality", pa.int8()),
    pa.field("canonical", pa.int8()),
    pa.field("sort_order", pa.int32()),
    pa.field("representative_trip_id", pa.string(), nullable=False),
    pa.field("selected_by", pa.string(), nullable=False),
    pa.field("stop_ids", pa.list_(pa.string()), nullable=False),
    pa.field("parent_station_ids", pa.list_(pa.string()), nullable=False),
])

SERVICE_DAYS_SCHEMA = pa.schema([
    pa.field("service_date", pa.date32(), nullable=False),
    pa.field("route_id", pa.string(), nullable=False),
    pa.field("service_id", pa.string(), nullable=False),
    pa.field("service_description", pa.string()),
    pa.field("typicality", pa.int8()),
])

_WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")


def _replace_file(path: Path, write) -> None:
    """Write through a temp file next to path, then swap it in."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    write(tmp)
    os.replace(tmp, path)


def _text(value: str | None) -> str | None:
    value = (value or "").strip()
    return value or None


def _int(value: str | None, blank: int | None = None) -> int | None:
    value = (value or "").strip()
    return int(value) if value else blank


def _float(value: str | None) -> float | None:
    value = (value or "").strip()
    return float(value) if value else None


def _rows(z: zipfile.ZipFile, name: str):
    with z.open(name) as f:
        yield from csv.DictReader(io.TextIOWrapper(f, "utf-8-sig", newline=""))


def _stop_rows(z: zipfile.ZipFile, q: dict) -> list[dict]:
    raw = {r["stop_id"]: r for r in _rows(z, "stops.txt")}
    out = []
    for stop_id in sorted(raw):
        r = raw[stop_id]
        parent = _text(r.get("parent_station"))
        if parent is not None and parent not in raw:
            q["stops"]["parent_not_in_stops"] += 1
        out.append({
            "stop_id": stop_id,
            "stop_name": _text(r.get("stop_name")),
            "location_type": _int(r.get("location_type"), blank=0),   # GTFS: blank is 0
            "parent_station": parent,
            "parent_station_name": _text(raw[parent].get("stop_name")) if parent in raw else None,
            "platform_code": _text(r.get("platform_code")),
            "platform_name": _text(r.get("platform_name")),
            "vehicle_type": _int(r.get("vehicle_type")),
            "stop_lat": _float(r.get("stop_lat")),
            "stop_lon": _float(r.get("stop_lon")),
        })
    q["stops"]["rows"] = len(out)
    q["stops"]["by_location_type"] = dict(sorted(Counter(str(r["location_type"]) for r in out).items()))
    q["stops"]["with_parent"] = sum(r["parent_station"] is not None for r in out)
    return out


def _routes(z: zipfile.ZipFile) -> list[str]:
    """Light rail and subway routes."""
    return sorted(r["route_id"] for r in _rows(z, "routes.txt")
                  if _int(r.get("route_type")) in ROUTE_TYPES)


def _select_patterns(z: zipfile.ZipFile, routes: list[str], q: dict) -> list[tuple[dict, str]]:
    """Typical patterns of light rail and subway routes, or canonical ones for
    a route and direction that has no typical pattern."""
    q["patterns"]["routes"] = routes
    by_dir = defaultdict(list)
    for p in _rows(z, "route_patterns.txt"):
        if p["route_id"] in routes:
            by_dir[(p["route_id"], _int(p["direction_id"]))].append(p)

    chosen = []
    for key in sorted(by_dir):
        pats = by_dir[key]
        typical = [p for p in pats if _int(p.get("route_pattern_typicality")) == TYPICAL]
        canonical = [p for p in pats if _int(p.get("canonical_route_pattern")) == CANONICAL]
        picked, how = (typical, "typical") if typical else (canonical, "canonical")
        if not picked:
            q["patterns"]["route_directions_without_pattern"].append(f"{key[0]} {key[1]}")
        q["patterns"]["selected"][how] += len(picked)
        for p in pats:
            if p in picked:
                chosen.append((p, how))
            else:
                q["patterns"]["excluded_by_typicality"][p.get("route_pattern_typicality") or "blank"] += 1
    return chosen


def _trip_stops(z: zipfile.ZipFile, trip_ids: set[str]) -> dict[str, list[str]]:
    """Stop ids of the given trips in stop_sequence order. stop_times.txt is
    the biggest file in the feed, so it is streamed and only these trips kept."""
    found = defaultdict(list)
    with z.open("stop_times.txt") as f:
        reader = csv.reader(io.TextIOWrapper(f, "utf-8-sig", newline=""))
        header = next(reader)
        trip_i, stop_i, seq_i = (header.index(c) for c in ("trip_id", "stop_id", "stop_sequence"))
        for row in reader:
            if row[trip_i] in trip_ids:
                found[row[trip_i]].append((int(row[seq_i]), row[stop_i]))
    return {t: [s for _, s in sorted(stops)] for t, stops in found.items()}


def _order_rows(z: zipfile.ZipFile, routes: list[str], stops: list[dict], q: dict) -> list[dict]:
    chosen = _select_patterns(z, routes, q)
    trips = _trip_stops(z, {p["representative_trip_id"] for p, _ in chosen})
    parent_of = {s["stop_id"]: s["parent_station"] for s in stops}
    pats = q["patterns"]

    out = []
    for p, how in chosen:
        stop_ids = trips.get(p["representative_trip_id"])
        if not stop_ids:
            pats["representative_trip_missing"].append(p["route_pattern_id"])
            continue
        parents = []
        for sid in stop_ids:
            parent = parent_of.get(sid)
            if parent is None:
                # No parent: the stop stands for itself, and is counted.
                pats["stops_without_parent"][f"{p['route_pattern_id']} {sid}"] += 1
                parent = sid
            parents.append(parent)
        repeated = sorted(k for k, n in Counter(parents).items() if n > 1)
        if repeated:
            pats["repeated_parent"].append(f"{p['route_pattern_id']} {','.join(repeated)}")
        out.append({
            "route_id": p["route_id"],
            "direction_id": _int(p["direction_id"]),
            "route_pattern_id": p["route_pattern_id"],
            "route_pattern_name": _text(p.get("route_pattern_name")),
            "typicality": _int(p.get("route_pattern_typicality")),
            "canonical": _int(p.get("canonical_route_pattern")),
            "sort_order": _int(p.get("route_pattern_sort_order")),
            "representative_trip_id": p["representative_trip_id"],
            "selected_by": how,
            "stop_ids": stop_ids,
            "parent_station_ids": parents,
        })
    out.sort(key=lambda r: (r["route_id"], r["direction_id"],
                            r["sort_order"] if r["sort_order"] is not None else -1,
                            r["route_pattern_id"]))
    return out


def _gtfs_date(value: str) -> date:
    return datetime.strptime(value.strip(), "%Y%m%d").date()


def _service_day_rows(z: zipfile.ZipFile, routes: list[str], start: date, end: date,
                      q: dict) -> list[dict]:
    """Services of the given routes running on each date from start to end."""
    names = set(z.namelist())
    qs = q["service_days"]
    missing = [n for n in ("calendar.txt", "calendar_dates.txt", "calendar_attributes.txt")
               if n not in names]
    qs["files_missing"] = missing
    if "calendar.txt" in missing and "calendar_dates.txt" in missing:
        qs.update(rows=0, services=0, services_without_attributes=[], by_typicality={},
                  unknown_exception_type=0)
        return []

    route_services = set()
    with z.open("trips.txt") as f:
        reader = csv.reader(io.TextIOWrapper(f, "utf-8-sig", newline=""))
        header = next(reader)
        route_i, service_i = header.index("route_id"), header.index("service_id")
        for row in reader:
            if row[route_i] in routes:
                route_services.add((row[route_i], row[service_i]))
    services = {s for _, s in route_services}

    weekly = {}
    if "calendar.txt" not in missing:
        for c in _rows(z, "calendar.txt"):
            if c["service_id"] in services:
                days = {i for i, name in enumerate(_WEEKDAYS) if c.get(name, "").strip() == "1"}
                weekly[c["service_id"]] = (_gtfs_date(c["start_date"]), _gtfs_date(c["end_date"]), days)
    added, removed = defaultdict(set), defaultdict(set)
    qs["unknown_exception_type"] = 0
    if "calendar_dates.txt" not in missing:
        for e in _rows(z, "calendar_dates.txt"):
            if e["service_id"] not in services:
                continue
            kind = _int(e.get("exception_type"))
            if kind == 1:
                added[_gtfs_date(e["date"])].add(e["service_id"])
            elif kind == 2:
                removed[_gtfs_date(e["date"])].add(e["service_id"])
            else:
                qs["unknown_exception_type"] += 1
    attrs = {}
    if "calendar_attributes.txt" not in missing:
        attrs = {a["service_id"]: a for a in _rows(z, "calendar_attributes.txt")
                 if a["service_id"] in services}

    out = []
    d = start
    while d <= end:
        running = {s for s, (first, last, days) in weekly.items()
                   if first <= d <= last and d.weekday() in days}
        running = (running | added[d]) - removed[d]
        for route, service in sorted(route_services):
            if service in running:
                a = attrs.get(service, {})
                out.append({
                    "service_date": d, "route_id": route, "service_id": service,
                    "service_description": _text(a.get("service_description")),
                    "typicality": _int(a.get("service_schedule_typicality")),
                })
        d += timedelta(days=1)
    out.sort(key=lambda r: (r["service_date"], r["route_id"], r["service_id"]))
    qs["rows"] = len(out)
    qs["services"] = len(services)
    qs["services_without_attributes"] = sorted(services - set(attrs))[:EXAMPLES]
    qs["by_typicality"] = dict(sorted(Counter(
        "blank" if r["typicality"] is None else str(r["typicality"]) for r in out).items()))
    return out


def _write_table(rows: list[dict], schema: pa.Schema, path: Path) -> None:
    table = pa.Table.from_pydict({f.name: [r[f.name] for r in rows] for f in schema}, schema=schema)
    _replace_file(path, lambda tmp: pq.write_table(table, tmp, compression="zstd"))
    for other in path.parent.glob("*.parquet"):
        if other != path:
            other.unlink()


def build_tables(snapshot_dir: Path, out: Path) -> dict:
    """Build the tables and the quality file for one snapshot. Returns the
    quality summary."""
    snap = load_snapshot(Path(snapshot_dir))
    q = {
        "snapshot": snap.id,
        "feed_version": snap.feed_version,
        "feed_start_date": snap.feed_start_date.isoformat(),
        "feed_end_date": snap.feed_end_date.isoformat(),
        "sha256": snap.sha256,
        "stops": {"parent_not_in_stops": 0},
        "patterns": {
            "route_types": list(ROUTE_TYPES),
            "selected": {"typical": 0, "canonical": 0},
            "excluded_by_typicality": Counter(),
            "route_directions_without_pattern": [],
            "representative_trip_missing": [],
            "stops_without_parent": Counter(),
            "repeated_parent": [],
        },
        "service_days": {},
    }
    with zipfile.ZipFile(snap.zip_path) as z:
        routes = _routes(z)
        stops = _stop_rows(z, q)
        order = _order_rows(z, routes, stops, q)
        days = _service_day_rows(z, routes, snap.feed_start_date, snap.feed_end_date, q)

    pats = q["patterns"]
    pats["excluded_by_typicality"] = dict(sorted(pats["excluded_by_typicality"].items()))
    pats["stops_without_parent"] = {
        "n": sum(pats["stops_without_parent"].values()),
        "examples": sorted(pats["stops_without_parent"])[:EXAMPLES],
    }
    pats["rows"] = len(order)
    pats["by_route"] = {r: sum(o["route_id"] == r for o in order) for r in pats["routes"]}

    part = f"snapshot={snap.id}"
    _write_table(stops, STOPS_SCHEMA, out / "stops" / part / "part-0.parquet")
    _write_table(order, ORDER_SCHEMA, out / "route_stop_order" / part / "part-0.parquet")
    _write_table(days, SERVICE_DAYS_SCHEMA, out / "service_days" / part / "part-0.parquet")
    text = json.dumps(q, indent=2, sort_keys=True) + "\n"
    _replace_file(out / "quality" / f"{part}.json", lambda tmp: tmp.write_text(text, encoding="utf-8"))
    return q


def summary(q: dict) -> str:
    p = q["patterns"]
    odd = (len(p["route_directions_without_pattern"]) + len(p["representative_trip_missing"])
           + p["stops_without_parent"]["n"] + len(p["repeated_parent"]))
    return (f"{q['snapshot']}  stops {q['stops']['rows']}  patterns {p['rows']}"
            f" ({p['selected']['typical']} typical, {p['selected']['canonical']} canonical)"
            f"  issues {odd}  service days {q['service_days']['rows']}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build GTFS reference tables from kept snapshots.")
    parser.add_argument("--root", type=Path, default=DEFAULT_ROOT, help="snapshot root")
    parser.add_argument("--out", type=Path, default=Path("data/reference"), help="table root")
    which = parser.add_mutually_exclusive_group(required=True)
    which.add_argument("--snapshot", action="append", help="snapshot id to build, repeatable")
    which.add_argument("--all", action="store_true", help="every kept snapshot")
    args = parser.parse_args(argv)

    snaps = {s.id: s for s in list_snapshots(args.root)}
    ids = sorted(snaps) if args.all else sorted(set(args.snapshot))
    unknown = [i for i in ids if i not in snaps]
    if unknown or not ids:
        print(f"no such snapshot under {args.root}: {', '.join(unknown) or '(none kept)'}",
              file=sys.stderr)
        return 1
    for sid in ids:
        t0 = time.monotonic()
        q = build_tables(snaps[sid].path, args.out)
        print(f"{summary(q)}  {time.monotonic() - t0:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
