"""How well silver stop events map onto the GTFS reference tables.

    python -m scripts.gtfs_coverage [--silver data/silver] [--reference data/reference]

For each silver service date: the snapshot it uses (ADR 0002), the stop_ids
and rows whose stop_id maps to a parent station, and the rows whose parent
station is on a selected pattern of their route and direction. Lists every
stop_id that does not map and the biggest groups off the patterns.
Read-only: nothing in silver or the reference tables is written.
"""

from __future__ import annotations

import argparse
import sys
from collections import defaultdict
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from processing.gtfs_snapshots import list_snapshots, snapshot_for

TOP = 15


def _reference(ref: Path, snapshot_id: str):
    """(stop_id -> (parent, parent name), {(route, direction, parent)} on a pattern)."""
    part = f"snapshot={snapshot_id}"
    stops_path = ref / "stops" / part / "part-0.parquet"
    order_path = ref / "route_stop_order" / part / "part-0.parquet"
    if not (stops_path.exists() and order_path.exists()):
        raise FileNotFoundError(
            f"no tables for {snapshot_id}; run python -m processing.gtfs_tables --snapshot {snapshot_id}")
    parents = {r["stop_id"]: (r["parent_station"], r["parent_station_name"])
               for r in pq.read_table(stops_path).to_pylist() if r["parent_station"]}
    on_pattern = {(r["route_id"], r["direction_id"], p)
                  for r in pq.read_table(order_path).to_pylist() for p in r["parent_station_ids"]}
    return parents, on_pattern


def coverage(silver: Path, ref: Path, gtfs_root: Path | None = None) -> dict:
    files = str(silver / "stop_events" / "*" / "*.parquet")
    groups = duckdb.sql(
        f"select service_date, stop_id, route_id, direction_id, count(*) "
        f"from read_parquet('{files}', hive_partitioning = false) group by all order by all"
    ).fetchall()
    snapshots = list_snapshots(gtfs_root or ref / "gtfs")
    by_date = defaultdict(list)
    for d, stop_id, route, direction, n in groups:
        by_date[d].append((stop_id, route, direction, n))

    tables, days = {}, []
    unmapped = defaultdict(lambda: {"rows": 0, "routes": set(), "dates": set()})
    off = defaultdict(int)
    for d in sorted(by_date):
        snap = snapshot_for(d, snapshots)
        rows = by_date[d]
        day = {"date": d, "snapshot": snap.id if snap else None,
               "stop_ids": len({s for s, *_ in rows}), "rows": sum(n for *_, n in rows),
               "mapped_stop_ids": 0, "mapped_rows": 0, "on_pattern_rows": 0}
        days.append(day)
        if snap is None:
            for stop_id, route, _, n in rows:
                u = unmapped[stop_id]
                u["rows"] += n
                u["routes"].add(route)
                u["dates"].add(d)
            continue
        if snap.id not in tables:
            tables[snap.id] = _reference(ref, snap.id)
        parents, on_pattern = tables[snap.id]
        mapped = set()
        for stop_id, route, direction, n in rows:
            if stop_id not in parents:
                u = unmapped[stop_id]
                u["rows"] += n
                u["routes"].add(route)
                u["dates"].add(d)
                continue
            mapped.add(stop_id)
            day["mapped_rows"] += n
            parent, name = parents[stop_id]
            if (route, direction, parent) in on_pattern:
                day["on_pattern_rows"] += n
            else:
                off[(route, direction, stop_id, parent, name)] += n
        day["mapped_stop_ids"] = len(mapped)

    all_ids = {s for rows in by_date.values() for s, *_ in rows}
    total = {
        "stop_ids": len(all_ids),
        "mapped_stop_ids": len(all_ids - set(unmapped)),
        "rows": sum(x["rows"] for x in days),
        "mapped_rows": sum(x["mapped_rows"] for x in days),
        "on_pattern_rows": sum(x["on_pattern_rows"] for x in days),
    }
    return {
        "days": days,
        "total": total,
        "unmapped": [{"stop_id": s, "rows": u["rows"], "routes": sorted(r for r in u["routes"] if r),
                      "dates": sorted(u["dates"])}
                     for s, u in sorted(unmapped.items(), key=lambda kv: (-kv[1]["rows"], kv[0]))],
        "off_pattern": [{"route_id": k[0], "direction_id": k[1], "stop_id": k[2], "parent": k[3],
                         "parent_name": k[4], "rows": n}
                        for k, n in sorted(off.items(), key=lambda kv: (-kv[1], kv[0]))],
    }


def _share(part: int, whole: int) -> str:
    """Truncated, not rounded, so 100.0% means none missing."""
    return f"{part:,}/{whole:,} ({part * 1000 // whole / 10:.1f}%)" if whole else "0/0"


def render(c: dict) -> str:
    out = ["| service date | snapshot | stop_ids mapped | rows mapped | rows on a pattern |",
           "|---|---|---|---|---|"]
    for x in c["days"] + [dict(c["total"], date="all", snapshot="")]:
        snap = "none covers it" if x["snapshot"] is None else x["snapshot"]
        out.append(f"| {x['date']} | {snap} "
                   f"| {_share(x['mapped_stop_ids'], x['stop_ids'])} "
                   f"| {_share(x['mapped_rows'], x['rows'])} "
                   f"| {_share(x['on_pattern_rows'], x['mapped_rows'])} |")
    out.append("")
    if c["unmapped"]:
        out += ["Unmapped stop_ids:", "", "| stop_id | rows | routes | dates |", "|---|---|---|---|"]
        out += [f"| {u['stop_id']} | {u['rows']:,} | {','.join(u['routes'])} "
                f"| {','.join(str(d) for d in u['dates'])} |" for u in c["unmapped"]]
    else:
        out.append("Unmapped stop_ids: none.")
    out.append("")
    off = c["off_pattern"]
    out.append(f"Rows off the selected patterns: {sum(o['rows'] for o in off):,} in {len(off)} groups"
               + (f", the biggest {min(TOP, len(off))}:" if off else "."))
    if off:
        out += ["", "| route | direction | stop_id | parent | rows |", "|---|---|---|---|---|"]
        out += [f"| {o['route_id']} | {o['direction_id']} | {o['stop_id']} "
                f"| {o['parent']} ({o['parent_name']}) | {o['rows']:,} |" for o in off[:TOP]]
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Silver stop_id coverage by the GTFS reference tables.")
    parser.add_argument("--silver", type=Path, default=Path("data/silver"), help="silver root")
    parser.add_argument("--reference", type=Path, default=Path("data/reference"), help="reference root")
    args = parser.parse_args(argv)
    if not list((args.silver / "stop_events").glob("*/*.parquet")):
        print(f"no silver stop events under {args.silver}", file=sys.stderr)
        return 1
    try:
        print(render(coverage(args.silver, args.reference)))
    except FileNotFoundError as e:
        print(e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
