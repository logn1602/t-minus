"""Finding and reading bronze files.

Bronze lives at <root>/stream=<name>/date=YYYY-MM-DD/hour=HH/part-*.jsonl,
with closed hours gzipped (.jsonl.gz). Partitions are UTC.

Rules 1 and 11 of docs/decisions/0001-silver-stop-events.md live here.
"""

from __future__ import annotations

import gzip
import json
from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Iterator
from zoneinfo import ZoneInfo

LOCAL_TZ = "America/New_York"
# Trains run past midnight, so 01:30 belongs to the previous service day.
# 04:00 local: weekend late-night service has run to 02:45 and the first
# trains start about 04:45 (NOTES.md, 2026-12-03). It also falls just after
# the feed's nightly empty reset at 03:59.
SERVICE_DAY_START_HOUR = 4

_LOCAL = ZoneInfo(LOCAL_TZ)


def find_files(root: Path, stream: str = "vehicles") -> tuple[list[str], list[str]]:
    """Return (files to read, open files skipped because a .gz copy exists).

    During compression an hour can briefly exist as both part.jsonl and
    part.jsonl.gz, and rsync may catch that. The .gz is the complete one."""
    base = Path(root) / f"stream={stream}"
    closed = set(base.glob("date=*/hour=*/part-*.jsonl.gz"))
    open_files = set(base.glob("date=*/hour=*/part-*.jsonl"))
    skipped = {p for p in open_files if p.with_name(p.name + ".gz") in closed}
    files = sorted(closed | (open_files - skipped))
    return [str(p) for p in files], sorted(str(p) for p in skipped)


# ---------------------------------------------------------------- service days

def service_window(service_date: date) -> tuple[datetime, datetime]:
    """Rule 11: service date D covers received_at in [04:00 Boston on D,
    04:00 Boston on D+1), returned in UTC. DST days are 23 or 25 hours."""
    start = datetime.combine(service_date, time(SERVICE_DAY_START_HOUR), _LOCAL)
    end = datetime.combine(service_date + timedelta(days=1), time(SERVICE_DAY_START_HOUR), _LOCAL)
    return start.astimezone(timezone.utc), end.astimezone(timezone.utc)


def service_date_of(ts: datetime) -> date:
    """The service date a UTC instant belongs to (see service_window)."""
    local = ts.astimezone(_LOCAL)
    return (local - timedelta(hours=SERVICE_DAY_START_HOUR)).date()


def _partition_hour(path: str) -> datetime | None:
    """UTC start of the date=/hour= partition a bronze file sits in."""
    parts = Path(path).parts
    try:
        d = next(p for p in parts if p.startswith("date="))[5:]
        h = next(p for p in parts if p.startswith("hour="))[5:]
        return datetime.fromisoformat(f"{d}T{h}:00:00+00:00")
    except (StopIteration, ValueError):
        return None


def service_dates_in(root: Path, stream: str = "vehicles") -> list[date]:
    """Every service date that has at least one bronze hour."""
    files, _ = find_files(root, stream)
    hours = {h for h in map(_partition_hour, files) if h is not None}
    # An hour partition starts and ends inside one service day, because
    # the day boundary (04:00 local) always falls on a whole UTC hour.
    return sorted({service_date_of(h) for h in hours})


def hour_range(root: Path, stream: str = "vehicles") -> tuple[datetime, datetime] | None:
    """UTC starts of the oldest and newest hour partitions with a bronze file."""
    files, _ = find_files(root, stream)
    hours = [h for h in map(_partition_hour, files) if h is not None]
    return (min(hours), max(hours)) if hours else None


# ---------------------------------------------------------------- reading

@dataclass
class ReadStats:
    """What the reader saw and what it set aside, for the quality output."""

    files: int = 0
    skipped_open_files: int = 0
    lines: int = 0
    malformed: int = 0
    parse_errors: int = 0
    duplicates: int = 0
    seq_backwards: int = 0
    seq_gaps: int = 0
    seq_missing: int = 0
    outside_window: int = 0
    events: int = 0

    def as_dict(self) -> dict:
        return asdict(self)


def _open(path: str):
    if path.endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8")
    return open(path, encoding="utf-8")


def _envelope(line: str) -> tuple[dict, datetime] | None:
    """Parse one bronze line; None if it is not a usable envelope."""
    try:
        rec = json.loads(line)
        received_at = datetime.fromisoformat(rec["received_at"])
    except (ValueError, TypeError, KeyError):
        return None
    if (not isinstance(rec, dict) or received_at.tzinfo is None
            or not isinstance(rec.get("conn"), str) or not isinstance(rec.get("seq"), int)
            or not isinstance(rec.get("event"), str)):
        return None
    return rec, received_at.astimezone(timezone.utc)


def read_events(root: Path, start: datetime, end: datetime, stream: str = "vehicles",
                stats: ReadStats | None = None) -> Iterator[tuple[dict, datetime]]:
    """Rule 1: yield (record, received_at in UTC) for events with received_at
    in [start, end), hour files in path order and lines in file order, which
    is the order the collector wrote them.

    Counted and set aside: malformed lines, parse_error payloads, lines whose
    (conn, seq) was already read, lines outside the window. Counted but kept,
    because file order is still the best order there is: seq going backwards
    inside a connection, and gaps in seq (lines the collector never got)."""
    stats = stats if stats is not None else ReadStats()
    files, skipped = find_files(root, stream)
    stats.skipped_open_files += sum(
        1 for f in skipped if (h := _partition_hour(f)) is not None and start <= h < end)
    seen: set[tuple[str, int]] = set()
    last_seq: dict[str, int] = {}
    for path in files:
        hour = _partition_hour(path)
        if hour is None or not (start <= hour < end):
            continue
        stats.files += 1
        with _open(path) as fh:
            for line in fh:
                if not line.strip():
                    continue
                stats.lines += 1
                parsed = _envelope(line)
                if parsed is None:
                    stats.malformed += 1
                    continue
                rec, received_at = parsed
                key = (rec["conn"], rec["seq"])
                if key in seen:
                    stats.duplicates += 1
                    continue
                seen.add(key)
                if not (start <= received_at < end):
                    stats.outside_window += 1
                    continue
                prev = last_seq.get(rec["conn"])
                if prev is not None:
                    if rec["seq"] < prev:
                        stats.seq_backwards += 1
                    elif rec["seq"] > prev + 1:
                        stats.seq_gaps += 1
                        stats.seq_missing += rec["seq"] - prev - 1
                last_seq[rec["conn"]] = max(rec["seq"], prev if prev is not None else rec["seq"])
                if rec.get("parse_error"):
                    stats.parse_errors += 1
                    continue
                stats.events += 1
                yield rec, received_at
