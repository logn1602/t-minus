"""Finding and reading bronze files.

Bronze lives at <root>/stream=<name>/date=YYYY-MM-DD/hour=HH/part-*.jsonl,
with closed hours gzipped (.jsonl.gz). Partitions are UTC.
"""

from __future__ import annotations

from pathlib import Path

LOCAL_TZ = "America/New_York"
# Trains run past midnight, so 01:30 belongs to the previous service day.
# 03:00 local is after the last trains and before the first ones.
SERVICE_DAY_START_HOUR = 3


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
