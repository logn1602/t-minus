"""GTFS static snapshots: fetch and keep them, and pick one for a service date.

    python -m processing.gtfs_snapshots fetch [--url URL] [--root DIR] [--build]

Standard library only, and nothing else from this repo is imported, so this
runs on the collector VM (Python 3.10+) where pyarrow is not installed.
--build also builds the reference tables for a new snapshot: that imports
processing.gtfs_tables, which needs pyarrow, so it is for the Mac.

A snapshot is a directory <root>/<fetch date UTC>_<feed_version slug>/ with
the zip exactly as downloaded and snapshot.json (url, fetch time, HTTP
headers, size, sha256, the feed_info row). Nothing writes into a snapshot
directory once it exists. Which snapshot a service date uses is
docs/decisions/0002-gtfs-snapshot-per-service-date.md (snapshot_for).

One fetch prints one line. Exit status 0: a new snapshot, not modified (304),
or the same bytes as a snapshot already kept. 1: anything else, with the
reason on stderr, and nothing is kept.
"""

from __future__ import annotations

import argparse
import csv
import fcntl
import hashlib
import http.client
import io
import json
import os
import re
import shutil
import sys
import zipfile
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Iterable
from urllib.error import HTTPError
from urllib.request import Request, urlopen

FEED_URL = "https://cdn.mbta.com/MBTA_GTFS.zip"
DEFAULT_ROOT = Path("data/reference/gtfs")
ZIP_NAME = "MBTA_GTFS.zip"
META_NAME = "snapshot.json"
TIMEOUT_S = 120
_CHUNK = 1 << 20


class FetchError(Exception):
    """A fetch that kept nothing."""


@dataclass(frozen=True)
class Snapshot:
    id: str
    path: Path
    url: str
    fetched_at: datetime
    last_modified: str | None
    sha256: str
    feed_version: str
    feed_start_date: date
    feed_end_date: date

    @property
    def zip_path(self) -> Path:
        return self.path / ZIP_NAME


@dataclass(frozen=True)
class FetchResult:
    status: str                  # "new", "not_modified" or "same_bytes"
    snapshot: Snapshot | None    # the new one, the one with the same bytes, or the latest
    message: str


def slug(feed_version: str) -> str:
    """feed_version as a directory name: lowercase, other characters as '-'."""
    return re.sub(r"[^a-z0-9]+", "-", feed_version.lower()).strip("-")


def _gtfs_date(value: str) -> date:
    return datetime.strptime(value, "%Y%m%d").date()


def read_feed_info(zip_path: Path) -> dict[str, str]:
    """The single feed_info.txt row, checked for what snapshots rely on."""
    try:
        with zipfile.ZipFile(zip_path) as z, z.open("feed_info.txt") as f:
            rows = list(csv.DictReader(io.TextIOWrapper(f, "utf-8-sig")))
    except zipfile.BadZipFile as e:
        raise FetchError(f"not a zip file: {e}") from e
    except KeyError as e:
        raise FetchError("feed_info.txt is missing") from e
    if len(rows) != 1:
        raise FetchError(f"feed_info.txt has {len(rows)} rows, expected 1")
    row = rows[0]
    for field in ("feed_version", "feed_start_date", "feed_end_date"):
        if not (row.get(field) or "").strip():
            raise FetchError(f"feed_info.txt has no {field}")
    try:
        start, end = _gtfs_date(row["feed_start_date"]), _gtfs_date(row["feed_end_date"])
    except ValueError as e:
        raise FetchError(f"feed_info.txt has a bad date: {e}") from e
    if not slug(row["feed_version"]):
        raise FetchError(f"feed_version {row['feed_version']!r} gives an empty name")
    if end < start:
        raise FetchError(f"feed_end_date {end} is before feed_start_date {start}")
    return row


def load_snapshot(path: Path) -> Snapshot:
    meta = json.loads((path / META_NAME).read_text(encoding="utf-8"))
    info = meta["feed_info"]
    return Snapshot(
        id=path.name, path=path, url=meta["url"],
        fetched_at=datetime.fromisoformat(meta["fetched_at"]),
        last_modified=meta.get("last_modified"), sha256=meta["sha256"],
        feed_version=info["feed_version"],
        feed_start_date=_gtfs_date(info["feed_start_date"]),
        feed_end_date=_gtfs_date(info["feed_end_date"]),
    )


def list_snapshots(root: Path = DEFAULT_ROOT) -> list[Snapshot]:
    """Every kept snapshot under root, by id. Directories starting with '.'
    (downloads in progress) and ones without snapshot.json are not snapshots."""
    root = Path(root)
    if not root.is_dir():
        return []
    return [load_snapshot(p) for p in sorted(root.iterdir())
            if p.is_dir() and not p.name.startswith(".") and (p / META_NAME).is_file()]


def snapshot_for(service_date: date, snapshots: Iterable[Snapshot]) -> Snapshot | None:
    """ADR 0002: the snapshot whose feed covers the service date
    (feed_start_date <= D <= feed_end_date) with the latest feed_start_date;
    ties go to the later fetch, then the id. None when no snapshot covers D."""
    covering = [s for s in snapshots if s.feed_start_date <= service_date <= s.feed_end_date]
    return max(covering, key=lambda s: (s.feed_start_date, s.fetched_at, s.id), default=None)


def _download(resp, dest: Path) -> tuple[int, str]:
    """Stream a response body to dest. Returns (size, sha256)."""
    digest, size = hashlib.sha256(), 0
    with open(dest, "wb") as f:
        while chunk := resp.read(_CHUNK):
            f.write(chunk)
            digest.update(chunk)
            size += len(chunk)
    expected = resp.headers.get("Content-Length")
    if expected is not None and expected.isdigit() and int(expected) != size:
        raise FetchError(f"download cut short: {size} of {expected} bytes")
    return size, digest.hexdigest()


def fetch(root: Path = DEFAULT_ROOT, url: str = FEED_URL, *, opener=urlopen,
          now: datetime | None = None) -> FetchResult:
    """Fetch the feed at url and keep it as a new snapshot unless it is not
    modified since the latest snapshot from the same url, or has the same
    bytes as any snapshot. Raises FetchError, keeping nothing, on any failure."""
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    with open(root / ".lock", "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as e:
            raise FetchError(f"another fetch is running in {root}") from e
        # Holding the lock, any download directory left here is from a run
        # that was interrupted.
        for old in root.glob(".incoming-*"):
            shutil.rmtree(old)
        return _fetch_locked(root, url, opener, now)


def _fetch_locked(root: Path, url: str, opener, now: datetime | None) -> FetchResult:
    snapshots = list_snapshots(root)
    same_url = [s for s in snapshots if s.url == url]
    latest = max(same_url, key=lambda s: (s.fetched_at, s.id), default=None)
    headers = {"User-Agent": "t-minus-gtfs-fetch"}
    if latest is not None and latest.last_modified:
        headers["If-Modified-Since"] = latest.last_modified

    tmp = root / f".incoming-{os.getpid()}"
    tmp.mkdir()
    try:
        try:
            resp = opener(Request(url, headers=headers), timeout=TIMEOUT_S)
        except HTTPError as e:
            if e.code == 304 and latest is not None:
                return FetchResult("not_modified", latest,
                                   f"not modified since {latest.last_modified}, latest is {latest.id}")
            raise FetchError(f"HTTP {e.code} from {url}") from e
        try:
            with resp:
                size, sha = _download(resp, tmp / ZIP_NAME)
                last_modified = resp.headers.get("Last-Modified")
                etag = resp.headers.get("ETag")
        except (OSError, http.client.HTTPException) as e:
            raise FetchError(f"download failed: {e}") from e

        for s in snapshots:
            if s.sha256 == sha:
                return FetchResult("same_bytes", s, f"same bytes as {s.id}, nothing kept")
        info = read_feed_info(tmp / ZIP_NAME)

        fetched_at = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        sid = f"{fetched_at.date().isoformat()}_{slug(info['feed_version'])}"
        final = root / sid
        if final.exists():
            raise FetchError(f"{sid} already exists with different bytes; not overwriting it")
        meta = {
            "url": url, "fetched_at": fetched_at.isoformat(timespec="seconds"),
            "last_modified": last_modified, "etag": etag,
            "size": size, "sha256": sha, "feed_info": info,
        }
        (tmp / META_NAME).write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n",
                                     encoding="utf-8")
        os.rename(tmp, final)
        snap = load_snapshot(final)
        return FetchResult("new", snap,
                           f"new snapshot {sid}: {size / 1e6:.1f} MB, "
                           f"feed {snap.feed_start_date} to {snap.feed_end_date}")
    except (OSError, http.client.HTTPException) as e:
        raise FetchError(f"{type(e).__name__}: {e}") from e
    finally:
        if tmp.exists():
            shutil.rmtree(tmp)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Keep dated snapshots of the MBTA GTFS static feed.")
    sub = parser.add_subparsers(dest="command", required=True)
    f = sub.add_parser("fetch", help="fetch the feed and keep it if it changed")
    f.add_argument("--url", default=FEED_URL, help="feed zip (an archive_url works too)")
    f.add_argument("--root", type=Path, default=DEFAULT_ROOT, help="snapshot root")
    f.add_argument("--build", action="store_true",
                   help="also build the reference tables for a new snapshot (needs pyarrow)")
    f.add_argument("--out", type=Path, default=Path("data/reference"),
                   help="where --build writes the tables")
    args = parser.parse_args(argv)

    try:
        result = fetch(args.root, args.url)
    except FetchError as e:
        print(f"gtfs fetch failed: {e}", file=sys.stderr)
        return 1
    print(result.message)
    if args.build and result.status == "new":
        from processing import gtfs_tables     # pyarrow, so only when asked
        print(gtfs_tables.summary(gtfs_tables.build_tables(result.snapshot.path, args.out)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
