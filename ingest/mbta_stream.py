"""Collect raw MBTA V3 streaming events into hourly bronze files.

Every server-sent event is stored as one JSON line with a small envelope
(receive time, connection id, sequence number), so nothing from the feed
is lost and the raw history can be replayed later.

Files land at:
    <out>/stream=<name>/date=YYYY-MM-DD/hour=HH/part-<start>-<pid>.jsonl
Partitions use UTC. A file is gzipped once its hour closes.

Things to know about the feed:
  * "reset" carries the full current state as a list. It is always the
    first event on a connection, but the server can send it again at any
    time, so downstream code must treat it as "replace everything".
  * "add" and "update" carry one resource. "remove" carries only an id.

Run one process per stream:
    python -m ingest.mbta_stream --stream vehicles
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import os
import random
import shutil
import signal
import threading
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterable, Iterator

import requests

API_BASE = "https://api-v3.mbta.com"
SUBWAY_ROUTES = "Red,Orange,Blue,Green-B,Green-C,Green-D,Green-E,Mattapan"
STREAMS = {"vehicles": "/vehicles", "alerts": "/alerts"}

CONNECT_TIMEOUT_S = 10
# The feed can go quiet overnight. If nothing arrives for this long we
# reconnect, which also gets us a fresh reset snapshot.
READ_TIMEOUT_S = 90
MAX_BACKOFF_S = 60
STATS_EVERY_S = 60
# Small fixed reads keep latency low whether or not the server uses
# chunked transfer encoding.
READ_CHUNK_BYTES = 1024

log = logging.getLogger("mbta_stream")


# ---------------------------------------------------------------- parsing

def iter_lines(chunks: Iterable[bytes]) -> Iterator[str]:
    """Turn raw byte chunks into text lines. Handles lines split across
    chunks and both \\n and \\r\\n endings."""
    buf = bytearray()
    for chunk in chunks:
        if not chunk:
            continue
        buf.extend(chunk)
        start = 0
        while True:
            end = buf.find(b"\n", start)
            if end == -1:
                break
            yield buf[start:end].rstrip(b"\r").decode("utf-8", errors="replace")
            start = end + 1
        del buf[:start]
    if buf:
        yield buf.rstrip(b"\r").decode("utf-8", errors="replace")


def parse_sse(lines: Iterable[str]) -> Iterator[tuple[str, str]]:
    """Yield (event, data) pairs from server-sent event lines.

    Covers the parts of the SSE spec this feed uses: comment lines,
    multi-line data, and "message" as the default event name. An event
    cut off before its closing blank line is dropped, as the spec says.
    """
    event = ""
    data: list[str] = []
    for line in lines:
        if not line:
            if data:
                yield event or "message", "\n".join(data)
            event, data = "", []
        elif line.startswith(":"):
            pass  # comment or keepalive
        else:
            field, sep, value = line.partition(":")
            if sep and value.startswith(" "):
                value = value[1:]
            if field == "event":
                event = value
            elif field == "data":
                data.append(value)
            # "id" and "retry" are not used by this API


def make_record(stream: str, conn: str, seq: int, event: str, data: str,
                received_at: datetime) -> dict:
    """Wrap one event in the bronze envelope. Payloads that are not valid
    JSON are kept as raw text and flagged instead of being dropped."""
    record = {
        "received_at": received_at.isoformat(),
        "stream": stream,
        "conn": conn,
        "seq": seq,
        "event": event,
    }
    try:
        record["data"] = json.loads(data)
    except json.JSONDecodeError:
        record["data_raw"] = data
        record["parse_error"] = True
    return record


# ---------------------------------------------------------------- storage

class BronzeWriter:
    """Appends records to hourly JSON Lines files for one stream."""

    def __init__(self, root: Path, stream: str):
        self.base = Path(root) / f"stream={stream}"
        self.base.mkdir(parents=True, exist_ok=True)
        self._fh = None
        self._path: Path | None = None
        self._hour: str | None = None
        self._threads: list[threading.Thread] = []
        self._sweep_leftovers()

    def write(self, record: dict, now: datetime) -> None:
        hour = now.strftime("%Y-%m-%dT%H")
        if hour != self._hour:
            self._open(now, hour)
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        self._fh.write(line + "\n")

    def close(self, timeout: float = 8.0) -> None:
        """Close the current file and wait briefly for pending compression.
        The open file stays as .jsonl and gets compressed on the next start."""
        if self._fh:
            self._fh.close()
            self._fh = None
        deadline = time.monotonic() + timeout
        for t in self._threads:
            t.join(max(0.0, deadline - time.monotonic()))

    def _open(self, now: datetime, hour: str) -> None:
        if self._fh:
            self._fh.close()
            self._compress_later([self._path])
        part_dir = self.base / f"date={now:%Y-%m-%d}" / f"hour={now:%H}"
        part_dir.mkdir(parents=True, exist_ok=True)
        self._path = part_dir / f"part-{now:%Y%m%dT%H%M%S}-{os.getpid()}.jsonl"
        # Line buffered, so each event is on disk as soon as it is written.
        self._fh = open(self._path, "a", encoding="utf-8", buffering=1)
        self._hour = hour
        log.info("writing %s", self._path)

    def _sweep_leftovers(self) -> None:
        # Runs before any file is opened, so everything found here belongs
        # to an earlier run: finish compressing it and drop partial outputs.
        for tmp in self.base.rglob("*.gz.tmp"):
            tmp.unlink()
        leftovers = sorted(self.base.rglob("*.jsonl"))
        if leftovers:
            log.info("compressing %d leftover file(s) from a previous run", len(leftovers))
            self._compress_later(leftovers)

    def _compress_later(self, paths: list[Path]) -> None:
        t = threading.Thread(target=_compress_all, args=(paths,), daemon=True)
        t.start()
        self._threads = [x for x in self._threads if x.is_alive()] + [t]


def _compress_all(paths: list[Path]) -> None:
    for path in paths:
        try:
            gzip_file(path)
        except OSError:
            log.exception("could not compress %s", path)


def gzip_file(path: Path) -> Path:
    """Gzip path to path.gz through a temp file, then delete the original.
    A crash midway leaves the original in place for the next sweep."""
    final = path.with_name(path.name + ".gz")
    tmp = path.with_name(path.name + ".gz.tmp")
    with open(path, "rb") as src, gzip.open(tmp, "wb") as dst:
        shutil.copyfileobj(src, dst)
    os.replace(tmp, final)
    path.unlink()
    return final


# ---------------------------------------------------------------- network

class Collector:
    """Holds one streaming connection open and reconnects when it drops."""

    def __init__(self, stream: str, api_key: str, routes: str, writer: BronzeWriter,
                 session: requests.Session | None = None,
                 sleep: Callable[[float], None] = time.sleep):
        self.stream = stream
        self.url = API_BASE + STREAMS[stream]
        self.params = {"filter[route]": routes}
        self.writer = writer
        self.sleep = sleep
        self.session = session or requests.Session()
        self.session.headers.update({
            "Accept": "text/event-stream",
            # A compressed event stream can stall in the decoder, so ask for plain bytes.
            "Accept-Encoding": "identity",
            "X-API-Key": api_key,
        })
        self._stats: Counter[str] = Counter()
        self._stats_since = time.monotonic()

    def run(self) -> int:
        backoff = 1.0
        while True:
            conn = uuid.uuid4().hex[:8]
            try:
                with self.session.get(self.url, params=self.params, stream=True,
                                      timeout=(CONNECT_TIMEOUT_S, READ_TIMEOUT_S)) as resp:
                    code = resp.status_code
                    if 400 <= code < 500 and code not in (408, 429):
                        # Bad key, bad route id, bad path: retrying will not help.
                        log.error("request rejected (HTTP %s), check MBTA_API_KEY and routes", code)
                        return 2
                    resp.raise_for_status()
                    log.info("connected stream=%s conn=%s", self.stream, conn)
                    events = parse_sse(iter_lines(resp.iter_content(chunk_size=READ_CHUNK_BYTES)))
                    for seq, (event, data) in enumerate(events):
                        now = datetime.now(timezone.utc)
                        self.writer.write(make_record(self.stream, conn, seq, event, data, now), now)
                        self._tick(event)
                        backoff = 1.0
                log.warning("server closed the stream conn=%s", conn)
            except requests.RequestException as exc:
                log.warning("connection problem conn=%s: %s", conn, exc)
            delay = backoff + random.uniform(0, backoff / 2)
            log.info("reconnecting in %.1fs", delay)
            self.sleep(delay)
            backoff = min(backoff * 2, MAX_BACKOFF_S)

    def _tick(self, event: str) -> None:
        self._stats[event] += 1
        elapsed = time.monotonic() - self._stats_since
        if elapsed >= STATS_EVERY_S:
            log.info("stream=%s %d events in %ds %s", self.stream,
                     sum(self._stats.values()), elapsed, dict(self._stats))
            self._stats.clear()
            self._stats_since = time.monotonic()


# ---------------------------------------------------------------- entry point

def _stop(signum, frame):
    raise SystemExit(0)


def main(argv: list[str] | None = None) -> int:
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass

    parser = argparse.ArgumentParser(description="Collect raw MBTA V3 streaming events.")
    parser.add_argument("--stream", required=True, choices=sorted(STREAMS))
    parser.add_argument("--out", default=os.getenv("BRONZE_DIR", "data/bronze/mbta"),
                        help="root folder for bronze files")
    parser.add_argument("--routes", default=os.getenv("MBTA_ROUTES", SUBWAY_ROUTES),
                        help="comma-separated MBTA route ids")
    args = parser.parse_args(argv)

    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper(),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")

    api_key = os.getenv("MBTA_API_KEY", "").strip()
    if not api_key:
        log.error("MBTA_API_KEY is not set (put it in .env)")
        return 2

    signal.signal(signal.SIGTERM, _stop)  # docker stop sends SIGTERM
    writer = BronzeWriter(Path(args.out), args.stream)
    try:
        return Collector(args.stream, api_key, args.routes, writer).run()
    except (KeyboardInterrupt, SystemExit):
        log.info("shutting down")
        return 0
    finally:
        writer.close()


if __name__ == "__main__":
    raise SystemExit(main())
