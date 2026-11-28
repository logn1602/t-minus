import gzip
import json
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import requests

from ingest.mbta_stream import BronzeWriter, Collector, iter_lines, make_record, parse_sse


def utc(*parts):
    return datetime(*parts, tzinfo=timezone.utc)


def read_records(root):
    """Read every record under root, from open and compressed files alike."""
    records = []
    for path in sorted(Path(root).rglob("*.jsonl*")):
        opener = gzip.open if path.suffix == ".gz" else open
        with opener(path, "rt", encoding="utf-8") as fh:
            records += [json.loads(line) for line in fh]
    return records


# ---------------------------------------------------------------- parsing

def test_iter_lines_joins_split_chunks_and_strips_crlf():
    chunks = [b"event: up", b'date\r\ndata: {"id"', b':"1"}\n', b"\n"]
    assert list(iter_lines(chunks)) == ["event: update", 'data: {"id":"1"}', ""]


def test_parse_sse_reads_the_four_mbta_event_types():
    lines = [
        "event: reset", 'data: [{"id":"1","type":"vehicle"}]', "",
        "event: add", 'data: {"id":"2","type":"vehicle"}', "",
        "event: update", 'data: {"id":"2","type":"vehicle"}', "",
        "event: remove", 'data: {"id":"1","type":"vehicle"}', "",
    ]
    assert [event for event, _ in parse_sse(lines)] == ["reset", "add", "update", "remove"]


def test_parse_sse_skips_comments_and_joins_multiline_data():
    lines = [": keepalive", "data: first", "data: second", ""]
    assert list(parse_sse(lines)) == [("message", "first\nsecond")]


def test_parse_sse_drops_event_without_closing_blank_line():
    assert list(parse_sse(["event: update", 'data: {"id":"1"}'])) == []


def test_make_record_keeps_bad_json_as_raw_text():
    rec = make_record("vehicles", "abc", 0, "update", "{not json", utc(2026, 11, 27, 13))
    assert rec["parse_error"] is True
    assert rec["data_raw"] == "{not json"
    assert "data" not in rec


# ---------------------------------------------------------------- storage

def test_writer_rotates_hourly_and_compresses_closed_hours():
    with tempfile.TemporaryDirectory() as tmp:
        writer = BronzeWriter(Path(tmp), "vehicles")
        writer.write({"n": 1}, utc(2026, 11, 27, 13, 59))
        writer.write({"n": 2}, utc(2026, 11, 27, 14, 1))
        writer.close()

        day = Path(tmp) / "stream=vehicles" / "date=2026-11-27"
        closed = list((day / "hour=13").glob("*.jsonl.gz"))
        current = list((day / "hour=14").glob("*.jsonl"))
        assert len(closed) == 1 and len(current) == 1
        with gzip.open(closed[0], "rt") as fh:
            assert [json.loads(line) for line in fh] == [{"n": 1}]


def test_writer_compresses_leftovers_and_removes_partial_gzips_on_start():
    with tempfile.TemporaryDirectory() as tmp:
        part = Path(tmp) / "stream=alerts" / "date=2026-11-27" / "hour=09"
        part.mkdir(parents=True)
        (part / "part-old.jsonl").write_text('{"n":1}\n')
        (part / "part-old.jsonl.gz.tmp").write_bytes(b"half written")

        BronzeWriter(Path(tmp), "alerts").close()

        assert sorted(p.name for p in part.iterdir()) == ["part-old.jsonl.gz"]


# ---------------------------------------------------------------- network

class FakeResponse:
    def __init__(self, status, chunks=()):
        self.status_code = status
        self._chunks = chunks

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")

    def iter_content(self, chunk_size=None):
        yield from self._chunks


class FakeSession:
    """Hands out canned responses in order. An exception in the list is raised."""

    def __init__(self, responses):
        self.headers = {}
        self.calls = 0
        self._responses = list(responses)

    def get(self, url, **kwargs):
        self.calls += 1
        item = self._responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


def run_until_interrupted(collector):
    try:
        return collector.run()
    except KeyboardInterrupt:
        return None


def test_collector_writes_events_and_backs_off_between_reconnects():
    stream = (b'event: reset\ndata: [{"id":"1","type":"vehicle"}]\n\n'
              b'event: update\ndata: {"id":"1","type":"vehicle"}\n\n')
    session = FakeSession([
        FakeResponse(200, [stream]),
        requests.ConnectionError("dropped"),
        KeyboardInterrupt(),  # stands in for Ctrl+C to end the run
    ])
    sleeps = []
    with tempfile.TemporaryDirectory() as tmp:
        writer = BronzeWriter(Path(tmp), "vehicles")
        run_until_interrupted(Collector("vehicles", "key", "Red", writer,
                                        session=session, sleep=sleeps.append))
        writer.close()
        records = read_records(tmp)

    assert [r["event"] for r in records] == ["reset", "update"]
    assert [r["seq"] for r in records] == [0, 1]
    assert len({r["conn"] for r in records}) == 1
    assert session.headers["X-API-Key"] == "key"
    # One wait after the server closed the stream, a longer one after the drop.
    assert len(sleeps) == 2
    assert 1 <= sleeps[0] <= 1.5 and 2 <= sleeps[1] <= 3


def test_collector_retries_when_rate_limited():
    session = FakeSession([FakeResponse(429), KeyboardInterrupt()])
    with tempfile.TemporaryDirectory() as tmp:
        writer = BronzeWriter(Path(tmp), "vehicles")
        run_until_interrupted(Collector("vehicles", "key", "Red", writer,
                                        session=session, sleep=lambda s: None))
        writer.close()
    assert session.calls == 2


def test_collector_gives_up_when_the_key_is_rejected():
    session = FakeSession([FakeResponse(403)])
    with tempfile.TemporaryDirectory() as tmp:
        writer = BronzeWriter(Path(tmp), "vehicles")
        code = Collector("vehicles", "bad", "Red", writer,
                         session=session, sleep=lambda s: None).run()
        writer.close()
    assert code == 2 and session.calls == 1
