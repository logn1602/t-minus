import email.message
import fcntl
import hashlib
import io
import json
import subprocess
import sys
import textwrap
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError

import pytest

from processing.gtfs_snapshots import (
    FetchError, Snapshot, fetch, list_snapshots, main, slug, snapshot_for,
)
from tests.gtfs_fixtures import VERSION, write_gtfs

REPO = Path(__file__).resolve().parents[1]
DAY1 = datetime(2026, 12, 3, 22, 0, tzinfo=timezone.utc)
DAY2 = datetime(2026, 12, 4, 22, 0, tzinfo=timezone.utc)
SID = "2026-12-03_winter-2027-2026-12-03t14-41-27-00-00-version-d"
LAST_MODIFIED = "Thu, 03 Dec 2026 21:01:12 GMT"


class FakeResponse:
    def __init__(self, body, headers):
        self._body = io.BytesIO(body)
        self.headers = email.message.Message()
        for k, v in headers.items():
            self.headers[k] = v

    def read(self, n=-1):
        return self._body.read(n)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeOpener:
    """Answers requests in turn and records them."""

    def __init__(self, *answers):
        self.answers, self.requests = list(answers), []

    def __call__(self, request, timeout=None):
        self.requests.append(request)
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def ok(body, **headers):
    return FakeResponse(body, {"Content-Length": str(len(body)), **headers})


def http_error(code):
    return HTTPError("https://example.test/feed.zip", code, "", email.message.Message(), None)


def tree(root):
    """Every file under root with its bytes, except the lock file."""
    return {str(p.relative_to(root)): p.read_bytes()
            for p in sorted(Path(root).rglob("*")) if p.is_file() and p.name != ".lock"}


def test_slug():
    assert slug(VERSION) == "winter-2027-2026-12-03t14-41-27-00-00-version-d"
    assert slug("  Fall 2026 / v2 ") == "fall-2026-v2"


def test_fetch_keeps_the_zip_as_downloaded_and_its_metadata(tmp_path):
    src = write_gtfs(tmp_path / "src" / "feed.zip")
    root = tmp_path / "gtfs"
    result = fetch(root, src.as_uri(), now=DAY1)

    assert result.status == "new"
    assert [s.id for s in list_snapshots(root)] == [SID]
    snap = root / SID
    assert (snap / "MBTA_GTFS.zip").read_bytes() == src.read_bytes()
    meta = json.loads((snap / "snapshot.json").read_text())
    assert meta["url"] == src.as_uri()
    assert meta["fetched_at"] == "2026-12-03T22:00:00+00:00"
    assert meta["sha256"] == hashlib.sha256(src.read_bytes()).hexdigest()
    assert meta["size"] == src.stat().st_size
    assert meta["last_modified"]                       # file:// sends one too
    assert meta["feed_info"]["feed_version"] == VERSION
    assert result.snapshot.feed_start_date == date(2026, 11, 26)
    assert result.snapshot.feed_end_date == date(2027, 4, 3)
    assert sorted(p.name for p in root.iterdir()) == [".lock", SID]


def test_same_bytes_again_keeps_nothing(tmp_path):
    src = write_gtfs(tmp_path / "src" / "feed.zip")
    root = tmp_path / "gtfs"
    fetch(root, src.as_uri(), now=DAY1)
    before = tree(root)

    result = fetch(root, src.as_uri(), now=DAY2)

    assert result.status == "same_bytes"
    assert result.snapshot.id == SID
    assert tree(root) == before


def test_not_modified_asks_with_the_last_modified_of_the_latest_snapshot(tmp_path):
    body = write_gtfs(tmp_path / "src" / "feed.zip").read_bytes()
    root = tmp_path / "gtfs"
    opener = FakeOpener(ok(body, **{"Last-Modified": LAST_MODIFIED}), http_error(304))
    url = "https://example.test/feed.zip"
    fetch(root, url, opener=opener, now=DAY1)
    before = tree(root)

    result = fetch(root, url, opener=opener, now=DAY2)

    assert result.status == "not_modified"
    assert opener.requests[0].get_header("If-modified-since") is None
    assert opener.requests[1].get_header("If-modified-since") == LAST_MODIFIED
    assert tree(root) == before


def test_if_modified_since_only_comes_from_a_snapshot_of_the_same_url(tmp_path):
    body = write_gtfs(tmp_path / "src" / "feed.zip").read_bytes()
    root = tmp_path / "gtfs"
    opener = FakeOpener(ok(body, **{"Last-Modified": LAST_MODIFIED}), ok(body))
    fetch(root, "https://example.test/a.zip", opener=opener, now=DAY1)
    fetch(root, "https://example.test/b.zip", opener=opener, now=DAY2)
    assert opener.requests[1].get_header("If-modified-since") is None


def test_a_new_version_is_a_second_snapshot_and_the_first_is_untouched(tmp_path):
    root = tmp_path / "gtfs"
    v1 = write_gtfs(tmp_path / "src" / "v1.zip")
    fetch(root, v1.as_uri(), now=DAY1)
    first = tree(root / SID)

    v2 = write_gtfs(tmp_path / "src" / "v2.zip", version="Winter 2027, 2026-12-04T10:00:00+00:00, version A",
                    start="20261127")
    result = fetch(root, v2.as_uri(), now=DAY2)

    assert result.status == "new"
    assert [s.id for s in list_snapshots(root)] == [
        SID, "2026-12-04_winter-2027-2026-12-04t10-00-00-00-00-version-a"]
    assert tree(root / SID) == first


def test_same_version_on_the_same_day_with_other_bytes_is_refused(tmp_path):
    root = tmp_path / "gtfs"
    fetch(root, write_gtfs(tmp_path / "src" / "a.zip").as_uri(), now=DAY1)
    before = tree(root)
    other = write_gtfs(tmp_path / "src" / "b.zip", agency="agency_id,agency_name\n1,MBTA\n")

    with pytest.raises(FetchError, match="already exists"):
        fetch(root, other.as_uri(), now=DAY1)
    assert tree(root) == before
    assert not list(root.glob(".incoming-*"))


def not_a_zip(d):
    (d / "x.zip").write_text("not a zip")
    return d / "x.zip"


@pytest.mark.parametrize("make, reason", [
    (not_a_zip, "not a zip"),
    (lambda d: write_gtfs(d / "x.zip", feed_info=None), "feed_info.txt is missing"),
    (lambda d: write_gtfs(d / "x.zip", feed_info="feed_publisher_name,feed_start_date,feed_end_date\n"
                                                 "MBTA,20261126,20270403\n"), "no feed_version"),
    (lambda d: write_gtfs(d / "x.zip", start="2026-11-26"), "bad date"),
    (lambda d: d / "missing.zip", "FileNotFoundError|URLError"),
])
def test_a_bad_download_keeps_nothing(tmp_path, make, reason):
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    root = tmp_path / "gtfs"
    with pytest.raises(FetchError, match=reason):
        fetch(root, make(src_dir).as_uri(), now=DAY1)
    assert list_snapshots(root) == []
    assert not list(root.glob(".incoming-*"))


@pytest.mark.parametrize("answer, reason", [
    (ok(b"PK\x03\x04 short", **{"Content-Length": "999999"}), "cut short"),
    (http_error(500), "HTTP 500"),
    (http_error(304), "HTTP 304"),                  # 304 with nothing kept to compare
    (URLError("no route to host"), "no route to host"),
])
def test_a_failed_request_keeps_nothing(tmp_path, answer, reason):
    root = tmp_path / "gtfs"
    with pytest.raises(FetchError, match=reason):
        fetch(root, "https://example.test/feed.zip", opener=FakeOpener(answer), now=DAY1)
    assert list_snapshots(root) == []
    assert not list(root.glob(".incoming-*"))


def test_a_leftover_download_dir_is_removed(tmp_path):
    root = tmp_path / "gtfs"
    (root / ".incoming-999").mkdir(parents=True)
    (root / ".incoming-999" / "MBTA_GTFS.zip").write_bytes(b"half")
    fetch(root, write_gtfs(tmp_path / "src" / "a.zip").as_uri(), now=DAY1)
    assert not (root / ".incoming-999").exists()


def test_a_second_fetch_while_one_runs_is_refused(tmp_path):
    root = tmp_path / "gtfs"
    root.mkdir()
    src = write_gtfs(tmp_path / "src" / "a.zip")
    with open(root / ".lock", "w") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(FetchError, match="another fetch"):
            fetch(root, src.as_uri(), now=DAY1)
    assert fetch(root, src.as_uri(), now=DAY1).status == "new"


def test_list_snapshots_skips_downloads_and_unfinished_dirs(tmp_path):
    root = tmp_path / "gtfs"
    fetch(root, write_gtfs(tmp_path / "src" / "a.zip").as_uri(), now=DAY1)
    (root / ".incoming-1").mkdir()
    (root / "2026-12-05_no-metadata").mkdir()
    assert [s.id for s in list_snapshots(root)] == [SID]
    assert list_snapshots(tmp_path / "nothing-here") == []


def snap(sid, start, end, fetched):
    return Snapshot(id=sid, path=Path(sid), url="u", fetched_at=fetched, last_modified=None,
                    sha256=sid, feed_version=sid, feed_start_date=start, feed_end_date=end)


def test_snapshot_for_picks_the_latest_feed_start_that_covers_the_date():
    utc = timezone.utc
    old = snap("old", date(2026, 11, 20), date(2027, 3, 1), datetime(2026, 11, 27, tzinfo=utc))
    a = snap("a", date(2026, 11, 26), date(2027, 4, 3), datetime(2026, 12, 3, tzinfo=utc))
    b = snap("b", date(2026, 11, 26), date(2027, 4, 3), datetime(2026, 12, 4, tzinfo=utc))
    short = snap("short", date(2026, 12, 10), date(2026, 12, 12), datetime(2026, 12, 15, tzinfo=utc))
    snaps = [short, b, old, a]

    assert snapshot_for(date(2026, 11, 22), snaps) is old       # only one starts by then
    assert snapshot_for(date(2026, 11, 26), snaps) is b         # same start: later fetch
    assert snapshot_for(date(2026, 12, 11), snaps) is short     # latest start
    assert snapshot_for(date(2026, 12, 13), snaps) is b         # short has ended
    assert snapshot_for(date(2026, 11, 19), snaps) is None      # before every feed
    assert snapshot_for(date(2027, 4, 4), snaps) is None        # after every feed
    assert snapshot_for(date(2026, 12, 1), []) is None


def test_cli_prints_one_line_and_fails_with_status_1(tmp_path, capsys):
    src = write_gtfs(tmp_path / "src" / "a.zip")
    root = str(tmp_path / "gtfs")
    assert main(["fetch", "--url", src.as_uri(), "--root", root]) == 0
    assert main(["fetch", "--url", src.as_uri(), "--root", root]) == 0
    out = capsys.readouterr().out.splitlines()
    assert len(out) == 2
    assert out[0].startswith("new snapshot ") and out[1].startswith("same bytes as ")

    missing = (tmp_path / "src" / "missing.zip").as_uri()
    assert main(["fetch", "--url", missing, "--root", root]) == 1
    assert capsys.readouterr().err.startswith("gtfs fetch failed: ")


def test_fetch_runs_without_pyarrow_duckdb_or_requests(tmp_path):
    src = write_gtfs(tmp_path / "src" / "a.zip")
    code = textwrap.dedent(f"""
        import sys
        for name in ("pyarrow", "duckdb", "requests", "pandas", "numpy"):
            sys.modules[name] = None        # importing any of them now fails
        from processing.gtfs_snapshots import main
        rc = main(["fetch", "--url", {src.as_uri()!r}, "--root", {str(tmp_path / "gtfs")!r}])
        print(sorted(m for m in sys.modules if m.split(".")[0] in ("processing", "ingest", "scripts")))
        raise SystemExit(rc)
    """)
    run = subprocess.run([sys.executable, "-c", code], cwd=REPO, capture_output=True, text=True)
    assert run.returncode == 0, run.stderr
    assert run.stdout.startswith("new snapshot ")
    assert run.stdout.splitlines()[-1] == "['processing', 'processing.gtfs_snapshots']"
