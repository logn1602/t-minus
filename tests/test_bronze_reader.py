import json
from datetime import date, datetime, timedelta, timezone

from processing.bronze import (ReadStats, read_events, service_date_of, service_dates_in,
                               service_window)
from tests.bronze_fixtures import Feed, write_part


def utc(*parts):
    return datetime(*parts, tzinfo=timezone.utc)


def read(root, day):
    stats = ReadStats()
    start, end = service_window(day)
    events = [(rec["conn"], rec["seq"]) for rec, _ in read_events(root, start, end, stats=stats)]
    return events, stats


# ---------------------------------------------------------------- rule 11: service days

def test_service_window_is_03_to_03_boston_in_utc():
    assert service_window(date(2026, 11, 30)) == (utc(2026, 11, 30, 8), utc(2026, 12, 1, 8))


def test_service_window_on_dst_days():
    start, end = service_window(date(2026, 3, 7))     # clocks go forward overnight
    assert (start, end - start) == (utc(2026, 3, 7, 8), timedelta(hours=23))
    start, end = service_window(date(2026, 10, 31))   # clocks go back overnight
    assert (start, end - start) == (utc(2026, 10, 31, 7), timedelta(hours=25))


def test_service_date_of_puts_late_night_on_the_previous_day():
    assert service_date_of(utc(2026, 11, 30, 7, 59, 59)) == date(2026, 11, 29)  # 02:59 Boston
    assert service_date_of(utc(2026, 11, 30, 8)) == date(2026, 11, 30)


def test_service_dates_in_lists_days_with_any_hour(tmp_path):
    f = Feed("aaaaaaaa", utc(2026, 11, 30, 7, 30))
    write_part(tmp_path, utc(2026, 11, 30, 7), "part-0", f.remove(0, "v1").lines)
    write_part(tmp_path, utc(2026, 11, 30, 8), "part-1", f.remove(1800, "v1").lines)
    assert service_dates_in(tmp_path) == [date(2026, 11, 29), date(2026, 11, 30)]


# ---------------------------------------------------------------- rule 1: reading

def test_window_edges(tmp_path):
    f = Feed("aaaaaaaa", utc(2026, 11, 30, 7, 59, 59))
    f.remove(0, "v1")                                  # 02:59:59 Boston: the 29th
    write_part(tmp_path, utc(2026, 11, 30, 7), "part-0", f.lines)
    f.lines = []
    f.remove(1, "v1")                                  # 03:00:00 Boston: the 30th
    write_part(tmp_path, utc(2026, 11, 30, 8), "part-0", f.lines)

    assert read(tmp_path, date(2026, 11, 29))[0] == [("aaaaaaaa", 0)]
    assert read(tmp_path, date(2026, 11, 30))[0] == [("aaaaaaaa", 1)]


def test_reads_files_in_path_order_and_lines_in_file_order(tmp_path):
    hour = utc(2026, 11, 30, 14)
    a = Feed("aaaaaaaa", hour)
    a.remove(0, "v1").remove(1, "v2")
    b = Feed("bbbbbbbb", hour + timedelta(minutes=30))
    b.remove(0, "v3")
    write_part(tmp_path, hour, "part-20261130T140000-1", a.lines)
    write_part(tmp_path, hour, "part-20261130T143000-2", b.lines)
    c = Feed("bbbbbbbb", hour + timedelta(hours=1))
    c.seq = 1
    write_part(tmp_path, hour + timedelta(hours=1), "part-20261130T150000-2", c.remove(0, "v3").lines)

    events, stats = read(tmp_path, date(2026, 11, 30))
    assert events == [("aaaaaaaa", 0), ("aaaaaaaa", 1), ("bbbbbbbb", 0), ("bbbbbbbb", 1)]
    assert (stats.files, stats.events, stats.seq_gaps) == (3, 4, 0)


def test_counts_and_sets_aside_bad_lines(tmp_path):
    hour = utc(2026, 11, 30, 14)
    f = Feed("aaaaaaaa", hour)
    f.remove(0, "v1").remove(1, "v2")
    dup = f.lines[1]
    f.lines.append(json.dumps({"received_at": f.at(2).isoformat(), "stream": "vehicles",
                               "conn": f.conn, "seq": 2, "event": "update",
                               "data_raw": "{not json", "parse_error": True}))
    f.seq = 3
    f.remove(3, "v1")
    f.lines.append('{"received_at": "2026-11-30T14:00:30')            # cut off mid-write
    f.lines.append(json.dumps({"received_at": "2026-11-30T14:00:31", "conn": "aaaaaaaa",
                               "seq": 4, "event": "remove", "data": {}}))  # no timezone
    f.seq = 10
    f.remove(10, "v1")                                                  # seq 4 to 9 missing
    f.seq = 5
    f.remove(11, "v1")                                                  # back to 5
    write_part(tmp_path, hour, "part-0", f.lines)
    write_part(tmp_path, hour, "part-1", [dup])                         # same (conn, seq) again
    # an open file next to its finished .gz copy is not read at all
    write_part(tmp_path, hour, "part-0", f.lines, gz=False)
    # a line filed under the wrong hour is outside the window it was filed in
    late = Feed("cccccccc", utc(2026, 11, 29, 7, 30))
    write_part(tmp_path, utc(2026, 11, 30, 9), "part-2", late.remove(0, "v1").lines)

    events, stats = read(tmp_path, date(2026, 11, 30))
    assert events == [("aaaaaaaa", 0), ("aaaaaaaa", 1), ("aaaaaaaa", 3),
                      ("aaaaaaaa", 10), ("aaaaaaaa", 5)]
    assert stats.as_dict() == {
        "files": 3, "skipped_open_files": 1, "lines": 10, "malformed": 2, "parse_errors": 1,
        "duplicates": 1, "seq_backwards": 1, "seq_gaps": 1, "seq_missing": 6,
        "outside_window": 1, "events": 5,
    }
