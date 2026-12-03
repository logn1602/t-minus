"""Hand-written bronze lines for tests."""

import gzip
import json
from datetime import datetime, timedelta, timezone

SUN = datetime(2026, 11, 29, 14, 0, tzinfo=timezone.utc)  # 09:00 Boston, weekend
MON = datetime(2026, 11, 30, 14, 0, tzinfo=timezone.utc)  # 09:00 Boston, weekday
BOSTON_WINTER = timezone(timedelta(hours=-5))


class Feed:
    """Bronze lines for one connection, built in order. Times are seconds
    after the feed's start; updated_at is given the same way."""

    def __init__(self, conn, start):
        self.conn, self.t0, self.seq, self.lines = conn, start, 0, []

    def at(self, s):
        return self.t0 + timedelta(seconds=s)

    def v(self, vid, status, stop_seq, ua, trip="t1", route="Red", direction=0,
          stop=None, revenue="REVENUE", lat=None, lon=None):
        if stop is None and stop_seq is not None:
            stop = f"s{stop_seq}"
        return {
            "attributes": {
                "current_status": status, "current_stop_sequence": stop_seq,
                "direction_id": direction, "revenue": revenue, "carriages": [],
                "latitude": lat, "longitude": lon,
                "updated_at": self.at(ua).astimezone(BOSTON_WINTER).isoformat(),
            },
            "id": vid,
            "relationships": {
                "route": {"data": {"id": route, "type": "route"}},
                "stop": {"data": {"id": stop, "type": "stop"} if stop else None},
                "trip": {"data": {"id": trip, "type": "trip"}},
            },
            "type": "vehicle",
        }

    def emit(self, s, event, data):
        self.lines.append(json.dumps({
            "received_at": self.at(s).isoformat(), "stream": "vehicles",
            "conn": self.conn, "seq": self.seq, "event": event, "data": data,
        }))
        self.seq += 1
        return self

    def reset(self, s, *vehicles):
        return self.emit(s, "reset", list(vehicles))

    def update(self, s, vehicle):
        return self.emit(s, "update", vehicle)

    def add(self, s, vehicle):
        return self.emit(s, "add", vehicle)

    def remove(self, s, vid):
        return self.emit(s, "remove", {"id": vid, "type": "vehicle"})


def part_dir(root):
    d = root / "stream=vehicles" / "date=2026-11-30" / "hour=14"
    d.mkdir(parents=True, exist_ok=True)
    return d


def write_gz(root, name, lines):
    with gzip.open(part_dir(root) / f"{name}.jsonl.gz", "wt", encoding="utf-8") as fh:
        fh.write("".join(line + "\n" for line in lines))


def write_part(root, hour, name, lines, gz=True):
    """Write lines into the date=/hour= partition of the UTC datetime hour."""
    d = root / "stream=vehicles" / f"date={hour:%Y-%m-%d}" / f"hour={hour:%H}"
    d.mkdir(parents=True, exist_ok=True)
    text = "".join(line + "\n" for line in lines)
    if gz:
        with gzip.open(d / f"{name}.jsonl.gz", "wt", encoding="utf-8") as fh:
            fh.write(text)
    else:
        (d / f"{name}.jsonl").write_text(text, encoding="utf-8")
    return d
