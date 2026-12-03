"""Turn bronze vehicle events into stop arrival and departure events.

Each method below that starts its docstring with "Rule N:" implements that
rule of docs/decisions/0001-silver-stop-events.md, in the same order. Rules 1
and 11 (reading order and service-day windows) are in processing/bronze.py;
the rule 11 cutoff counters are here.

Vocabulary:
  observation  one vehicle state: an add, an update, or one entry of a reset
  visit        a run of observations of one vehicle at one stop_id
  current      the visit the vehicle is confirmed to be at
  candidate    a visit at another stop, not yet believed (rule 6)
  chain        visits linked by ordinary movement; a chain starts at a first
               sighting or a chain break (rule 7)

No I/O here. VehicleTracker.feed() takes bronze records in order and
finish() returns the events.
"""

from __future__ import annotations

import math
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone

STOPPED_AT = "STOPPED_AT"
NON_REVENUE = "NON_REVENUE"

# From NOTES.md (2026-12-03, thresholds for silver).
FLIP_WINDOW_S = 60
MAX_SPEED_MPS = 40
MIN_JUMP_M = 1000
# Rule 9: how long a removed vehicle's state is kept in case it comes back.
REMOVE_GRACE_S = 30
# Rule 11: how far back from the end of the window the cutoff counters look.
CUTOFF_WINDOW = timedelta(hours=1)
# Rule 12: a return to a stop is a separate visit once the vehicle has been
# at this many other stops since (NOTES.md, 2026-12-03 silver run).
REVISIT_MIN_STOPS = 2
# Rule 12: examples kept per cause of a suppressed duplicate.
EXAMPLES_PER_CAUSE = 5


# ---------------------------------------------------------------- data

@dataclass(frozen=True)
class Observation:
    vehicle_id: str
    route_id: str | None
    direction_id: int | None
    trip_id: str | None
    stop_id: str | None
    stop_sequence: int | None
    status: str | None
    revenue: str | None
    updated_at: datetime | None
    lat: float | None
    lon: float | None
    received_at: datetime
    conn: str
    seq: int
    source: str
    time: datetime | None = None  # updated_at after rule 2


@dataclass(frozen=True)
class StopEvent:
    service_date: date
    event_type: str  # arrival | departure
    vehicle_id: str
    route_id: str | None
    direction_id: int | None
    trip_id: str | None
    stop_id: str
    stop_sequence: int | None
    visit_index: int
    event_time: datetime
    prev_time: datetime | None
    inferred: bool
    received_at: datetime
    conn: str
    seq: int

    def sort_key(self) -> tuple:
        """Time order. One observation can trigger a departure and the next
        stop's arrival; rule 5 only departs to a higher stop_sequence, so
        sorting on it next keeps them in physical order."""
        seq_at_stop = self.stop_sequence if self.stop_sequence is not None else -1
        return (self.event_time, self.vehicle_id, self.conn, self.seq, seq_at_stop,
                self.event_type)


class Visit:
    """Observations of one vehicle at one stop_id."""

    def __init__(self, first: Observation, before: Observation | None,
                 entered: str = "candidate", origin: str = ""):
        self.first = first
        self.last = first
        self.before = before            # last observation at the previous stop
        self.entered = entered          # movement, first_seen, after_<gone>, break:<reason>
        self.origin = origin            # how the chain this visit is on started
        self.stopped = first if first.status == STOPPED_AT else None
        self.before_stopped = before if self.stopped else None
        self.arrival = "pending"        # pending, emitted, unknown
        self.pos: int | None = None     # rule 12: place in the vehicle's visit history
        self.index: dict[str | None, int] = {}   # rule 12: visit_index per trip id

    @property
    def stop_id(self) -> str:
        return self.first.stop_id

    def add(self, o: Observation) -> None:
        if o.status == STOPPED_AT and self.stopped is None:
            self.stopped, self.before_stopped = o, self.last
        self.last = o


@dataclass
class VehicleState:
    origin: str
    last_time: datetime | None = None
    last_stop_id: str | None = None
    current: Visit | None = None
    candidate: Visit | None = None
    removed_at: datetime | None = None   # rule 9: removed, waiting out the grace


# ---------------------------------------------------------------- parsing

def _utc(value) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        ts = datetime.fromisoformat(value)
    except ValueError:
        return None
    return ts.astimezone(timezone.utc) if ts.tzinfo else None


def _int(value) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _float(value) -> float | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return None


def parse_vehicle(data, source: str, conn: str, seq: int,
                  received_at: datetime) -> Observation | None:
    """One vehicle resource from the feed, or None if it has no id."""
    if not isinstance(data, dict) or not isinstance(data.get("id"), str):
        return None
    attrs = data.get("attributes") if isinstance(data.get("attributes"), dict) else {}
    rels = data.get("relationships") if isinstance(data.get("relationships"), dict) else {}

    def rel(name):
        d = rels.get(name)
        d = d.get("data") if isinstance(d, dict) else None
        return d.get("id") if isinstance(d, dict) and isinstance(d.get("id"), str) else None

    return Observation(
        vehicle_id=data["id"], route_id=rel("route"), direction_id=_int(attrs.get("direction_id")),
        trip_id=rel("trip"), stop_id=rel("stop"),
        stop_sequence=_int(attrs.get("current_stop_sequence")),
        status=attrs.get("current_status"), revenue=attrs.get("revenue"),
        updated_at=_utc(attrs.get("updated_at")),
        lat=_float(attrs.get("latitude")), lon=_float(attrs.get("longitude")),
        received_at=received_at, conn=conn, seq=seq, source=source,
    )


def distance_m(a: Observation, b: Observation) -> float | None:
    """Great-circle distance between two vehicle positions, if both have one."""
    if None in (a.lat, a.lon, b.lat, b.lon):
        return None
    p1, p2 = math.radians(a.lat), math.radians(b.lat)
    dp, dl = p2 - p1, math.radians(b.lon - a.lon)
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371000 * math.asin(math.sqrt(h))


# ---------------------------------------------------------------- tracker

@dataclass
class _Counts:
    observations: Counter = field(default_factory=Counter)
    set_aside: Counter = field(default_factory=Counter)
    first_sightings: Counter = field(default_factory=Counter)
    gone: Counter = field(default_factory=Counter)
    in_place: Counter = field(default_factory=Counter)
    candidates: Counter = field(default_factory=Counter)
    discarded: Counter = field(default_factory=Counter)
    removes: Counter = field(default_factory=Counter)
    chain_breaks: Counter = field(default_factory=Counter)
    events: Counter = field(default_factory=Counter)
    other: Counter = field(default_factory=Counter)


class VehicleTracker:
    """Per-vehicle state for one service day of bronze vehicle events."""

    def __init__(self, service_date: date, window_end: datetime | None = None):
        self.service_date = service_date
        self.window_end = window_end
        self.cutoff_from = window_end - CUTOFF_WINDOW if window_end else None
        self.vehicles: dict[str, VehicleState] = {}
        self.events: list[StopEvent] = []
        self.counts = _Counts()
        self._seen: set[str] = set()
        self._gone_reason: dict[str, str] = {}
        self._emitted: dict[tuple, StopEvent] = {}
        self._numbered: dict[tuple[str, str | None, str], tuple[int, int]] = {}
        self._suppressed: list[tuple[str, StopEvent, StopEvent]] = []
        self._history: dict[str, list[str]] = {}   # stop_ids of confirmed visits, per vehicle
        self._cutoff_observed: set[str] = set()
        self._cutoff_moved: set[str] = set()
        self._cutoff = Counter()
        self._last_event_at: datetime | None = None

    # ------------------------------------------------------------ entry points

    def feed(self, rec: dict, received_at: datetime) -> None:
        """Take one bronze record (rule 1 order: as the reader yields them)."""
        event, data = rec.get("event"), rec.get("data")
        conn, seq = rec["conn"], rec["seq"]
        if event == "reset":
            self._reset(data, conn, seq, received_at)
        elif event in ("add", "update"):
            self._observe(parse_vehicle(data, event, conn, seq, received_at))
        elif event == "remove":
            vid = data.get("id") if isinstance(data, dict) else None
            if isinstance(vid, str):
                self._remove(vid, received_at)
            else:
                self.counts.set_aside["bad_payload"] += 1
        else:
            self.counts.set_aside["unknown_event"] += 1

    def finish(self) -> list[StopEvent]:
        """End of the window: drop every vehicle and return the events in order."""
        for vid in sorted(self.vehicles):
            v = self.vehicles[vid]
            if v.removed_at is None:
                if vid in self._cutoff_observed:
                    self._cutoff["tracked_at_cutoff"] += 1
                if v.candidate is not None:
                    self._cutoff["candidates_discarded"] += 1
            self._gone(vid, "cutoff")
        return sorted(self.events, key=StopEvent.sort_key)

    def _observe(self, o: Observation | None) -> None:
        """One vehicle state, from add, update or a reset entry."""
        if o is None:
            self.counts.set_aside["bad_payload"] += 1
            return
        self.counts.observations[o.source] += 1
        self._seen.add(o.vehicle_id)
        if o.revenue == NON_REVENUE:
            self.counts.set_aside["non_revenue"] += 1
            self._gone(o.vehicle_id, "non_revenue")
            return
        v = self._back_after_remove(o)
        if v is None:
            origin = f"after_{self._gone_reason[o.vehicle_id]}" \
                if o.vehicle_id in self._gone_reason else "first_seen"
            v = self.vehicles[o.vehicle_id] = VehicleState(origin=origin)
            self.counts.first_sightings[origin] += 1
        o = self._clamp_time(v, o)
        if o is None:
            return
        self._watch_cutoff(v, o)
        if o.stop_id is None:
            self._null_stop(v, o)
        elif v.current is None:
            # First stop on this chain: nothing to depart from, and rule 4
            # decides whether its arrival can be known.
            v.current = Visit(o, before=None, entered=v.origin, origin=v.origin)
            self._record_visit(v.current)
            self._arrival(v.current)
            return
        self._debounce(v, o)

    # ------------------------------------------------------------ rules

    def _clamp_time(self, v: VehicleState, o: Observation) -> Observation | None:
        """Rule 2: time is updated_at in UTC, clamped so it never goes
        backwards for a vehicle. An observation without a usable updated_at
        is set aside."""
        if o.updated_at is None:
            self.counts.set_aside["no_updated_at"] += 1
            return None
        t = o.updated_at
        if v.last_time is not None and t < v.last_time:
            self.counts.other["time_clamped"] += 1
            t = v.last_time
        v.last_time = t
        return replace(o, time=t)

    def _stay(self, visit: Visit, o: Observation) -> None:
        """Rule 3: same stop_id = same visit. A stop_sequence change at the
        same stop is renumbering, not movement, and a trip change at the same
        stop (terminal turnaround in place) keeps the visit: the arrival
        carries the old trip, the departure the new one."""
        if o.stop_sequence != visit.last.stop_sequence:
            self.counts.in_place["renumbered"] += 1
        if o.trip_id != visit.last.trip_id:
            self.counts.in_place["trip_changed"] += 1
        visit.add(o)

    def _arrival(self, visit: Visit, left_by: Observation | None = None) -> None:
        """Rule 4: arrival at S is emitted when the vehicle is seen not
        stopped at S and then STOPPED_AT S (observed), or not stopped at S and
        then past S (inferred; left_by is the first observation past S). No
        arrival if the first observation of the visit is already STOPPED_AT
        and the visit started from a first sighting or a chain break."""
        if visit.arrival != "pending":
            return
        if visit.stopped is not None:
            if visit.stopped is visit.first and visit.entered != "movement":
                visit.arrival = "unknown"
                self.counts.other["arrivals_unknown"] += 1
                return
            s = visit.stopped
            self._emit("arrival", visit, s, at=s, prev=visit.before_stopped, inferred=False)
            visit.arrival = "emitted"
        elif left_by is not None:
            self._emit("arrival", visit, visit.last, at=left_by, prev=visit.last, inferred=True)
            visit.arrival = "emitted"

    def _departure(self, left: Visit, left_by: Observation) -> None:
        """Rule 5: departure from a confirmed visit left for another stop on
        the same trip at a higher stop_sequence. event_time is the first
        observation at the new stop, prev_time the last one at the old stop.
        An arrival that was never seen as STOPPED_AT is inferred here."""
        self._arrival(left, left_by=left_by)
        self._emit("departure", left, left.last, at=left_by, prev=left.last, inferred=False)

    def _debounce(self, v: VehicleState, o: Observation) -> None:
        """Rule 6: a new stop is a candidate until the vehicle has been away
        from the old stop for FLIP_WINDOW_S or reaches a further stop. A
        return to the old stop before that cancels the candidate. Candidates
        never become events unless confirmed."""
        if v.candidate is not None and \
                (o.time - v.candidate.first.time).total_seconds() >= FLIP_WINDOW_S:
            self._confirm(v, "by_time")
        if o.stop_id is None:
            return
        if o.stop_id == v.current.stop_id:
            if v.candidate is not None:
                v.candidate = None
                self.counts.candidates["cancelled_flip"] += 1
            self._stay(v.current, o)
            self._arrival(v.current)
        elif v.candidate is not None and o.stop_id == v.candidate.stop_id:
            self._stay(v.candidate, o)
        else:
            if v.candidate is not None:
                self._confirm(v, "by_further_stop")
            v.candidate = Visit(o, before=v.current.last)

    def _confirm(self, v: VehicleState, how: str) -> None:
        """Rule 6, confirming: the candidate becomes the current visit. Rule 7
        says whether that was a chain break; if not, rule 5 emits the
        departure. Then rule 4 checks the new visit's arrival."""
        left, new = v.current, v.candidate
        self.counts.candidates[f"confirmed_{how}"] += 1
        reason = self._chain_break(left, new)
        if reason is None:
            new.entered, new.origin = "movement", left.origin
            self._departure(left, new.first)
        else:
            self.counts.chain_breaks[reason] += 1
            new.entered = new.origin = f"break:{reason}"
        v.current, v.candidate = new, None
        self._record_visit(new)
        self._arrival(new)

    def _chain_break(self, left: Visit, new: Visit) -> str | None:
        """Rule 7: no departure from the old visit and no arrival at the new
        one when the trip id changed between different stops, when
        stop_sequence did not go up on the same trip, or when the implied
        speed from the vehicle positions is over MAX_SPEED_MPS for a move of
        more than MIN_JUMP_M (a position or assignment correction)."""
        a, b = left.last, new.first
        if b.trip_id != a.trip_id:
            return "trip_change"
        if a.stop_sequence is None or b.stop_sequence is None or b.stop_sequence <= a.stop_sequence:
            return "sequence_not_up"
        dist = distance_m(a, b)
        if dist is not None and dist > MIN_JUMP_M:
            dt = (b.time - a.time).total_seconds()
            if dt <= 0 or dist / dt > MAX_SPEED_MPS:
                return "relocation"
        return None

    def _null_stop(self, v: VehicleState, o: Observation) -> None:
        """Rule 8: a row with no stop keeps the vehicle's state ("between
        trips"), leaves its visits alone and emits nothing."""
        self.counts.set_aside["null_stop_rows"] += 1

    def _gone(self, vehicle_id: str, reason: str) -> None:
        """Rule 9: a final remove, NON_REVENUE, missing from a reset (and the
        end of the window) drop the vehicle's state with no events. A pending
        candidate is discarded. A vehicle seen again is a first sighting."""
        v = self.vehicles.pop(vehicle_id, None)
        if v is None:
            self.counts.gone[f"{reason}_untracked"] += 1
            return
        if v.removed_at is not None and reason in ("reset", "cutoff"):
            # Removed and not back before the next reset or the end of the
            # window: the remove was final.
            self.counts.removes["not_back"] += 1
            reason = "remove"
        self.counts.gone[reason] += 1
        if v.candidate is not None:
            self.counts.discarded[reason] += 1
        self._gone_reason[vehicle_id] = reason

    def _remove(self, vehicle_id: str, received_at: datetime) -> None:
        """Rule 9, removes: a remove keeps the vehicle's state for
        REMOVE_GRACE_S instead of dropping it, because the feed often removes
        a vehicle and adds it back seconds later at the same stop (see
        _back_after_remove)."""
        v = self.vehicles.get(vehicle_id)
        if v is None:
            self.counts.gone["remove_untracked"] += 1
        elif v.removed_at is None:
            v.removed_at = received_at

    def _back_after_remove(self, o: Observation) -> VehicleState | None:
        """Rule 9, removes: a vehicle seen again within REMOVE_GRACE_S of its
        remove continues where it was, unless its updated_at is older than
        its last time (a parked vehicle coming back with an old fix). Later
        or stale, the remove is final and this is a first sighting. Returns
        the state to continue, or None."""
        v = self.vehicles.get(o.vehicle_id)
        if v is None or v.removed_at is None:
            return v
        gap = (o.received_at - v.removed_at).total_seconds()
        if gap > REMOVE_GRACE_S:
            outcome = "expired"
        elif o.updated_at is not None and v.last_time is not None and o.updated_at < v.last_time:
            outcome = "stale"
        else:
            v.removed_at = None
            self.counts.removes["bridged"] += 1
            return v
        self.counts.removes[outcome] += 1
        self._gone(o.vehicle_id, "remove")
        return None

    def _reset(self, data, conn: str, seq: int, received_at: datetime) -> None:
        """Rule 10: a reset lists the full current state. Tracked vehicles
        missing from it are gone (rule 9). Listed vehicles are ordinary
        observations: a continuation if tracked, a first sighting otherwise,
        so a reset never produces an arrival for a vehicle seen for the
        first time."""
        if not isinstance(data, list):
            self.counts.set_aside["bad_payload"] += 1
            return
        self.counts.other["resets"] += 1
        if not data:
            self.counts.other["empty_resets"] += 1
        entries = [parse_vehicle(d, "reset", conn, seq, received_at) for d in data]
        listed = {o.vehicle_id for o in entries if o is not None}
        for vid in sorted(set(self.vehicles) - listed):
            self._gone(vid, "reset")
        for o in entries:
            self._observe(o)

    def _watch_cutoff(self, v: VehicleState, o: Observation) -> None:
        """Rule 11 (check): in the last hour of the window, note which
        vehicles were observed and which changed stop, to show the cutoff
        does not cut through live service."""
        if self.cutoff_from is not None and o.received_at >= self.cutoff_from:
            self._cutoff_observed.add(o.vehicle_id)
            if o.stop_id is not None and v.last_stop_id not in (None, o.stop_id):
                self._cutoff_moved.add(o.vehicle_id)
        if o.stop_id is not None:
            v.last_stop_id = o.stop_id

    def _record_visit(self, visit: Visit) -> None:
        """Rule 12: keep the order of a vehicle's confirmed visits in the
        service day, so a repeat event can be told apart from a revisit."""
        history = self._history.setdefault(visit.first.vehicle_id, [])
        visit.pos = len(history)
        history.append(visit.stop_id)

    def _emit(self, event_type: str, visit: Visit, attrs: Observation, *, at: Observation,
              prev: Observation | None, inferred: bool) -> None:
        """Rule 12: events are unique on (vehicle, trip, stop_id, event_type,
        visit_index) within the service day. A visit gets its visit_index
        under a trip id from its first event with that trip id: 0 the first
        time the vehicle is at this stop on this trip; one more than last
        time if the vehicle was confirmed at REVISIT_MIN_STOPS or more other
        stops since (a round trip that keeps its trip id); otherwise the same
        as last time, so a second event of the same type is a repeat (a long
        flip). Repeats are suppressed and counted by the cause of their
        visit's chain (how that chain started). Both events of a visit on one
        trip share its visit_index; after a trip change in place (rule 3) the
        departure is numbered under its own trip."""
        trip_key = (attrs.vehicle_id, attrs.trip_id, visit.stop_id)
        index = visit.index.get(attrs.trip_id)
        if index is None:
            last = self._numbered.get(trip_key)
            if last is None:
                index = 0
            else:
                index, pos = last
                between = set(self._history[attrs.vehicle_id][pos + 1:visit.pos]) - {visit.stop_id}
                if len(between) >= REVISIT_MIN_STOPS:
                    index += 1
                    self.counts.other["revisits"] += 1
            visit.index[attrs.trip_id] = index
        self._numbered[trip_key] = (index, visit.pos)
        ev = self._event(event_type, visit, attrs, at, prev, inferred, index)
        key = trip_key + (event_type, index)
        kept = self._emitted.get(key)
        if kept is not None:
            self._suppressed.append((visit.origin, kept, ev))
            return
        self._emitted[key] = ev
        self.events.append(ev)
        self.counts.events[event_type + ("_inferred" if inferred else "")] += 1
        if self.cutoff_from is not None and ev.received_at >= self.cutoff_from:
            self._cutoff["events"] += 1
        if self._last_event_at is None or ev.received_at > self._last_event_at:
            self._last_event_at = ev.received_at

    def _event(self, event_type: str, visit: Visit, attrs: Observation, at: Observation,
               prev: Observation | None, inferred: bool, index: int) -> StopEvent:
        return StopEvent(
            service_date=self.service_date, event_type=event_type, vehicle_id=attrs.vehicle_id,
            route_id=attrs.route_id, direction_id=attrs.direction_id, trip_id=attrs.trip_id,
            stop_id=visit.stop_id, stop_sequence=attrs.stop_sequence, visit_index=index,
            event_time=at.time, prev_time=prev.time if prev is not None else None,
            inferred=inferred, received_at=at.received_at, conn=at.conn, seq=at.seq,
        )

    # ------------------------------------------------------------ quality

    def quality(self) -> dict:
        """Counters for the quality JSON. Call after finish()."""
        c = self.counts
        by_cause: dict[str, dict] = {}
        for cause, kept, dup in sorted(self._suppressed, key=lambda s: (s[0], s[2].sort_key())):
            entry = by_cause.setdefault(cause, {"n": 0, "examples": []})
            entry["n"] += 1
            if len(entry["examples"]) < EXAMPLES_PER_CAUSE:
                entry["examples"].append({
                    "vehicle_id": dup.vehicle_id, "trip_id": dup.trip_id, "stop_id": dup.stop_id,
                    "visit_index": dup.visit_index, "event_type": dup.event_type,
                    "kept": _lineage(kept), "suppressed": _lineage(dup),
                })
        return {
            "service_date": self.service_date.isoformat(),
            "vehicles": len(self._seen),
            "observations": _sorted(c.observations),
            "set_aside": _sorted(c.set_aside),
            "first_sightings": _sorted(c.first_sightings),
            "gone": _sorted(c.gone),
            "in_place": _sorted(c.in_place),
            "candidates": _sorted(c.candidates),
            "candidates_discarded": _sorted(c.discarded),
            "removes": _sorted(c.removes),
            "chain_breaks": _sorted(c.chain_breaks),
            "other": _sorted(c.other),
            "events": _sorted(c.events),
            "suppressed": {"n": len(self._suppressed), "by_cause": by_cause},
            "cutoff": {
                "from": _iso(self.cutoff_from), "to": _iso(self.window_end),
                "vehicles_observed": len(self._cutoff_observed),
                "tracked_at_cutoff": self._cutoff["tracked_at_cutoff"],
                "changed_stop": len(self._cutoff_moved),
                "events": self._cutoff["events"],
                "candidates_discarded": self._cutoff["candidates_discarded"],
                "last_event_at": _iso(self._last_event_at),
            },
        }


def _sorted(counter: Counter) -> dict:
    return {k: counter[k] for k in sorted(counter)}


def _iso(ts: datetime | None) -> str | None:
    return ts.isoformat() if ts is not None else None


def _lineage(ev: StopEvent) -> dict:
    return {"event_time": _iso(ev.event_time), "prev_time": _iso(ev.prev_time),
            "trip_id": ev.trip_id, "conn": ev.conn, "seq": ev.seq}
