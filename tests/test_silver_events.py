"""Tests for the silver state machine, grouped by rule number (see
docs/decisions/0001-silver-stop-events.md). Times in the expectations are
seconds after the feed's start: (event_type, stop_id, event_time, prev_time)."""

import json
from datetime import date, datetime, timedelta, timezone

from processing.silver_events import FLIP_WINDOW_S, VehicleTracker
from tests.bronze_fixtures import MON, Feed

DAY = date(2026, 11, 30)


def track(*feeds, window_end=None):
    """Feed every line of every feed, in the order given, to one tracker."""
    t = VehicleTracker(DAY, window_end)
    for f in feeds:
        for line in f.lines:
            rec = json.loads(line)
            t.feed(rec, datetime.fromisoformat(rec["received_at"]))
    return t.finish(), t.quality()


def secs(ts, t0=MON):
    return None if ts is None else round((ts - t0).total_seconds(), 3)


def brief(events, t0=MON):
    return [(e.event_type, e.stop_id, secs(e.event_time, t0), secs(e.prev_time, t0))
            for e in events]


def v(f, *args, **kwargs):
    return f.v("v1", *args, **kwargs)


# ---------------------------------------------------------------- rule 2: time

def test_rule2_updated_at_going_backwards_is_clamped():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))
    f.update(10, v(f, "IN_TRANSIT_TO", 20, 10))
    f.update(20, v(f, "STOPPED_AT", 20, 8))          # 2 s back
    f.update(90, v(f, "STOPPED_AT", 20, 90))
    events, q = track(f)
    assert brief(events) == [("departure", "s10", 10, 0), ("arrival", "s20", 10, 10)]
    assert q["other"]["time_clamped"] == 1


def test_rule2_observation_without_updated_at_is_set_aside():
    f = Feed("aaaaaaaa", MON)
    bad = v(f, "STOPPED_AT", 10, 0)
    bad["attributes"]["updated_at"] = None
    f.reset(0, bad)
    events, q = track(f)
    assert events == []
    assert q["set_aside"] == {"no_updated_at": 1}


def test_rule2_status_change_with_stale_updated_at_keeps_the_stale_time():
    # updated_at did not move when the status changed, so the window is
    # zero wide; received_at shows when the change was actually seen.
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "INCOMING_AT", 10, 0))
    f.update(10, v(f, "STOPPED_AT", 10, 0))
    events, _ = track(f)
    assert brief(events) == [("arrival", "s10", 0, 0)]
    assert secs(events[0].received_at) == 10


# ---------------------------------------------------------------- rule 3: same stop

def test_rule3_renumbering_in_place_is_not_movement():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 680, 0, stop="heath"))
    f.update(10, v(f, "STOPPED_AT", 1, 10, stop="heath"))
    f.update(20, v(f, "STOPPED_AT", 680, 20, stop="heath"))
    events, q = track(f)
    assert events == []
    assert q["in_place"] == {"renumbered": 2}


def test_rule3_trip_change_at_the_same_stop_keeps_the_visit():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "INCOMING_AT", 40, 0, trip="t1"))
    f.update(10, v(f, "STOPPED_AT", 40, 10, trip="t1"))
    f.update(20, v(f, "STOPPED_AT", 1, 20, trip="t2", stop="s40"))   # turnaround in place
    f.update(30, v(f, "IN_TRANSIT_TO", 2, 30, trip="t2", stop="s30"))
    f.update(100, v(f, "STOPPED_AT", 2, 100, trip="t2", stop="s30"))
    events, q = track(f)
    assert [(e.event_type, e.stop_id, e.trip_id, secs(e.event_time)) for e in events] == [
        ("arrival", "s40", "t1", 10),
        ("departure", "s40", "t2", 30),
        ("arrival", "s30", "t2", 100),
    ]
    assert q["in_place"] == {"renumbered": 1, "trip_changed": 1}


# ---------------------------------------------------------------- rules 4 and 5: arrivals, departures

def test_rule4_rule5_simple_run():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))            # first sighting: arrival unknown
    f.update(10, v(f, "IN_TRANSIT_TO", 20, 10))
    f.update(20, v(f, "INCOMING_AT", 20, 20))
    f.update(30, v(f, "STOPPED_AT", 20, 30))
    f.update(40, v(f, "IN_TRANSIT_TO", 30, 40))      # further stop confirms s20
    f.update(50, v(f, "STOPPED_AT", 30, 50))
    f.update(110, v(f, "STOPPED_AT", 30, 110))       # s30 held past the window
    events, q = track(f)
    assert brief(events) == [
        ("departure", "s10", 10, 0),
        ("arrival", "s20", 30, 20),
        ("departure", "s20", 40, 30),
        ("arrival", "s30", 50, 40),
    ]
    assert not any(e.inferred for e in events)
    assert [(e.conn, e.seq) for e in events] == [("aaaaaaaa", 1), ("aaaaaaaa", 3),
                                                  ("aaaaaaaa", 4), ("aaaaaaaa", 5)]
    assert q["other"]["arrivals_unknown"] == 1
    assert q["candidates"] == {"confirmed_by_further_stop": 1, "confirmed_by_time": 1}
    assert q["events"] == {"arrival": 2, "departure": 2}


def test_rule5_departure_straight_to_incoming_at_the_next_stop():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))
    f.update(10, v(f, "INCOMING_AT", 20, 10))
    f.update(25, v(f, "STOPPED_AT", 20, 25))
    f.update(75, v(f, "STOPPED_AT", 20, 75))
    events, _ = track(f)
    assert brief(events) == [("departure", "s10", 10, 0), ("arrival", "s20", 25, 10)]


def test_rule4_arrival_is_inferred_when_never_stopped():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "INCOMING_AT", 10, 0))
    f.update(10, v(f, "IN_TRANSIT_TO", 20, 10))
    f.update(20, v(f, "IN_TRANSIT_TO", 30, 20))
    f.update(90, v(f, "STOPPED_AT", 30, 90))
    events, q = track(f)
    assert [(e.event_type, e.stop_id, secs(e.event_time), secs(e.prev_time), e.inferred)
            for e in events] == [
        ("arrival", "s10", 10, 0, True), ("departure", "s10", 10, 0, False),
        ("arrival", "s20", 20, 10, True), ("departure", "s20", 20, 10, False),
        ("arrival", "s30", 90, 20, False),
    ]
    assert q["events"] == {"arrival": 1, "arrival_inferred": 2, "departure": 2}


def test_rule4_first_sighting_not_stopped_then_stopped_is_an_arrival():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "INCOMING_AT", 10, 0))
    f.update(10, v(f, "STOPPED_AT", 10, 10))
    events, q = track(f)
    assert brief(events) == [("arrival", "s10", 10, 0)]
    assert "arrivals_unknown" not in q["other"]


def test_rule5_no_departure_while_the_next_stop_is_still_a_candidate():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))
    f.update(10, v(f, "IN_TRANSIT_TO", 20, 10))
    events, q = track(f)
    assert events == []
    assert q["candidates_discarded"] == {"cutoff": 1}


# ---------------------------------------------------------------- rule 6: flips

def test_rule6_flip_back_cancels_the_candidate():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))
    f.update(10, v(f, "INCOMING_AT", 20, 10))        # ahead
    f.update(16, v(f, "STOPPED_AT", 10, 16))         # and back
    f.update(30, v(f, "STOPPED_AT", 10, 30))
    f.update(40, v(f, "IN_TRANSIT_TO", 20, 40))      # really leaves
    f.update(50, v(f, "INCOMING_AT", 30, 50))
    f.update(120, v(f, "STOPPED_AT", 30, 120))
    events, q = track(f)
    assert brief(events) == [
        ("departure", "s10", 40, 30),
        ("arrival", "s20", 50, 40), ("departure", "s20", 50, 40),
        ("arrival", "s30", 120, 50),
    ]
    assert q["candidates"]["cancelled_flip"] == 1


def test_rule6_a_null_stop_row_can_confirm_by_time():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))
    f.update(10, v(f, "IN_TRANSIT_TO", 20, 10))
    f.update(10 + FLIP_WINDOW_S, v(f, "IN_TRANSIT_TO", None, 10 + FLIP_WINDOW_S))
    events, q = track(f)
    assert brief(events) == [("departure", "s10", 10, 0)]
    assert q["candidates"] == {"confirmed_by_time": 1}


# ---------------------------------------------------------------- rules 6, 7 and 12: a long flip

def test_rule12_long_flip_breaks_the_chain_and_its_repeat_departure_is_suppressed():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))
    f.update(10, v(f, "INCOMING_AT", 20, 10))        # seq 1: ahead, for longer than the window
    f.update(50, v(f, "INCOMING_AT", 20, 50))
    f.update(75, v(f, "STOPPED_AT", 10, 75))         # back at s10: s20 was already confirmed
    f.update(140, v(f, "STOPPED_AT", 10, 140))       # s10 confirmed: sequence went down
    f.update(150, v(f, "IN_TRANSIT_TO", 20, 150))    # seq 5: leaves s10 for real
    f.update(160, v(f, "STOPPED_AT", 20, 160))
    f.update(220, v(f, "STOPPED_AT", 20, 220))
    events, q = track(f)
    assert brief(events) == [("departure", "s10", 10, 0), ("arrival", "s20", 160, 150)]
    assert q["chain_breaks"] == {"sequence_not_up": 1}
    assert q["suppressed"]["n"] == 1
    cause = q["suppressed"]["by_cause"]["break:sequence_not_up"]
    assert cause["n"] == 1
    ex = cause["examples"][0]
    assert (ex["vehicle_id"], ex["trip_id"], ex["stop_id"], ex["event_type"]) \
        == ("v1", "t1", "s10", "departure")
    assert (ex["kept"]["seq"], ex["suppressed"]["seq"]) == (1, 5)
    assert ex["visit_index"] == 0          # only s20 in between: the same visit again


def test_rule12_a_round_trip_on_the_same_trip_id_is_a_new_visit():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))
    f.update(10, v(f, "IN_TRANSIT_TO", 20, 10))
    f.update(20, v(f, "IN_TRANSIT_TO", 30, 20))
    f.update(90, v(f, "STOPPED_AT", 30, 90))
    f.update(100, v(f, "STOPPED_AT", 5, 100, stop="s10"))      # back at s10, same trip id
    f.update(170, v(f, "STOPPED_AT", 5, 170, stop="s10"))
    f.update(180, v(f, "IN_TRANSIT_TO", 6, 180, stop="s20"))
    f.update(250, v(f, "STOPPED_AT", 6, 250, stop="s20"))
    events, q = track(f)
    assert [(e.event_type, e.stop_id, e.visit_index, secs(e.event_time)) for e in events] == [
        ("departure", "s10", 0, 10),
        ("arrival", "s20", 0, 20), ("departure", "s20", 0, 20),
        ("arrival", "s30", 0, 90),
        ("departure", "s10", 1, 180),
        ("arrival", "s20", 1, 250),
    ]
    assert q["other"]["revisits"] == 2
    assert q["suppressed"] == {"n": 0, "by_cause": {}}
    assert q["chain_breaks"] == {"sequence_not_up": 1}


def test_rule12_both_events_of_a_revisit_share_its_visit_index():
    # The first visit to s10 has no arrival (first seen STOPPED_AT), only a
    # departure. The revisit has both, and both must be visit_index 1.
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))
    f.update(10, v(f, "IN_TRANSIT_TO", 20, 10))
    f.update(20, v(f, "IN_TRANSIT_TO", 30, 20))
    f.update(90, v(f, "STOPPED_AT", 30, 90))
    f.update(100, v(f, "IN_TRANSIT_TO", 5, 100, stop="s10"))   # back toward s10, same trip id
    f.update(110, v(f, "STOPPED_AT", 5, 110, stop="s10"))
    f.update(170, v(f, "STOPPED_AT", 5, 170, stop="s10"))
    f.update(180, v(f, "IN_TRANSIT_TO", 6, 180, stop="s20"))
    f.update(250, v(f, "STOPPED_AT", 6, 250, stop="s20"))
    events, _ = track(f)
    s10 = [(e.event_type, e.visit_index, secs(e.event_time)) for e in events if e.stop_id == "s10"]
    assert s10 == [("departure", 0, 10), ("arrival", 1, 110), ("departure", 1, 180)]


def test_rule12_trip_change_in_place_numbers_the_departure_under_its_own_trip():
    # Seen on Green-E: t1 passes s20, the vehicle runs another trip, comes back
    # to s20 on t2 and the trip id changes in place back to t1 before it
    # leaves. The arrival is t2's first visit to s20, the departure t1's second.
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))
    f.update(10, v(f, "IN_TRANSIT_TO", 20, 10))
    f.update(20, v(f, "IN_TRANSIT_TO", 30, 20))
    f.update(90, v(f, "STOPPED_AT", 30, 90))
    f.update(100, v(f, "IN_TRANSIT_TO", 1, 100, trip="t2", stop="s40"))
    f.update(170, v(f, "STOPPED_AT", 1, 170, trip="t2", stop="s40"))
    f.update(180, v(f, "IN_TRANSIT_TO", 2, 180, trip="t2", stop="s20"))
    f.update(250, v(f, "STOPPED_AT", 2, 250, trip="t2", stop="s20"))
    f.update(260, v(f, "STOPPED_AT", 20, 260))                      # back to t1 in place
    f.update(270, v(f, "IN_TRANSIT_TO", 30, 270))
    f.update(340, v(f, "STOPPED_AT", 30, 340))
    events, q = track(f)
    assert [(e.event_type, e.stop_id, e.trip_id, e.visit_index, secs(e.event_time))
            for e in events] == [
        ("departure", "s10", "t1", 0, 10),
        ("arrival", "s20", "t1", 0, 20), ("departure", "s20", "t1", 0, 20),
        ("arrival", "s30", "t1", 0, 90),
        ("arrival", "s40", "t2", 0, 170),
        ("departure", "s40", "t2", 0, 180),
        ("arrival", "s20", "t2", 0, 250),
        ("departure", "s20", "t1", 1, 270),
        ("arrival", "s30", "t1", 1, 340),
    ]
    assert q["suppressed"] == {"n": 0, "by_cause": {}}
    assert q["other"]["revisits"] == 2


# ---------------------------------------------------------------- rule 7: chain breaks

def test_rule7_trip_change_between_stops_breaks_the_chain():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "INCOMING_AT", 40, 0, trip="t1"))
    f.update(10, v(f, "STOPPED_AT", 40, 10, trip="t1"))
    f.update(20, v(f, "STOPPED_AT", 10, 20, trip="t2"))
    f.update(30, v(f, "IN_TRANSIT_TO", 20, 30, trip="t2"))
    f.update(100, v(f, "STOPPED_AT", 20, 100, trip="t2"))
    events, q = track(f)
    assert [(e.event_type, e.stop_id, e.trip_id, secs(e.event_time), secs(e.prev_time))
            for e in events] == [
        ("arrival", "s40", "t1", 10, 0),
        ("departure", "s10", "t2", 30, 20),
        ("arrival", "s20", "t2", 100, 30),
    ]
    assert q["chain_breaks"] == {"trip_change": 1}
    assert q["other"]["arrivals_unknown"] == 1


def test_rule7_relocation_breaks_the_chain_but_a_short_snap_does_not():
    f = Feed("aaaaaaaa", MON)
    # 0.001 degrees of latitude is about 111 m
    f.reset(0, f.v("v1", "STOPPED_AT", 10, 0, lat=42.0, lon=-71.0),
            f.v("v2", "STOPPED_AT", 10, 0, lat=42.0, lon=-71.0))
    f.update(3, f.v("v2", "IN_TRANSIT_TO", 20, 3, lat=42.0016, lon=-71.0))   # 178 m in 3 s
    f.update(5, f.v("v1", "IN_TRANSIT_TO", 20, 5, lat=42.02, lon=-71.0))     # 2.2 km in 5 s
    f.update(70, f.v("v1", "STOPPED_AT", 20, 70, lat=42.02, lon=-71.0))
    f.update(71, f.v("v2", "STOPPED_AT", 20, 71, lat=42.0016, lon=-71.0))
    events, q = track(f)
    assert [(e.vehicle_id,) + b for e, b in zip(events, brief(events))] == [
        ("v2", "departure", "s10", 3, 0),
        ("v1", "arrival", "s20", 70, 5),
        ("v2", "arrival", "s20", 71, 3),
    ]
    assert q["chain_breaks"] == {"relocation": 1}


def test_rule7_sequence_must_go_up_on_the_same_trip():
    # A turnaround that keeps its trip id: last stop, then the first stop.
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "INCOMING_AT", 90, 0, stop="end"))
    f.update(10, v(f, "STOPPED_AT", 90, 10, stop="end"))
    f.update(20, v(f, "STOPPED_AT", 1, 20, stop="start"))
    f.update(90, v(f, "STOPPED_AT", 1, 90, stop="start"))
    events, q = track(f)
    assert brief(events) == [("arrival", "end", 10, 0)]
    assert q["chain_breaks"] == {"sequence_not_up": 1}


# ---------------------------------------------------------------- rule 8: rows with no stop

def test_rule8_null_stop_rows_keep_state_and_emit_nothing():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, f.v("v1", "STOPPED_AT", 10, 0), f.v("v2", "STOPPED_AT", 10, 0))
    f.update(10, f.v("v1", "IN_TRANSIT_TO", None, 10))
    f.update(11, f.v("v2", "IN_TRANSIT_TO", None, 11))
    f.update(20, f.v("v1", "IN_TRANSIT_TO", None, 20))
    f.update(21, f.v("v2", "STOPPED_AT", 10, 21))       # back where it was: no events
    f.update(30, f.v("v1", "STOPPED_AT", 20, 30))
    f.update(100, f.v("v1", "STOPPED_AT", 20, 100))
    events, q = track(f)
    assert [(e.vehicle_id,) + b for e, b in zip(events, brief(events))] == [
        ("v1", "departure", "s10", 30, 0),
        ("v1", "arrival", "s20", 30, 0),
    ]
    assert q["set_aside"] == {"null_stop_rows": 3}


# ---------------------------------------------------------------- rule 9: gone

def test_rule9_remove_bridged_within_the_grace_continues_the_visit():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, f.v("v1", "STOPPED_AT", 10, 0), f.v("v2", "INCOMING_AT", 10, 0, trip="t1"))
    f.update(5, f.v("v2", "STOPPED_AT", 10, 5, trip="t1"))
    f.update(10, f.v("v1", "IN_TRANSIT_TO", 20, 10))           # candidate s20
    f.remove(15, "v1")
    f.remove(16, "v2")
    f.add(20, f.v("v1", "IN_TRANSIT_TO", 20, 20))              # 5 s later: carries on
    f.add(21, f.v("v2", "STOPPED_AT", 10, 21, trip="t2"))      # same stop, new trip
    f.update(30, f.v("v2", "IN_TRANSIT_TO", 20, 30, trip="t2"))
    f.update(90, f.v("v1", "STOPPED_AT", 20, 90))
    f.update(100, f.v("v2", "STOPPED_AT", 20, 100, trip="t2"))
    events, q = track(f)
    assert [(e.vehicle_id, e.trip_id) + b for e, b in zip(events, brief(events))] == [
        ("v2", "t1", "arrival", "s10", 5, 0),
        ("v1", "t1", "departure", "s10", 10, 0),
        ("v2", "t2", "departure", "s10", 30, 21),
        ("v1", "t1", "arrival", "s20", 90, 20),
        ("v2", "t2", "arrival", "s20", 100, 30),
    ]
    assert q["removes"] == {"bridged": 2}
    assert q["first_sightings"] == {"first_seen": 2}
    assert q["in_place"] == {"trip_changed": 1}
    assert "remove" not in q["gone"]


def test_rule9_remove_expires_after_the_grace():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))
    f.update(10, v(f, "IN_TRANSIT_TO", 20, 10))
    f.remove(15, "v1")
    f.add(46, v(f, "IN_TRANSIT_TO", 20, 46))          # 31 s after the remove
    f.update(120, v(f, "STOPPED_AT", 20, 120))
    events, q = track(f)
    assert brief(events) == [("arrival", "s20", 120, 46)]
    assert q["removes"] == {"expired": 1}
    assert q["gone"]["remove"] == 1
    assert q["candidates_discarded"] == {"remove": 1}
    assert q["first_sightings"] == {"after_remove": 1, "first_seen": 1}


def test_rule9_stale_re_add_within_the_grace_is_a_first_sighting():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))
    f.update(10, v(f, "IN_TRANSIT_TO", 20, 10))
    f.remove(15, "v1")
    f.add(20, v(f, "STOPPED_AT", 20, -3600))          # parked vehicle back with an old fix
    f.update(30, v(f, "IN_TRANSIT_TO", 30, 30))
    f.update(100, v(f, "STOPPED_AT", 30, 100))
    events, q = track(f)
    assert brief(events) == [("departure", "s20", 30, -3600), ("arrival", "s30", 100, 30)]
    assert q["removes"] == {"stale": 1}
    assert q["first_sightings"] == {"after_remove": 1, "first_seen": 1}
    assert q["candidates_discarded"] == {"remove": 1}
    assert q["other"]["arrivals_unknown"] == 2


def test_rule9_remove_not_followed_by_a_return_is_final():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, f.v("v1", "STOPPED_AT", 10, 0), f.v("v2", "STOPPED_AT", 10, 0))
    f.update(10, f.v("v1", "IN_TRANSIT_TO", 20, 10))
    f.remove(15, "v1")
    f.remove(16, "v2")
    f.reset(20)                                        # v2 never back before the reset
    events, q = track(f)
    assert events == []
    assert q["removes"] == {"not_back": 2}
    assert q["gone"] == {"remove": 2}
    assert q["candidates_discarded"] == {"remove": 1}


def test_rule9_non_revenue_is_treated_as_gone():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))
    f.update(10, v(f, "IN_TRANSIT_TO", 20, 10))
    f.update(20, v(f, "IN_TRANSIT_TO", 20, 20, revenue="NON_REVENUE"))
    f.update(30, v(f, "STOPPED_AT", 20, 30))
    events, q = track(f)
    assert events == []
    assert q["set_aside"] == {"non_revenue": 1}
    assert q["gone"]["non_revenue"] == 1
    assert q["first_sightings"] == {"after_non_revenue": 1, "first_seen": 1}


# ---------------------------------------------------------------- rule 10: resets

def test_rule10_nightly_empty_reset_drops_everyone_without_events():
    f = Feed("aaaaaaaa", MON)
    f.reset(0, v(f, "STOPPED_AT", 10, 0))
    f.update(10, v(f, "IN_TRANSIT_TO", 20, 10))
    f.reset(20)
    f.reset(30, f.v("v2", "STOPPED_AT", 10, 25))
    f.add(40, v(f, "INCOMING_AT", 20, 36))
    events, q = track(f)
    assert events == []
    assert q["gone"]["reset"] == 1
    assert q["candidates_discarded"]["reset"] == 1
    assert q["first_sightings"] == {"after_reset": 1, "first_seen": 2}
    assert (q["other"]["resets"], q["other"]["empty_resets"]) == (3, 1)


def test_rule10_reconnect_continues_listed_vehicles_and_drops_the_rest():
    a = Feed("aaaaaaaa", MON)
    a.reset(0, a.v("v1", "STOPPED_AT", 10, 0), a.v("v2", "STOPPED_AT", 10, 0))
    b = Feed("bbbbbbbb", MON)
    b.reset(3, b.v("v1", "INCOMING_AT", 20, 2), b.v("v3", "STOPPED_AT", 10, 2))
    b.update(70, b.v("v1", "STOPPED_AT", 20, 70))
    events, q = track(a, b)
    assert brief(events) == [("departure", "s10", 2, 0), ("arrival", "s20", 70, 2)]
    assert (events[0].conn, events[0].seq) == ("bbbbbbbb", 0)
    assert q["gone"]["reset"] == 1                                 # v2
    assert q["first_sightings"] == {"first_seen": 3}               # v1 continued
    assert q["other"]["arrivals_unknown"] == 3                     # all first seen STOPPED_AT


# ---------------------------------------------------------------- rule 11: cutoff counters

def test_rule11_cutoff_counts_what_is_live_in_the_last_hour():
    end = datetime(2026, 12, 1, 9, tzinfo=timezone.utc)            # 04:00 Boston on 12-01
    early = Feed("aaaaaaaa", end - timedelta(hours=2))
    early.reset(0, early.v("v4", "STOPPED_AT", 10, 0))              # only seen before the hour
    late = Feed("aaaaaaaa", end - timedelta(minutes=20))            # 03:40 Boston
    late.seq = early.seq
    late.update(0, late.v("v2", "STOPPED_AT", 99, 0))                # parked
    late.update(1, late.v("v3", "STOPPED_AT", 10, 1))
    late.update(100, late.v("v3", "IN_TRANSIT_TO", 20, 100))
    late.update(200, late.v("v3", "IN_TRANSIT_TO", 30, 200))        # confirms s20: one event
    late.update(300, late.v("v1", "STOPPED_AT", 10, 300))
    late.update(600, late.v("v1", "IN_TRANSIT_TO", 20, 600))        # 03:50 Boston, still moving
    events, q = track(early, late, window_end=end)
    assert len(events) == 1
    assert q["cutoff"] == {
        "from": "2026-12-01T08:00:00+00:00", "to": "2026-12-01T09:00:00+00:00",
        "vehicles_observed": 3, "tracked_at_cutoff": 3, "changed_stop": 2, "events": 1,
        "candidates_discarded": 2, "last_event_at": "2026-12-01T08:41:40+00:00",
    }
