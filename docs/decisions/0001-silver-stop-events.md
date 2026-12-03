# 0001: Silver stop events

- Date: 2026-12-03
- Status: accepted

## Context

Bronze holds raw vehicle events from the MBTA stream. Gold (headways, segment travel times,
vs-normal metrics) needs arrivals and departures per vehicle and stop. The feed does not report
those. They have to be inferred from a stream of vehicle states with known quirks, measured in
`NOTES.md` (2026-12-03 entries): stop changes that snap back, renumbering in place, trips that
change at terminals, removes that come back seconds later, a nightly empty reset, rows with no
stop, and `updated_at` that sometimes does not move.

Subway realtime does not map cleanly onto schedules, so this version uses no reference data
(no GTFS static). Silver only describes stops a vehicle was actually seen at.

## Decision

One table, `stop_events`: one row per arrival or departure of a vehicle at a stop. Built one
service date at a time by plain Python with explicit per-vehicle state:

- `processing/bronze.py`: reading bronze in order, service-day windows (rules 1 and 11).
- `processing/silver_events.py`: the state machine, one method per rule (rules 2 to 12).
- `processing/build_silver.py`: CLI, Parquet and quality file.

Output per service date D, each file replaced whole on rebuild:

- `data/silver/stop_events/service_date=D/part-0.parquet`
- `data/silver/stop_events_quality/service_date=D.json`

### Columns

| column | type | meaning |
|---|---|---|
| service_date | date | service day the event belongs to (rule 11) |
| event_type | string | `arrival` or `departure` |
| vehicle_id, route_id, direction_id, trip_id | | as the feed reported them on the observation the event describes |
| stop_id | string | stop of the visit |
| stop_sequence | int32 | as reported; can be renumbered in place |
| visit_index | int16 | 0, or 1, 2, ... for a later visit to the same stop on the same trip (rule 12) |
| event_time | timestamp UTC | clamped `updated_at` of the first observation that shows the event happened |
| prev_time | timestamp UTC | the latest observation that did not show it yet |
| inferred | bool | arrival at a stop the vehicle left without ever showing STOPPED_AT |
| received_at | timestamp UTC | when the collector got the observation in `event_time` |
| conn, seq | string, int64 | that observation's bronze line |

Unique key: `(service_date, vehicle_id, trip_id, stop_id, event_type, visit_index)`. Rows are
sorted by `(event_time, vehicle_id, conn, seq, stop_sequence, event_type)`. One observation can
show a departure and the next stop's arrival, and rule 5 only departs to a higher
stop_sequence, so this order keeps them in physical order.

### Time

The event happened in `[prev_time, event_time]`. Silver records that evidence and does not
interpolate. Gold picks an estimate and filters on the width. `received_at` is kept because
`updated_at` sometimes does not move when the status changes, which gives a zero-width window.

### Rules

Per vehicle there is a confirmed current visit, at most one candidate visit, and the last
clamped time. A visit is a run of observations at one stop_id. A chain is a run of visits
linked by ordinary movement; it starts at a first sighting or a chain break.

1. **Order** (`bronze.read_events`). Hour files in path order, lines in file order, which is
   the order the collector wrote them. Counted and set aside: malformed lines, `parse_error`
   payloads, a `(conn, seq)` already read, lines outside the window. Counted but kept: seq
   going backwards in a connection, gaps in seq.
2. **Time** (`_clamp_time`). Time is `updated_at` in UTC, clamped so it never goes backwards
   for a vehicle. An observation without a usable `updated_at` is set aside.
3. **Same stop** (`_stay`). Same stop_id means same visit. A stop_sequence change at the same
   stop is renumbering, not movement. A trip change at the same stop (terminal turnaround in
   place) keeps the visit: the arrival carries the old trip, the departure the new one.
4. **Arrival** (`_arrival`). Emitted when the vehicle is seen not stopped at S and then
   STOPPED_AT S (observed), or not stopped at S and then past S (inferred). No arrival if the
   first observation of the visit is already STOPPED_AT and the visit started from a first
   sighting or a chain break.
5. **Departure** (`_departure`). From a confirmed visit left for another stop on the same trip
   at a higher stop_sequence. `event_time` is the first observation at the new stop,
   `prev_time` the last one at the old stop. An arrival never seen as STOPPED_AT is inferred
   here.
6. **Flip debounce** (`_debounce`, `_confirm`). A new stop is a candidate until the vehicle
   has been away from the old stop for `FLIP_WINDOW_S` or reaches a further stop. A return to
   the old stop before that cancels the candidate. Candidates never become events unless
   confirmed, so silver never retracts an event.
7. **Chain breaks** (`_chain_break`). No departure from the old visit and no arrival at the
   new one when the trip id changed between different stops, when stop_sequence did not go up
   on the same trip, or when the implied speed from the vehicle positions is over
   `MAX_SPEED_MPS` for a move of more than `MIN_JUMP_M` (a position or assignment correction).
8. **Rows with no stop** (`_null_stop`). The vehicle's state is kept ("between trips"), its
   visits are left alone, nothing is emitted.
9. **Gone** (`_gone`, `_remove`, `_back_after_remove`). A remove keeps the vehicle's state for
   `REMOVE_GRACE_S`. Seen again within it, the vehicle continues where it was, unless its
   `updated_at` is older than its last time (a parked vehicle coming back with an old fix).
   Later, stale, or not back at all, the remove is final. A final remove, NON_REVENUE, missing
   from a reset, and the end of the window drop the vehicle's state with no events; a pending
   candidate is discarded. A vehicle seen again after that is a first sighting.
10. **Resets** (`_reset`). A reset lists the full current state. Tracked vehicles missing from
    it are gone (rule 9). Listed vehicles are ordinary observations: a continuation if tracked,
    a first sighting otherwise, so a reset never produces an arrival for a vehicle seen for
    the first time.
11. **Window** (`bronze.service_window`, `_watch_cutoff`). Service date D covers `received_at`
    in [04:00 Boston on D, 04:00 Boston on D+1), computed with zoneinfo, so DST days are 23 or
    25 hours. Each day starts with empty state, so days are independent and can be rebuilt
    alone. The quality file counts what was live in the last hour of the window, to show the
    boundary does not cut through service.
12. **Uniqueness** (`_record_visit`, `_emit`). Events are unique on (vehicle, trip, stop_id,
    event_type, visit_index) within the service day. A visit gets its visit_index under a trip
    id from its first event with that trip id: 0 the first time the vehicle is at this stop on
    this trip; one more than last time if the vehicle was confirmed at `REVISIT_MIN_STOPS` or
    more other stops since (a round trip that keeps its trip id); otherwise the same as last
    time, so a second event of the same type is a repeat (a long flip). Repeats are suppressed
    and counted by the cause of their visit's chain, with examples. Both events of a visit on
    one trip share its visit_index; after a trip change in place (rule 3) the departure is
    numbered under its own trip.

### Thresholds

| name | value | from |
|---|---|---|
| `FLIP_WINDOW_S` | 60 | flip-backs: p95 27 s, 97.4% under 60 s |
| `MAX_SPEED_MPS`, `MIN_JUMP_M` | 40, 1000 | real relocations are kilometres; fast short hops are a fixed 177 m position snap |
| `REMOVE_GRACE_S` | 30 | 84% of re-adds come back within 30 s, 93% of those at the same stop |
| `REVISIT_MIN_STOPS` | 2 | of the first run's 438 repeats, 66 had 0 or 1 other stops in between; the other 372 had 2 or more, 349 of them 5 or more |
| service day start | 04:00 Boston | weekend service ran to 02:45, first trains 04:45; feed's nightly reset at 03:59 |

The numbers behind each are in `NOTES.md`, and every quality file repeats the values it was
built with.

### Quality file

Per day: what the reader saw (files, lines, malformed, duplicates, seq gaps), observations by
source, rows set aside by reason, first sightings by origin, vehicles gone by reason, removes
bridged / expired / stale / not back, candidates confirmed and cancelled, candidates
discarded, chain breaks by reason, in-place renumbering and trip changes, events by type,
revisits, suppressed repeats by cause with up to 5 examples (both rows' lineage), the cutoff
block, the window, whether bronze covers the whole window (`complete`), and the thresholds.

### Determinism

Rebuilding a day from the same bronze gives byte-identical Parquet and JSON for the same
pyarrow version: input order is fixed (rule 1), the state machine has no clocks or randomness,
output is sorted, JSON keys are sorted.

## Consequences

- Gold gets events with honest bounds instead of point times. Departure windows are wide
  (p50 46 s, against 14 s for arrivals) because they cover the dwell. The stream sends a
  vehicle only when something about it changes, and a train standing at a platform mostly
  doesn't: in 93.5% of departures that follow an observed arrival, `prev_time` is the
  arrival's `event_time`. On Blue, Green and Mattapan there is usually no message at all
  during the dwell (89 to 100% of dwells on 12-02); on Orange the messages that do come keep
  the old `updated_at`. So silver cannot measure dwell, and gold should not take the midpoint
  of a departure window. `event_time`, the first message showing the vehicle gone, is probably
  within one feed update of the real departure, but nothing has checked that yet.
- A trip ends at one stop_id and the next one starts at another: a track id such as
  `Alewife-01` or `Oak Grove-02`, or the platform for the other direction. Without parent
  stations that move is a trip change or a sequence that doesn't go up, so a chain break. The
  last stop of a trip gets an arrival and no departure (Orange 70036: 739 arrivals, 0
  departures), and track stop_ids get departures and never an arrival.
- Stops a vehicle was never seen at get no events. Filling them needs stop order (GTFS static
  or our own history), a later step.
- When a long flip produces a repeat, the kept departure is the earlier one, which is probably
  the premature one. 47 repeats in the first 7 days, one of them 18 minutes after the kept row
  (a Red train held at Alewife).
- Events are only final once a candidate is confirmed, so in a streaming version a departure
  would be emitted up to `FLIP_WINDOW_S` after the vehicle reaches the next stop.

### Scale-out

All state is keyed by vehicle and every rule only looks at one vehicle's history in one service
day, so the work partitions by (service date, vehicle). In batch, days already build
independently. As a stream (Redpanda in front), this maps onto keyed state in Flink or
`applyInPandasWithState` in Spark Structured Streaming, with timers for the flip window (on
`updated_at`) and the remove grace (on `received_at`), and the service-day boundary as the end
of a session. Today the flip window is only checked when the vehicle's next observation
arrives, which is fine in batch but would need a timer in a stream. The
current volume (about 415k bronze lines and 87k output rows per weekday, about 5 s on a
laptop) does not need it; it gets its own ADR when it does.

## Alternatives considered

- **SQL window functions over bronze**, as in `scripts/profile_bronze.py`. Good for measuring,
  but the flip debounce, the remove grace and chains of visits need state that is awkward in
  SQL and would not carry over to a streaming job.
- **Interpolated event times** (for example the midpoint of the window). That bakes a choice
  into silver that gold or the model should make, and hides how uncertain each time is.
- **GTFS static now** for stop order and parent stations. Deferred: it adds a reference-data
  pipeline, and realtime trip ids do not always match schedules (`ADDED-` trips, trip ids
  that change in place mid-route).
