# 0003: Gold arrival times, headways, segments and baselines

- Date: 2026-12-03
- Revised: 2026-12-07
- Status: accepted

**Revision of 2026-12-07.** Segments now cross a trip_id change when silver saw a departure. Trip starts leave the baseline only at a pattern origin or a holding point, and segments over an hour are flagged. Decisions 6 to 8, Quality and tests, Consequences and Alternatives describe the revised rules. The measurements are in NOTES, entries of 2026-12-03 and 2026-12-07.

## Context

Silver has one row per arrival and departure at a stop_id, each with a window `[prev_time, event_time]`: the last report before the event and the first report showing it (ADR 0001). Gold turns that into the measures the rest of the project uses:
- station arrivals
- headways
- segment travel times
- a first "normal" per hour of week

Gold is a dbt project (`gold/`, dbt-duckdb) over the silver Parquet and the GTFS reference tables (ADR 0002).

Gold uses arrivals only. Departure windows cover the dwell (p50 46 s against 14 s for arrivals), because a standing train mostly sends nothing. So silver cannot place a departure inside its window (ADR 0001, consequences; NOTES "Departure windows cover the dwell").

Measured on silver for 11-27 to 12-03 (442k rows) before choosing:

**Arrival windows.**
- Observed arrivals: p50 6 to 25 s by line (Red 25, Blue 18, Orange 14, Green 7 to 14, Mattapan 6). Green's p90 is about 100 s.
- Inferred arrivals (0.3%): p50 100 to 157 s on Green, since the window runs from the last report heading for the stop to the first one past it.
- No arrival has a null `prev_time`.

**Segment spread by estimate.** Measured over 278 segments with at least 30 consecutive same-trip arrivals at adjacent pattern stations:

| arrival estimate | median IQR, s | median p10 to p90, s |
|---|---|---|
| `event_time` | 22.0 | 50.0 |
| midpoint of the window | 22.6 | 49.8 |
| `prev_time` | 23.0 | 53.0 |

**Inferred end error.** For segments with an inferred arrival at one end, the error against the median of the same segment's observed pairs:

| estimate | inferred from end, median (abs) | inferred to end, median (abs) |
|---|---|---|
| `event_time` | -119.0 s (120.5) | +109.0 s (109.8) |
| midpoint | -25.5 s (29.2) | +44.5 s (49.0) |
| `prev_time` | +28.0 s (32.0) | -15.5 s (30.5) |

## Decision

The decisions are numbered as in the model comments.

### 1. Arrival time (`int_arrivals`, `station_arrivals`)

- An observed arrival takes `event_time`: the first STOPPED_AT report, late by at most the window.
- An inferred arrival takes `prev_time`.

`arrival_estimate` says which bound was used, and `window_s` is kept, so a consumer can filter on it.

For observed arrivals the midpoint makes segments slightly noisier (IQR 22.6 against 22.0 s; on Green 29 against 27 s). Real variation dominates, and the midpoint adds noise without adding accuracy.

For inferred arrivals `event_time` is the first report after the train has left, about two minutes late. `prev_time` has the smallest error in both directions, about 30 s median absolute error.

### 2. Snapshot per service date (`int_service_date_snapshot`, `service_days`)

ADR 0002 in SQL. The candidates are snapshots with `feed_start_date <= D <= feed_end_date`, read from each `snapshot.json`. Take the latest `feed_start_date`, then the later `fetched_at`, then the higher snapshot id.

A complete day with no snapshot fails a not_null test on `service_days` and on `station_arrivals`, so the build stops rather than guess. Every gold row carries `snapshot_id`.

### 3. Branch (`int_trip_branch`)

For each trip run (service date, vehicle, trip, route, direction), take the stations it arrived at that lie on any selected pattern of its route and direction. The branch is the one pattern that contains all of them.

When no single pattern fits, `branch` is null and `branch_unresolved` says why:
- `trunk_only`: several patterns fit, e.g. a Red train seen only north of JFK.
- `conflict`: no pattern fits.
- `off_pattern`: none of its stations is on a pattern.

Routes with one pattern per direction always resolve. That is every route except Red: each Green branch is its own route.

### 4. Repeats (`int_arrivals`)

An arrival is a repeat when the vehicle's previous arrival, on the same trip, was at the same station. This is mostly Green moving between berths at Park Street (70196 to 70197).

The first arrival at the station counts. Repeats are left out of headways and segments.

### 5. Headways (`int_headway_arrivals`, `headways`, `coupled_pairs`)

**Groups.** Headways are grouped by service date, station, route, direction and branch. They use arrivals that:
- have a resolved branch,
- are at a station on that branch,
- are not repeats.

Arrivals are ordered by `arrival_time`, ties by vehicle_id. `headway_s` is the time since the previous kept arrival.

**Coupled trains.** An arrival `coupled_s` (10 s) or less after the previous arrival in its group, by another vehicle, is the same train reported twice: Green cars of one train often report as separate vehicles. It is dropped, and the next headway is measured from the first of the two.

Measured on silver per station, route and direction: on Green, gaps of 1 to 10 s happen 209 times against 26 times for 11 to 30 s, and the 44 exact zeros are such pairs. Runs of three never happened in the first build. If one does, only its first arrival is kept.

**Persistence check.** Every dropped arrival is listed in `coupled_pairs` with a check that the two vehicles really travel together. `persistence` records the first check that holds:
- `same_trip`: they share a trip_id.
- `next_station`: the kept vehicle is within `coupled_s` at the dropped vehicle's next station.
- `previous_station`: the same at its previous station.

If no check holds, it records why:
- `apart`: they are not together at either neighbouring station.
- `no_other_arrival`: the dropped vehicle has no other arrival that day.

Next and previous follow the vehicle, not the trip, because Green trips added in real time (`ADDED-*`) get a new trip_id at nearly every station. The rule still drops pairs that fail the check; gold_quality and NOTES count them.

**spans_excluded.** A train left out of the groups because its branch is unresolved (`trunk_only` or `conflict`) still ran. A headway is flagged `spans_excluded` when such a train arrived at the same station, route and direction after the previous arrival and no later than this one. The flagged headway stays in `headways`, lists `spanned_vehicle_ids`, and is left out of the baseline.

A Red train seen only on the trunk flags the spanning headway in both branch groups: it belongs to one of them, and which one is unknown.

### 6. Segments (`int_vehicle_steps`, `int_pattern_adjacency`, `int_segment_pairs`, `segment_travel_times`, `trip_start_holds`)

`int_segment_pairs` pairs each arrival of a vehicle with its next non-repeat arrival, in arrival_time order, when both are on the same route and direction and the two stations are consecutive on a selected pattern. `travel_s` is arrival to arrival, so it includes the dwell at the from station.

A pair is a segment (`segment_travel_times`) when:
- both arrivals are on the same trip, or
- the trip_id changes between them and silver has a departure of the vehicle from the from station (any of its stop_ids) after the from arrival and no later than the to arrival (`linked_by_departure`).

Silver only emits a departure when no chain break happened (ADR 0001, rules 5 and 7), so the departure shows the vehicle went on from one station to the next. Its time is not used, and neither is its trip_id. It carries the to-arrival's trip in 1,216 of the 2,051 linked pairs, only the from-arrival's in 798 and a third trip_id in 37. Away from an origin, all three kinds have a median within 4 s of the pair's mid-trip median.

Not segments, counted in `gold_quality`:
- pairs on one trip that skip a station or leave the patterns (`pairs_not_adjacent`)
- adjacent pairs with a trip change and no departure between them (`pairs_trip_changed_adjacent` minus `pairs_linked_by_departure`)

Flags:
- `coupled_duplicate`: the coupled rule dropped the from arrival, so the train is already measured by the kept vehicle.
- `from_pattern_origin`: the from station is the first station of a selected pattern of the route and direction, in the day's snapshot. `travel_s` can include the layover there: Alewife to Davis has a p50 of 489 s and Braintree to Quincy Adams 839.5 s, against about 130 s for a running segment. Arrivals cannot tell layover from dwell.
- `from_trip_start`: the from arrival is the first of its trip. Away from an origin these mostly look like running segments (Davis to Porter: 132 against 133 s). Three segments are always the first of a trip, because their terminals turn trains around in place: Ball Square to Magoun Square, Englewood Avenue to Dean Road and South Street to Chestnut Hill Avenue.
- `start_hold_status` and `from_holding_point`: the hold check below.
- `implausible_duration`: `travel_s` is over `max_segment_s`. On flagged segments only, `overtaken_by` counts the runs of the same pair that day by other vehicles (coupled duplicates left out) with a later from arrival and an earlier to arrival.

**Duration bound.** `max_segment_s` is 3,600 s. On 11-28 to 12-02 no segment on one trip takes more than 2,478 s. Away from a pattern origin the longest segment under an hour takes 2,015 s and the shortest over it 25,350 s, so the bound is 1.8 times the longest one below it. All 12 segments over it are overtaken, 1 to 46 times: the trains were parked. None of the 12 away from an origin between 1,200 and 3,600 s is overtaken, but for 6 of them no other train ran the pair meanwhile, so the check cannot tell.

**Hold check (`trip_start_holds`).** A trip that starts away from a pattern origin can wait at its first station before it leaves. The check runs per route, direction and station pair, on the segments with `in_pool` (decision 7's day, route and coupled rules) that are not implausible:
- Starts are `from_trip_start` and not `from_pattern_origin`, linked or not. Mid-trip runs are on one trip and not `from_trip_start`.
- A run's excess is its `travel_s` minus the median of the pair's mid-trip runs in the same hour of week.
- The pair is `held` when the p90 of its starts' excess is more than `hold_excess_s` (40 s) over the p90 of its mid-trip runs' excess.
- It needs `hold_min_starts` (20) starts with an hour-matched median and `hold_min_mid` (20) mid-trip runs. Otherwise it is `too_few_starts` or `too_few_mid_trip`, and its starts stay in the baseline.
- Every start at a held pair is `from_holding_point`. A start whose pair has no starts in the pool is `no_pool_starts`.

Comparing p90 with p90, hour by hour, matters. Starts at Park Street run at other hours than most mid-trip runs, and mid-trip runs from Park Street to Boylston or Kenmore to Hynes have a long tail of their own. Against the mid-trip median, Park Street and Kenmore both look like holding points; raw p90 against raw p90, neither does. Hour-matched, the 28 pairs with enough runs split between +50.4 s and +35.8 s:
- held: Park Street to Boylston on Green-B and C westbound, and Lechmere to Science Park on Green-E
- highest of the rest: Quincy Adams to Quincy Center, Red northbound

The gap is narrow: 40 s is 10 s below the lowest held pair and 4 s above the highest of the rest. Lechmere on Green-E is held on 21 starts, inside the noise a bootstrap of its own mid-trip runs gives (p99 +133 s against its +65 s). The held set is recomputed on every build, and `gold_quality.held_pairs` shows it. The threshold and both minimums get checked again with 3 weeks of data or more.

### 7. Days, and what the baseline uses (`service_days`, `in_baseline` columns)

- **Partial days.** A partial day (silver quality `complete` false) is left out of all of gold.
- **Holidays.** A day is a holiday when any light rail or subway service that day has typicality 3 in `calendar_attributes`, in the day's snapshot (`reference/service_days`).
- **Modified service.** A route has modified service on a day when it has a typicality 4 service that day.
- **Headways.** `in_baseline` is true when the day is included (not partial, not a holiday, has a snapshot and a calendar), the route has no modified service that day, and the headway is not `spans_excluded`.
- **Segments.** `in_baseline` uses the same day and route rules, and also requires the segment to be none of `coupled_duplicate`, `from_pattern_origin`, `from_holding_point` and `implausible_duration`. Other trip starts stay in, including those the hold check can't decide.

The rules live once, in these columns. The baselines filter on them and `gold_quality` counts them.

### 8. Baselines (`baseline_station_headways`, `baseline_segment_travel_times`)

Hour of week is the Boston local clock hour of the arrival, with Monday 00:00 to 01:00 as 0 and Sunday 23:00 to 24:00 as 167 (macro `hour_of_week`). For a headway that is its end; for a segment, its from arrival.

| baseline | keyed by |
|---|---|
| headways | station, route, direction, branch and hour |
| segments | route, direction, from station, to station and hour |

Each cell has:
- `n`, `n_days`, `n_inferred`
- for segments, `n_linked` and `n_trip_start`: how much of the cell is linked across a trip_id change or starts a trip away from an origin
- p10, p25, p50, p75 and p90 (`quantile_cont`)
- the mean
- `first_date` and `last_date`

Thin cells show in `n` and `n_days`. Nothing is hidden.

### Quality and tests

`gold_quality` has one row per service date. It counts each arrival left out of headways once, under the first cause that applies, in this order: repeat, trunk_only, conflict, off_pattern, off_branch. It also counts:
- coupled drops, and the ones that are not persistent
- headways: spans_excluded, and in the baseline
- same-trip pairs, non-adjacent pairs, adjacent pairs with a trip change, and those linked by a departure
- segments: linked, coupled duplicates, pattern origins, trip starts, holding points, starts the hold check can't decide, implausible and of those overtaken, and in the baseline
- `held_pairs`: the build's held station pairs, the same on every row

`tests/gold_quality_adds_up.sql` checks that:
- arrivals = headway arrivals + each cause
- headway arrivals = groups + coupled drops + headways
- same-trip pairs + linked pairs = segments + non-adjacent pairs
- linked pairs are at most the adjacent pairs with a trip change, and each is a segment

Generic tests cover:
- keys, nulls and accepted values
- positive headway, travel time, `n` and p50
- travel time at most `max_segment_s` unless flagged implausible, and `overtaken_by` on every flagged segment
- a hold status on every trip start away from a pattern origin
- hour of week within 0 to 167

The singular tests in `gold/tests/hand_checked/` compare 10 cases worked out by hand from silver. pytest builds the models on a hand-written fixture (`tests/gold_fixtures.py`).

Run from the repository root:

```
mkdir -p data/gold
dbt build --project-dir gold --profiles-dir gold
```

Marts are written as Parquet to `data/gold/<model>.parquet`. Staging and intermediate models are views in `data/gold/gold.duckdb`.

## Consequences

- **A build takes about 3 s for 5 complete days.** That covers 197,781 arrivals, 195,666 headways and 182,375 segments, with 126 tests (the first build: 2.6 s, 180,324 segments, 120 tests). A rebuild gives byte-identical Parquet.
- **Trunk-only trains distort Red headways.** The headways that span them are flagged and kept out of the baseline: 264 of 32,370 Red headways, with p50 1,142.5 s against 675 s. Trunk-only trains are 21 trip runs and 152 arrivals.
- **Not every coupled drop is confirmed.** 38 of the 227 drops are not persistent (32 apart, 6 with no other arrival). Each of those may be a real train missing from the headways: the headway after it is about one headway too long, and 10 s too short at the pair itself. They are not flagged; NOTES lists them.
- **Trip churn costs a few segments.** Of the 2,358 adjacent pairs with a trip_id change, 2,051 are linked by a departure. The other 307 stay out: 229 have a trip_change chain break between the stops and 78 a gap in the feed, so nothing shows the vehicle went on.
- **Some segments are never measured.** A segment over a pattern station that silver never records is never measured. Symphony has no arrivals at all, and Hawes Street and Summit Avenue only westbound, so Prudential to Northeastern and two eastbound Green-C segments are missing. These are 2,298 of the 2,571 non-adjacent pairs.
- **Origin terminals have no baseline.** Segments from a pattern origin (6,908) are kept but not in the baseline, so a segment such as Alewife to Davis has no baseline at all. Measuring it would need a departure time, which silver can't give. Trip starts elsewhere are in the baseline (6,296 samples), including the three segments one station out from a terminal that turns trains around in place, which had none before.
- **Holding points depend on the data.** The hold check runs on every build, so more days can add or drop a held pair; `gold_quality.held_pairs` shows the set. On 5 days it holds 3 pairs (722 segments, 720 of them in the pool). The 2,419 baseline samples from starts it can't decide stay in. Most look like running segments, but nothing bounds them except `max_segment_s`: a train parked at Government Center on Blue before its first trip is one of them (2,015 s, NOTES 2026-12-07).
- **Parked trains are flagged, not dropped.** The 12 segments over an hour stay in `segment_travel_times`, out of the baseline. A real delay over an hour would be flagged too; `overtaken_by` 0 says no other train passed it, which on a busy pair points to a delay and on an empty one says nothing.
- **The baseline is thin.** It is a first baseline: with 5 complete days, each on a different weekday, every cell has `n_days` 1. It gets useful as days accumulate. Holidays and modified days are left out from the start.
- **A new snapshot can change recent days.** It can change which snapshot a recent day uses (ADR 0002). Gold rows carry `snapshot_id`, so the change shows.

## Alternatives considered

- **Midpoint of the arrival window.** It adds noise for observed arrivals. For inferred ones its error is larger and skewed late.
- **Branch from the schedule.** Realtime trip_ids of scheduled trips exist in GTFS `trips.txt`, with their `route_pattern_id`. On the 1,118 resolved Red trips that are in the schedule, it agrees with the station-based branch every time. It would also resolve 13 of the 21 trunk-only runs: trip 77871064, a hand-checked case, is Red-1-0 in the schedule. It does not cover `ADDED-*` trips, and `trips.txt` is not a reference table yet. This is the next step for Red.
- **Coupled trains by consist.** Pairing vehicles that run together all day, rather than a gap at one station, would need a model of consists. The 10 s gap is simple, its drops are all listed, and 83% are confirmed.
- **Segments across every trip change.** Following the vehicle regardless of trip would also take the 307 pairs with no departure, and it picks up layovers between trips (up to 27,794 s). Decision 6 links only when a departure shows the vehicle went on.
- **Link only when the departure carries the to-arrival's trip_id.** It recovers 1,216 pairs instead of 2,051, and the other 835 are just as continuous.
- **Holds from the start p90 against the mid-trip median.** It counts the pair's normal tail as hold, and calls Kenmore (Green-B eastbound) and Lechmere (Green-D) holding points, which they are not when compared like for like.
- **Holds from raw p90 against raw p90.** It hides Park Street, whose mid-trip runs to Boylston have a long tail at other hours: +11.6 and -0.5 s raw against +50.4 and +64.7 s hour-matched.
- **Overtaking as the duration rule.** It needs the self-join on every segment, and it can only fire when another train runs the pair, so a train parked late at night or before service would pass. A fixed bound in the empty stretch from 2,015 to 25,350 s is simpler, and overtaking checks it.
- **Spark or Flink.** The whole build takes about 3 s locally, so a scale-out engine is not needed for gold.
