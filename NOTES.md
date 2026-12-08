# Notes

Running log of what was tried, what broke, and why. Newest first.

## 2026-12-07: the held set on 9 days

Gold rebuilt on 9 complete days, 11-28 to 12-06, with the rules of the entry below. All 126 dbt tests pass. Green and Orange had modified service on 12-04 to 12-06 and are correctly out of the baselines on those days: none of their 40,019 segments or 44,871 headways is in a baseline, and their baseline cells end on 12-03. So for Green and Orange, the baselines and the hold check gain only 12-03.

**The held set gained Kenmore to Hynes, Green-B eastbound,** at +43.35 s, 3.35 s over `hold_excess_s`. Its starts' excess p90 is +171.0 s, but its mid-trip runs have a long tail of their own (+127.65 s). The four held pairs, with the 5-day value in brackets: Lechmere on Green-E +85.0 s (+65), Park Street on Green-B +57.65 s (+50.4), Park Street on Green-C +48.85 s (+64.7) and Kenmore +43.35 s (+25.5). The highest of the rest is Longwood Medical Area to Museum of Fine Arts on Green-E eastbound, +34.1 s on 23 starts. `from_holding_point` marks 993 segments (722 on 5 days).

Kenmore to Hynes per day. The excess is against the pair's mid-trip median in the same hour of week, as in the model. Each of its hours of week comes from one day, so each day is measured against its own hourly medians.

| day | starts | start excess p90, s | mid-trip runs | mid-trip excess p90, s | difference, s | all days but this one, s |
|---|---|---|---|---|---|---|
| 11-28 Sat | 17 | +147.8 | 73 | +143.5 | +4.3 | +48.6 |
| 11-29 Sun | 17 | +185.7 | 69 | +189.8 | -4.1 | +47.4 |
| 11-30 Mon | 27 | +158.0 | 90 | +160.1 | -2.1 | +49.7 |
| 12-01 Tue | 20 | +158.4 | 96 | +131.0 | +27.4 | +45.45 |
| 12-02 Wed | 18 | +164.1 | 103 | +80.6 | +83.5 | +33.7 |
| 12-03 Thu | 21 | +197.0 | 89 | +55.7 | +141.3 | +25.5 |

- Two days, not one. Kenmore is over 40 s only on 12-02 and 12-03, and without either of them the pair is under the threshold. Without 12-03 it is +25.5 s, exactly the 5-day value.
- The starts' p90 is +148 to +197 s every day. What changes is the mid-trip tail, short on 12-02 and 12-03 (+80.6 and +55.7 s against +131 to +190 s on the other days). The hold says as much about those two days' mid-trip runs as about the starts.
- +43.35 s is under the p99 of the bootstrap noise for 120 starts (+56.5 s; p95 +40.0 s). So is Lechmere on Green-E (+85.0 s against +131.8 s, on 27 starts). The bootstrap draws runs independently, so it leaves out day-to-day swings like these.

**Park Street C slid to +48.85 s.** With same-trip starts only it is +29.25 s, under the threshold: its 24 linked starts (+69.85 s on their own) keep it held. It is over 40 s on 3 of 6 days, 11-28 to 11-30, and under on 12-01 to 12-03.

**Unchecked starts stay in the baseline, however slow.** A pair with fewer than 20 hour-matched starts is `too_few_starts`, and its starts stay in the baseline as unchecked: 786 samples at 159 pairs. The largest differences are Newton Centre to Chestnut Hill on Green-D eastbound (+368.1 s, 8 starts), Government Center to State on Blue eastbound (+246.8 s, 9), Kenmore to Fenway on Green-D westbound (+181.05 s, 3) and Fields Corner to Savin Hill on Red northbound (+177.6 s, 3). All 23 of their starts are in the baseline, the parked Blue train (B-548CF5E5, 2,015 s on 12-02) among them.

**For the 3-week recheck**, two options:
1. Hold a pair only when the excess shows on several separate days, not only in the pooled p90. For example, over 40 s on at least 3 days with 5 or more hour-matched starts each. On this build that keeps Park Street B (5 of 6 days) and C (3 of 6) and releases Kenmore (2 of 6) and Lechmere on Green-E (2 days with 5 starts or more, both over). Of the 29 pairs it doesn't hold, none is over 40 s on more than 2 such days.
2. Keep `too_few_starts` starts out of the baselines, as held starts are. On this build that takes out 786 samples (0.3% of 241,532) and empties 2 of 33,627 cells, one of them the cell holding only the parked Blue train. No segment loses its baseline: the three always-first segments are `too_few_mid_trip`.

## 2026-12-07: trip starts, trip id changes and long segments in gold

Branch `gold-trip-starts` makes the two gold changes the 12-03 entry recommends, and adds a hold rule for trip starts and an upper bound on a segment's duration. Gold only: silver and ingest are unchanged, so the VM is not affected. All numbers are from the 11-28 to 12-02 build.

**What changed** (ADR 0003, decisions 6 to 8, revised today):
- `int_segment_pairs` (new view): each pair of a vehicle's consecutive arrivals on one route and direction at stations adjacent on a selected pattern, on the same trip or not, with the flags below.
- `segment_travel_times` keeps the pairs on one trip and the pairs `linked_by_departure`: the trip_id changes and silver has a departure from the from station between the two arrivals. New columns: `to_trip_id`, `linked_by_departure`, `from_pattern_origin`, `start_hold_status`, `from_holding_point`, `implausible_duration` and `overtaken_by`. `from_trip_start` keeps its meaning.
- `in_baseline` leaves out `coupled_duplicate`, `from_pattern_origin`, `from_holding_point` and `implausible_duration`. It used to leave out `coupled_duplicate` and `from_trip_start`.
- `trip_start_holds` (new mart): the hold check, one row per station pair with trip starts away from a pattern origin.
- `baseline_segment_travel_times` has `n_linked` and `n_trip_start`. `gold_quality` has `pairs_linked_by_departure`, a count for each new flag, and `held_pairs`.
- `scripts/trip_change_check.py` reruns the 12-03 analysis and the two threshold checks below: `python -m scripts.trip_change_check > report.md`, about 25 s, most of it the bronze replay. It rebuilds the old segment rules in its own SQL, so its numbers for the 12-03 entry don't move with gold.

### Holds, compared per station pair

The 12-03 entry found holding points by comparing the p90 of trip starts with the *median* of the same segment's mid-trip runs (+39 to +185 s). That counts the segment's normal tail as hold. Compared like for like on each station pair:
- A run's excess is its travel_s minus the median of the pair's mid-trip runs in the same hour of week. Starts happen at other hours than most mid-trip runs.
- The check is the p90 of the starts' excess minus the p90 of the mid-trip runs' excess.

The seven highest of the 28 pairs with at least 20 hour-matched starts and 20 mid-trip runs:

| from | to | line | hour-matched starts (same trip) | start excess p90, s | mid-trip excess p90, s | difference, s (same-trip starts) | raw p90 difference, s | noise p99, s |
|---|---|---|---|---|---|---|---|---|
| Lechmere | Science Park/West End | Green-E westbound | 21 (21) | +89 | +24 | +65 (+65) | +64.7 | +133 |
| Park Street | Boylston | Green-C westbound | 286 (266) | +117.5 | +52.8 | +64.7 (+52.5) | -0.5 | +41.2 |
| Park Street | Boylston | Green-B westbound | 282 (260) | +118.9 | +68.5 | +50.4 (+74.6) | +11.6 | +33.5 |
| Quincy Adams | Quincy Center | Red northbound | 143 (142) | +53.8 | +18 | +35.8 (+30.9) | +30.9 | +9.1 |
| Woodland | Waban | Green-D eastbound | 261 (253) | +43 | +11.4 | +31.6 (+33.2) | +15.4 | +4.1 |
| Kenmore | Hynes Convention Center | Green-B eastbound | 99 (99) | +167 | +141.5 | +25.5 (+25.5) | +9.8 | +60.9 |
| Lechmere | Science Park/West End | Green-D westbound | 210 (208) | +35.1 | +10.8 | +24.3 (+23.6) | +17.1 | +12.8 |

- **Park Street is a holding point on Green-B and C westbound.** Raw p90 against raw p90 hides it (+11.6 and -0.5 s), because mid-trip runs from Park Street to Boylston have a long tail of their own.
- **Kenmore (Green-B eastbound) and Lechmere (Green-D) are not.** Mid-trip runs from Kenmore to Hynes have a long tail too (+141.5 s against the starts' +167 s), and the Green-D starts at Lechmere are 24 s over their mid-trip runs. The 12-03 entry called both holding points.
- **Threshold.** Held pairs come out at +50.4 s or more and the others at +35.8 s or less; with same-trip starts only, +52.5 and +33.2 s. So `hold_excess_s` is 40 s, and `hold_min_starts` and `hold_min_mid` are 20.
- **Noise.** The noise column is the same difference when the starts are drawn from the pair's own mid-trip runs: 1,000 draws of as many runs as the pair has hour-matched starts. Both Park Street pairs are well outside it. Lechmere on Green-E is inside it (+65 against +133 s, on 21 starts). The rule holds it, but on very few starts.

Held: 3 pairs and 720 starts in the pool, 675 of them on one trip. `from_holding_point` marks 722 segments (2 more are coupled duplicates). All are out of the baseline.

The rest stay in the baseline. `segments_start_unchecked` counts the starts the check can't decide: 2,457, of which 38 are coupled duplicates and the other 2,419 are in the baseline.
- 154 pairs with fewer than 20 hour-matched starts, 686 starts in the pool. Against the pair's mid-trip median over all hours they look like running segments: excess p50 +1 s, p90 +36.5 s, 19 over +120 s and 5 over +300 s (Government Center to State on Blue twice, Newton Centre to Chestnut Hill on Green-D twice, Fields Corner to Savin Hill on Red).
- 3 pairs with no mid-trip runs at all, 1,733 starts: Ball Square to Magoun Square, Englewood Avenue to Dean Road and South Street to Chestnut Hill Avenue, always the first segment of a trip. They have a baseline now, which is why the start rule goes by pattern.
- 6 coupled duplicates whose pair has no start in the pool (`no_pool_starts`).

### Duration bound: 3,600 s

- Segments on one trip never take more than 2,478 s. Away from a pattern origin, the longest segment under an hour takes 2,015 s and the shortest over it 25,350 s.
- So `max_segment_s` at 3,600 s sits in an empty stretch, 1.8 times the longest delay below it.
- Overtaking check on every segment over the bound: another vehicle, not a coupled duplicate, runs the same pair that day, arriving at the from station later and at the to station earlier. All 12 are overtaken, 1 to 46 times, so the trains were parked. All 12 are linked: 11 from Riverside to Woodland (an origin, out of the baseline anyway) and G-10010 from Museum of Fine Arts to Northeastern on 12-01 (25,350 s, overtaken 46 times).
- None of the 12 segments away from an origin from 1,200 to 3,600 s is overtaken. That only means something if another train ran the pair meanwhile, so the script also counts the runs that started during each one.
  - In 6, another train started the pair behind it and didn't pass it, so the line was held up: 3 trains from Hynes to Kenmore on Green-C and D on 12-02 around 07:45 (a Green-B train took 1,437 s there at the same time), 2 from South Station to Broadway just after midnight at the end of 12-01, and Harvard to Central on 11-30 (1,366 s).
  - In the other 6, no other train ran the pair meanwhile, so the check says nothing: the Green-B train at Hynes, Maverick to Airport (Blue, Saturday 18:25), Mattapan both ways late on 11-28, JFK/UMass to North Quincy (Red, Sunday 07:43) and Government Center to State (Blue, 12-02).
  - That last one is not a delay. B-548CF5E5 leaves Bowdoin at 04:51 and waits at Government Center from 04:52 to 05:25, before the first trip of the day. Its first arrival on the trip is at Government Center, one station from the origin, so it is a trip start the hold check can't decide (7 starts). Its 2,015 s to State is in the baseline, the only sample of the Wednesday 04:00 cell.

### Build and checks

`dbt build --project-dir gold --profiles-dir gold`: 3.1 s, 9 Parquet marts, 13 views and 126 tests (10 hand-checked), all pass. A second build gives byte-identical Parquet for all 9 marts.

| | main (12-03) | now |
|---|---|---|
| segments | 180,324 | 182,375 |
| linked by a departure | | 2,051 |
| from a pattern origin | | 6,908 |
| trip starts | 12,721 | 13,974 |
| from a holding point | | 722 |
| implausible (all overtaken) | | 12 |
| baseline samples | 167,549 | 174,634 |
| baseline cells | 26,226 | 26,738 |
| segments with a baseline | 264 | 266 |

Built one change at a time: the pattern rule adds 6,584 samples and drops 3, the link adds 1,225, the bound drops 1 (G-10010; the 11 from Riverside were out already) and the hold rule drops 720. 167,549 + 6,584 - 3 + 1,225 - 1 - 720 = 174,634.

Checks:
- Baseline samples equal the `in_baseline` rows. No `in_baseline` row is a pattern origin, a holding point, a coupled duplicate or implausible.
- `trip_start_holds` equals the script's hold check on all 185 pairs: counts, difference and status.
- `held_pairs` equals the held rows of `trip_start_holds` on every day.
- `gold_quality_adds_up` checks `pairs_same_trip + pairs_linked_by_departure = segments + pairs_not_adjacent`.
- Two new hand-checked cases on 11-30: R-548CDFBC linked from Shawmut to Ashmont (143 s), and G-10028 starting its trip at Park Street, 167 s to Boylston with 97 s of waiting, held and out of the baseline.
- The script reproduces every number of the 12-03 entry. Two sentences there had a number wrong, both corrected in place: "It adds 6,581 baseline samples" is the net (the pattern rule adds 6,584 and loses 3), and a departure of any trip adds 835 pairs over the to-arrival rule, not 798 (the 37 with a third trip_id were left out).

**Open.**
- The thresholds rest on 5 days, each a different weekday, and the gap is narrow: 40 s is 4 s above Quincy Adams. Check `hold_excess_s` and both minimums again with 3 weeks of data or more.
- The held set is recomputed on every build. More days can change it, and the Park Street hand-checked case with it.
- A trip start the hold check can't decide is bounded only by `max_segment_s`, so a train parked one station from an origin before its first trip gets into the baseline (B-548CF5E5 above). A bound per pair, against the pair's mid-trip median, would catch it. Not done: it needs its own threshold check.

## 2026-12-03: ADDED trips, trip id changes and trip-start segments

A read-only check, with no code changes. The question is whether gold should link segments across a trip_id change and decide trip starts by pattern.

**Method.**
- The gold numbers come from the 11-28 to 12-02 build on main.
- For chain breaks, a scratch script replayed silver in memory: a subclass of `VehicleTracker` that logs each `trip_change` break and keeps the new visit to read its arrival status at the end of the day.
- Its events and chain-break counts equal the stored quality files on all 7 days.
- Nothing under `data/` was written.

**ADDED trips.** Trips MBTA adds in real time (`ADDED-*`) carry 15,245 of the 197,781 arrivals (7.7%).
- **Green:** most ADDED trip_ids cover one station. The median is 1 arrival per trip_id; 1,436 of the 2,032 Green ADDED trip_ids have a single arrival.
- **Red, Orange and Blue:** ADDED trips are whole trips (median 16, 18 and 12 arrivals). Red has the most: 5,997 arrivals, 18% of Red.

Silver handles a trip change in one of two ways (ADR 0001):
- **At a stop (rule 3).** The visit goes on, the arrival keeps the old trip_id and the departure carries the new one. Nothing is lost. This happens 2,653 to 4,443 times a day (`in_place.trip_changed`).
- **Between two stops (rule 7).** This is a chain break: no departure from the old stop, and no arrival at the new one if the vehicle is already STOPPED_AT when first seen there.

### 1. The 2,358 adjacent pairs dropped for a trip change

2,103 of them (89%) involve an ADDED trip: 1,155 from an ADDED trip, 748 to one, 200 both. 255 are scheduled to scheduled.

For each pair, I looked for a silver departure from the from-station (any stop_id of that parent station) between the two arrivals.

| silver departure between the arrivals | pairs | ADDED |
|---|---|---|
| carries the to-arrival's trip_id | 1,216 | 1,074 |
| carries the from-arrival's trip_id | 798 | 703 |
| carries a third trip_id | 37 | 29 |
| none: a trip_change chain break between the stops | 229 | 222 |
| none: other (the vehicle dropped out of the feed and came back) | 78 | 75 |

So the departure carries the to-arrival's trip_id in only half the pairs (1,216). The 798 where it carries the from-arrival's trip are just as continuous. Silver only emits a departure when no chain break happened, so the vehicle's first report heading for the next stop still had the old trip, and the trip changed at the to-station before the STOPPED_AT report.

A departure exists in 2,051 pairs (87%). 815 of all pairs start at a pattern's first station: 617 at Government Center on Green-B and C, 85 at Riverside (p50 718 s), 47 at Mattapan and 19 at Braintree.

Travel time against the median of the same segment's mid-trip runs, for pairs not at a pattern origin:

| pairs | n | excess p50, s | excess p90, s | over +60 s | over +300 s |
|---|---|---|---|---|---|
| departure with the to-arrival's trip | 433 | +2 | +60 | 43 | 2 |
| departure with the from-arrival's trip | 781 | 0 | +47 | 60 | 7 |
| departure with a third trip | 34 | -4 | +5 | 1 | 1 |
| no departure, chain break | 224 | +1 | +45 | 18 | 1 |
| mid-trip segments, for reference | 167,549 | 0 | +32 | 8,354 (5.0%) | 478 (0.29%) |

Linked pairs look like running segments with a somewhat heavier tail: 8 to 10% are more than 60 s over the median, against 5%. An in-place trip change often comes with a hold. The worst case is G-10010 on 12-01: it arrives at Museum of Fine Arts on trip 77745479 and reaches Northeastern on an ADDED trip 25,350 s later, parked in between.

### 2. Segments kept out of the baseline by from_trip_start

12,721 segments start a trip:
- 6,102 at the first station of a selected pattern (301 of them ADDED).
- 6,619 elsewhere (846 ADDED, 35 also coupled duplicates). Only 3 segments at a pattern origin are not trip starts (Government Center to Park Street, Green-C).

The 6,619 against the mid-trip median of the same segment (4,880 have one):

| trip starts not at a pattern origin | n (with a mid-trip median) | excess p50, s | excess p90, s | share over +60 s | over +300 s |
|---|---|---|---|---|---|
| scheduled | 5,752 (4,102) | 0 | +38.5 | 7.1% | 15 |
| ADDED | 832 (778) | +2 | +66 | 11.3% | 6 |
| mid-trip segments, for reference | 167,549 | 0 | +32 | 5.0% | 478 |

- **Segments with no mid-trip runs.** 1,704 have no mid-trip runs to compare with. These are three segments that are always the first segment of a trip: Ball Square to Magoun Square (Green-E westbound, 586), Englewood Avenue to Dean Road (Green-C eastbound, 568) and South Street to Chestnut Hill Avenue (Green-B eastbound, 550).
  - Their terminals turn around in place: every arrival at Medford/Tufts is direction 1 and every departure direction 0, and the same holds at Cleveland Circle and Boston College.
  - So each new trip's first arrival is one station out, after the layover. These segments carry no layover, but today they have no baseline at all.
- **Holding points.** Most trip starts away from an origin look like ordinary runs. Where trips start at a holding point they don't:

| holding point | starts | over +120 s | excess p90 |
|---|---|---|---|
| Park Street, Green-B westbound | 318 | 39 | +146 s |
| Park Street, Green-C westbound | 333 | 39 | +134 s |
| Kenmore, Green-B eastbound | 99 | 21 | +185 s |
| Lechmere, Green-D | 465 | 20 | +39 s |

### 3. Chain breaks from trip changes on ADDED trips

Complete days:

| day | trip_change breaks | involving ADDED | ADDED, same route and direction | no arrival after an ADDED break | of those, same route and direction | no arrival after a scheduled-only break |
|---|---|---|---|---|---|---|
| Sat 11-28 | 943 | 371 | 85 | 47 | 2 | 175 |
| Sun 11-29 | 880 | 317 | 47 | 48 | 5 | 164 |
| Mon 11-30 | 1,330 | 493 | 93 | 115 | 22 | 287 |
| Tue 12-01 | 1,349 | 589 | 88 | 133 | 12 | 257 |
| Wed 12-02 | 1,403 | 564 | 96 | 157 | 37 | 287 |
| total | 5,905 | 2,334 | 409 | 500 | 78 | 1,170 |

Over all 7 days, 2,642 trip_change breaks involve an ADDED trip.
- **Most are turnarounds.** 1,925 of the 2,334 on complete days change route or direction too: a turnaround where one side is ADDED. Scheduled trips lose arrivals the same way at terminals (234 a day).
- **Cost.** ADDED trip changes cost about 100 arrivals a day out of about 39,600 (0.25%). Most of these are the first arrival of a trip after a turnaround. Mid-line trip changes on ADDED trips cost about 16 a day (0.04%), 46 of the 78 on Green-D.
- **Departures.** Every one of these breaks also loses the departure from the old stop (about 467 a day), which gold does not use.

ADDED trips mostly change trip_id while the vehicle is at a stop, which silver handles without a break.

### Both changes together

A replay of the segment baseline with both changes, linking by any departure and excluding only segments from a pattern origin:

| | samples | cells | segments |
|---|---|---|---|
| now | 167,549 | 26,226 | 264 |
| pattern-based start rule | 174,130 | 26,728 | 266 |
| pattern rule and departure link | 175,355 | 26,770 | 266 |

The pattern rule gives Ball Square to Magoun Square, Englewood Avenue to Dean Road and South Street to Chestnut Hill Avenue their first baseline. It drops Government Center to Park Street on Green-C (3 samples).

Of the 26,223 cells in both baselines, 447 move their p50 by more than 10 s, nearly all thin ones:
- In the 20,453 cells that had n >= 5, 38 go up and 45 down by more than 10 s, and only 7 move by more than 30 s.
- 5 of those 7 go up: starts at Kenmore (Green-B and C eastbound to Hynes), Lechmere (Green-E) and Fields Corner.
- In thin cells (n < 5) moves of more than 30 s are mostly down (72 down, 28 up), toward the medians around them.

### Recommendation

**Pattern-based from_trip_start: do it.** Exclude segments whose from station is the first station of a selected pattern instead of the first arrival of a trip.
- It adds 6,584 baseline samples (3.9%) and three segments that have no baseline today. (Corrected on 2026-12-07: this said 6,581, which is the net.)
- It loses 3 samples.
- Away from the holding points, the samples it adds look like running segments.
- The cost is known: trip starts at Park Street (Green-B and C westbound), Kenmore (Green-B eastbound) and Lechmere bring their holds in. That moves 5 robust cells by more than 30 s.
- Keep `from_trip_start` as a column next to the new flag, so those starts can still be filtered.

**Departure link: worth doing, but link on whether a departure exists, not on its trip_id.**
- Requiring the departure to carry the to-arrival's trip_id recovers 1,216 of the 2,358 pairs. A departure of any trip recovers 2,051, and the 835 extra pairs are as clean as the rest. (Corrected on 2026-12-07: this said 798, which leaves out the 37 with a third trip_id.)
- It uses the departure only as evidence that silver saw continuous movement, never its time, so gold still measures arrivals only.
- The gain is small, 1,225 baseline samples (0.7%), and comes with a heavier tail and the odd parked vehicle. So mark linked segments (`linked_by` = same_trip or departure) and do it after the start rule.
- Pairs with no departure stay out: the 229 chain breaks look clean too, but there's no evidence of continuity.

**Silver: no change for ADDED trips.** Trip changes on ADDED trips cost about 16 arrivals a day mid-line.

**Not covered here.** Both changes would be gold only: `int_vehicle_steps`, `segment_travel_times` and the ADR 0003 decision 6 text, plus fixtures for an in-place trip change and a trip start one station out from a terminal.

## 2026-12-03: gold metrics, first build

Gold is a dbt project (`gold/`, dbt-core 1.12, dbt-duckdb 1.11) over silver and the reference tables. The decisions are in `docs/decisions/0003-gold-arrival-times-and-metrics.md`, numbered as in the model comments.

**Run.** `dbt build --project-dir gold --profiles-dir gold` from the repo root.
- 2.6 s for the whole build: 8 Parquet marts, 12 views and 120 tests (8 of them hand-checked against silver).
- A second build gives byte-identical Parquet for all 8 marts.
- Every service date uses snapshot `2026-12-04_winter-2027-...`.
- 11-27 and 12-03 are partial and left out. 11-28 to 12-02 are all in the baseline: no holiday and no modified service yet.

| mart | rows |
|---|---|
| service_days | 7 |
| station_arrivals | 197,781 |
| headways | 195,666 |
| coupled_pairs | 227 |
| segment_travel_times | 180,324 |
| baseline_station_headways | 32,384 |
| baseline_segment_travel_times | 26,226 |
| gold_quality | 7 |

**Cross-checks against silver, by direct query:**
- Every silver arrival on a complete day is in station_arrivals once (197,781 of 197,781), with `arrival_time` = `event_time`, or `prev_time` when inferred.
- headways, segments and coupled_pairs row counts equal the gold_quality sums.
- The baselines draw on exactly the rows marked `in_baseline` (195,402 headways, 167,549 segments). None of those is spans_excluded, a coupled duplicate or a trip start.
- Silver, ingest, the Dockerfile and compose have no diff against main.

**gold_quality**, complete days:

| day | arrivals | inferred | repeat | trunk only | off pattern | off branch | headways | coupled dropped | not persistent | spans excluded | segments | not adjacent | trip changed | trip start |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Sat 11-28 | 35,042 | 83 | 5 | 12 | 0 | 16 | 34,603 | 83 | 2 | 24 | 31,968 | 466 | 480 | 2,211 |
| Sun 11-29 | 31,639 | 59 | 3 | 25 | 6 | 4 | 31,269 | 9 | 0 | 50 | 28,941 | 407 | 359 | 2,001 |
| Mon 11-30 | 43,519 | 128 | 25 | 72 | 17 | 11 | 43,058 | 12 | 10 | 140 | 39,681 | 561 | 482 | 2,838 |
| Tue 12-01 | 43,664 | 117 | 10 | 32 | 6 | 0 | 43,242 | 50 | 14 | 28 | 39,746 | 552 | 575 | 2,827 |
| Wed 12-02 | 43,917 | 196 | 7 | 11 | 5 | 2 | 43,494 | 73 | 12 | 22 | 39,988 | 585 | 462 | 2,844 |

The columns:
- **Arrival causes.** "Repeat" to "off branch" are the arrivals left out of headways, each counted once.
- **No conflict arrivals.** No trip has stations that fit no Red pattern, so there were no `conflict` arrivals.
- **Off pattern.** 34 arrivals in total: Green trips on the atypical routings from the GTFS entry below.
- **Off branch.** 33 arrivals, nearly all Green-C on the same stretch (Haymarket, North Station, Science Park, Gilman Square).
- **Repeats.** 50, mostly Park Street berth moves.

**Coupled trains.** 227 arrivals dropped by the 10 s rule, all on Green:

| route | dropped | not persistent |
|---|---|---|
| Green-B | 63 | 5 |
| Green-C | 9 | 0 |
| Green-D | 95 | 26 |
| Green-E | 60 | 7 |

How the drops were checked:
- **Confirmed: 189.** 19 share a trip_id, 127 are together at the dropped vehicle's next station, 43 at its previous one.
- **Not persistent: 38.**
  - 32 are apart: in 18 of them the kept vehicle is never at either neighbouring station; in 14 it is there but more than 10 s off.
  - 6 have no other arrival that day: G-10193 and G-10194 at Lechmere (11-28), G-10120 and G-10121 at South Street (11-30), and 4 on Green-D on 12-02, among them G-10164 and G-10165 at Riverside 0 s apart.
- **Examples of apart:**
  - G-10238 and G-10239, 1 s apart at Brookline Village on 11-30, are 9,647 s apart at Fenway.
  - G-10040 and G-10158 at Reservoir (11-30) are 79 s apart at Chestnut Hill and 100 s at Beaconsfield.
  - G-10234 and G-10046 at Park Street (11-30) are 99 s apart at Boylston.

  These look like two trains that met at a station, not one train. The rule still drops them, so each such headway is about one train too long. They are not flagged yet.

What broke: the first version of the check followed the trip, not the vehicle, and only 109 of 227 passed. 208 of the 227 pairs involve `ADDED-*` trips, whose trip_id changes at nearly every station. G-10160 and G-10156 arrive together at 13 stations on 11-28 and still failed, because each trip had one station. Following the vehicle's next and previous arrival fixed it.

**spans_excluded.**
- 264 headways, all Red, because Red is the only route with two branches: Red-1-0 76, Red-3-0 76, Red-1-1 56, Red-3-1 56.
- Their p50 is 1,142.5 s, against 675 s for the other Red headways.
- They come from 21 trunk-only trip runs with 152 arrivals: 8 are `ADDED-*`, and 4 have one station.

Example, hand-checked: R-548CF0EB on trip 77871064 reaches Park Street southbound at 12:06:26 UTC on 11-30. It falls between the Ashmont trains at 11:57:49 and 12:16:50, so that headway is 1,141 s, and between the Braintree trains at 12:02:20 and 12:13:45, 685 s.

GTFS `trips.txt` lists 77871064 as Red-1-0, so it was an Ashmont train. Of the 21 trunk-only runs, 13 have a scheduled trip_id with a pattern. On the 1,118 resolved Red trips that are in the schedule, the schedule's pattern agrees with the station-based branch every time. So the schedule could resolve most of these.

**Segments.**
- 182,895 consecutive same-trip pairs. 2,571 are not adjacent on a pattern: 2,521 skip a pattern station and 50 have an end off the patterns.
- The skips are almost all pattern stations silver never records:
  - Symphony has no arrivals on any day, so Prudential to Northeastern breaks in both directions (1,131 pairs).
  - Hawes Street and Summit Avenue only ever get Green-C arrivals in one direction. Eastbound, Kent Street to Saint Mary's Street (585) and Brandon Hall to Coolidge Corner (582) break on nearly every trip.
  - Fenway is missing 120 times on Green-D westbound.

  None of these segments get measured at all. Fixing it needs a rule for stations a route never stops at, or silver filling passed stops.
- Another 2,358 adjacent pairs change trip_id between the two stations, nearly all `ADDED-*`. Their p50 is normal (about 100 to 175 s on Green), but the tail runs to hours, since a vehicle can park and start a new trip later. They are counted, not used.
- Arrival to arrival from a trip's first station includes the layover:
  - Alewife to Davis has a p50 of 489 s, Braintree to Quincy Adams 839.5 s and Oak Grove to Malden Center 480 s.
  - A running segment is about 130 s.
  - Where a trip starts mid-line, the time matches mid-trip runs (Davis to Porter: 132 against 133 s).
- So 12,721 trip-start segments (7%) carry `from_trip_start` and stay out of the baseline. The cost is that origin segments such as Alewife to Davis have no baseline at all.
- 89 segments start at a dropped coupled arrival and are left out too, so a coupled train counts once.

| route | headways p50, s | segments | segments in baseline | segment p50, s |
|---|---|---|---|---|
| Blue | 368 | 19,114 | 17,344 | 108 |
| Green-B | 612 | 23,272 | 21,947 | 123 |
| Green-C | 592.5 | 17,212 | 15,934 | 118 |
| Green-D | 610 | 23,873 | 22,120 | 141 |
| Green-E | 583 | 23,969 | 22,468 | 124 |
| Mattapan | 667 | 7,085 | 5,934 | 80 |
| Orange | 337 | 35,122 | 33,137 | 95 |
| Red | 677 | 30,677 | 28,665 | 139 |

The segment p50 is over the baseline rows. Red's headway p50 is per branch.

**Baseline coverage.** Five complete days, each a different weekday, so every cell has `n_days` 1 and covers one hour of one day.

| baseline | cells | keys | hours of week | median n | n = 1 | n < 5 | n >= 10 |
|---|---|---|---|---|---|---|---|
| station headways | 32,384 | 325 | 110 | 6 | 924 | 7,306 | 2,688 |
| segment travel times | 26,226 | 264 | 111 | 6 | 963 | 5,773 | 3,638 |

The keys are station, route, direction and branch for headways, and route, direction and segment for segments. The 110 and 111 hours of week cover Saturday to Wednesday, about 22 service hours a day.

**Other surprises.**
- The shortest headway left is 11 s (Green-D). 138 headways on all routes are 60 s or less: Green 116, Orange 8, Mattapan 6, Blue 4, Red 4. On Green these are probably two trains at one platform; on the other lines they need a look.
- On 11-30, 10 of the 12 coupled drops are not persistent. On 11-28 only 2 of 83 are, and 76 of those 83 involve `ADDED-*` trips. On 11-30 the drops look more like two trains meeting by chance than coupled cars.

**Open.**
- Resolve trunk-only Red trains from GTFS `trips.txt` (needs a trips reference table). That would cover 13 of the 21 runs and clear most spans_excluded headways.
- Decide whether to flag the headway after a coupled drop that is not persistent, the same way as spans_excluded.
- Segments across a trip_id change on `ADDED-*` trips, with a guard against layovers.
- Segments over pattern stations that silver never records (Symphony, and Hawes Street and Summit Avenue eastbound).
- Look at the 22 headways of 60 s or less on Orange, Mattapan, Blue and Red.

## 2026-12-03: GTFS reference tables, and how silver maps onto them

First GTFS static snapshot, the two reference tables built from it, and their coverage of silver. Which snapshot a service date uses is in `docs/decisions/0002-gtfs-snapshot-per-service-date.md`.

**Snapshot.** `python -m processing.gtfs_snapshots fetch`, run at 20:00 Boston on 12-03.
- It is named `2026-12-04_winter-2027-2026-12-03t14-41-27-00-00-version-d`. The fetch date in the name is UTC.
- feed_version "Winter 2027, 2026-12-03T14:41:27+00:00, version D", feed dates 2026-11-26 to 2027-04-03.
- 41.9 MB, Last-Modified Thu, 03 Dec 2026 21:01:12 GMT, sha256 `9a71635b9d76...`.
- The fetch took 11.2 s with a 34 MB peak, fine for the VM. A second fetch got a 304 and kept nothing.
- MBTA's archive index already lists this version with the same dates. The version before it (published 12-01) is listed as 11-24 to 11-25. So feeds start about a week before they are published, and the archive gives each one the days up to the next start.

**Tables.** `python -m processing.gtfs_tables --all` takes 1.9 s with a 73 MB peak, and a second build gives byte-identical files.
- **stops.** 10,353 rows:
  - 7,777 stops and platforms (location_type 0)
  - 275 stations
  - 344 entrances
  - 1,957 nodes inside stations
- **Track ids.** All 10 track ids silver has seen are ordinary stops with a parent: `Alewife-01/02`, `Braintree-01/02`, `Forest Hills-01/02`, `Oak Grove-01/02`, `Union Square-01/02`, with platform_name `Track 1` or `Track 2`. So is `Government Center-Brattle` (platform_name `Loop Platform`).
- **route_stop_order.** 18 patterns, all typicality 1 and also canonical:
  - Red has 4: Ashmont and Braintree in each direction.
  - Every other route has one per direction.
  - 17 typicality 3 patterns were left out: short turns, and Green runs to or from Medford/Tufts outside the typical pattern.
  - Every pattern starts and ends at the stations its name gives, and none passes a station twice.
  - The quality file shows no missing representative trips and no stops without a parent.

**Coverage.** `python -m scripts.gtfs_coverage`. Every service date picks this snapshot.

| service date | stop_ids mapped | rows mapped | rows on a pattern |
|---|---|---|---|
| 11-27 | 269/269 | 13,825/13,825 | 13,825 (100%) |
| 11-28 | 269/269 | 69,491/69,491 | 69,457 (99.95%) |
| 11-29 | 269/269 | 62,756/62,756 | 62,740 (99.97%) |
| 11-30 | 269/269 | 86,353/86,353 | 86,297 (99.94%) |
| 12-01 | 269/269 | 86,581/86,581 | 86,570 (99.99%) |
| 12-02 | 270/270 | 87,082/87,082 | 87,070 (99.99%) |
| 12-03 | 269/269 | 36,209/36,209 | 36,175 (99.91%) |
| all | 270/270 | 442,297/442,297 | 442,134 (99.96%) |

Every silver stop_id and every row maps to a parent station, so there is nothing to list as unmapped. The tests cover that path with a made-up stop_id.

"On a pattern" means the row's parent station is on a selected pattern of the same route and direction. The 163 rows that are not fall into 31 groups:
- **Green-C, 124 rows:** Haymarket to Medford/Tufts, both directions. These are C trips running past Government Center, 1 to 3 a day.
  - Some are the early runs that MBTA lists as atypical patterns, at 05:38 to 06:18 on 11-28, 11-30 and 12-03.
  - Others ran in the middle of the day, for example from 13:47 to 20:17 on 11-29.
- **Green-B, 22 rows:** the same stretch, Haymarket to Lechmere.
- **Green-D, 16 rows:**
  - 15 at the Medford branch stations beyond Lechmere.
  - 1 arrival at Longwood Medical Area, an E branch station (G-10074, 12-02, 06:53).
- **Green-E, 1 row:** at `Union Square-02`.

**What this means for gold.** Joining on parent station works for every silver row. The typical patterns give a stop order for 99.96% of rows. The rest are Green trips on atypical routings, which would need the typicality 3 patterns; those are not kept yet. Whether gold keeps them or drops those rows is open.

**Open.**
- Set up the daily cron fetch on the VM.
- Gold has to record the snapshot id it used for each service date.

## 2026-12-03: silver stop events, first full run

`python -m processing.build_silver --all` over everything in bronze: 7 service days, from
Friday 11-27 at 21:54 (when collection started) to Thursday 12-03 at 14:01, Boston time. The
rules are in `docs/decisions/0001-silver-stop-events.md`, numbered as in the code.

24.6 s for all 7 days (about 5 s for a weekday of 415k bronze lines), about 290 MB peak memory,
10 MB of Parquet. A second build gives byte-identical files. 442,297 rows, no duplicate keys.

| service date | arrivals | inferred | departures | rows with visit_index 1 | repeats suppressed | complete |
|---|---|---|---|---|---|---|
| Fri 11-27 (from 21:54) | 6,965 | 13 | 6,860 | 98 | 0 | no |
| Sat 11-28 | 35,042 | 83 | 34,449 | 142 | 8 | yes |
| Sun 11-29 | 31,639 | 59 | 31,117 | 52 | 2 | yes |
| Mon 11-30 | 43,519 | 128 | 42,834 | 27 | 7 | yes |
| Tue 12-01 | 43,664 | 117 | 42,917 | 54 | 15 | yes |
| Wed 12-02 | 43,917 | 196 | 43,165 | 36 | 9 | yes |
| Thu 12-03 (to 14:01) | 18,283 | 51 | 17,926 | 5 | 6 | no |

Arrivals include the inferred ones. Complete days only, 11-28 to 12-02:

| route | arrivals | inferred | departures |
|---|---|---|---|
| Blue | 20,922 | 2 | 19,168 |
| Green-B | 25,042 | 73 | 24,330 |
| Green-C | 20,150 | 91 | 19,219 |
| Green-D | 26,544 | 299 | 26,577 |
| Green-E | 26,835 | 101 | 27,108 |
| Mattapan | 8,302 | 2 | 7,735 |
| Orange | 37,122 | 9 | 37,584 |
| Red | 32,864 | 6 | 32,761 |

Counters over all 7 days, from the quality files:

- Chain breaks: 6,639 trip changes, 5,188 sequence not going up, 96 relocations.
- Candidates: 220,141 confirmed by time, 11,082 by a further stop, 2,413 cancelled as flips.
  893 were discarded at a final remove and 57 at the end of the window (all on 12-03, where
  bronze stops mid-day).
- Removes: 7,405 bridged, 1,415 expired, 1,708 not back, 2 stale. The removes entry below has
  1,401 and 1,720; it was measured before the day boundary moved to 04:00.
- 7,897 arrivals can't be known: the visit's first observation is already STOPPED_AT after a
  first sighting or a chain break.
- In place: 22,768 trip changes, 5,028 renumberings. 4,274 rows with no stop. One clamped
  `updated_at`.

### Revisits and repeats (rule 12)

The plan keyed events on (vehicle, trip, stop, event type) and suppressed any second event.
The first full run suppressed 438. By the number of other stops the vehicle was confirmed at
between the kept row and the repeat:

| other stops in between | repeats |
|---|---|
| 0 | 48 |
| 1 | 18 |
| 2 to 4 | 23 |
| 5 or more | 349 |

The ones with 5 or more are round trips that keep their trip id, on Green (243), Mattapan (92)
and Blue (14), mostly late at night. Those are real visits, so the key got a `visit_index` and
`REVISIT_MIN_STOPS = 2` splits repeats from revisits. It took three tries to number them right:

- First I numbered visits per (vehicle, stop) over the whole day. That made every trip through
  a stop a revisit: 188,428 of them, index up to 45. visit_index is now relative to the trip.
- Numbering each event type separately let a revisit's arrival and departure get different
  indexes when the first visit had no arrival (first seen STOPPED_AT). Joining arrivals to
  departures then gave 11 negative dwells. Now a visit is numbered once, at its first event.
- Tracing the long repeats that were left turned up 7 that weren't flips. G-10084 on 12-01
  passed 70158 on trip 77745411 at 23:35, ran trip 77745213 and a string of `ADDED-` trips,
  came back to 70158 at 01:16 on an `ADDED-` trip, and the feed switched it back to 77745411 in
  place before it left. The arrival was numbered under the `ADDED-` trip, the departure took
  that index, and it collided with the 23:35 departure. Now a visit is numbered under each trip
  id it carries. That brought back 7 departures, all on Green and Mattapan, 21 min to 1 h 48 min
  after the first pass. It also dropped the highest visit_index from 5 to 1: Mattapan trip ids
  flip between a visit's arrival and its departure, and the old numbering leaked one trip's
  count into the other's.

Final: 414 rows with visit_index 1 (Green 268, Mattapan 118, Blue 20, Red 5, Orange 3), 246
of them between 22:00 and 03:00. 47 repeats suppressed, 45 after a sequence_not_up break and
2 after a trip change. 46 come within 10 minutes of the kept row. The other is R-548CF860 at
Alewife-02 on 12-01: the feed had it leave at 18:51, it was back at Alewife-02 later, and it
left for real at about 19:10 (Davis at 19:12). A typical one is R-548CF608 at Alewife-01 on
12-01: departure kept at 09:53:00, repeat at 09:55:11. These are long flips, and the kept
departure is the early, wrong one. Keeping the later one would mean retracting a row or holding
departures longer. Not done.

### Day boundary moved to 04:00

The plan cut service days at 03:00 Boston. The cutoff block (rule 11) showed live service in
the last hour before 03:00 on three nights:

| service date | last event | events 02:00 to 03:00 | vehicles that changed stop |
|---|---|---|---|
| Fri 11-27 | Sat 02:45 | 233 | 13 |
| Sat 11-28 | Sun 02:44 | 252 | 15 |
| Wed 12-02 | Thu 02:18 | 16 | 1 |

Weekend late-night service runs to about 02:45 and the first trains show up between 04:45 and
05:07. 04:00 is inside that gap on every day, and just after the feed's nightly empty reset at
03:59. At 04:00, the last hour (03:00 to 04:00) of every day with a full night in bronze has no
events, no vehicle changing stop and no vehicle still tracked at the cutoff:

| service date | first event | last event | vehicles seen 03:00 to 04:00, none moving |
|---|---|---|---|
| Fri 11-27 | (collection starts 21:54) | Sat 02:45 | 7 |
| Sat 11-28 | 04:53 | Sun 02:44 | 4 |
| Sun 11-29 | 05:07 | Mon 01:53 | 9 |
| Mon 11-30 | 04:45 | Tue 01:53 | 10 |
| Tue 12-01 | 04:45 | Wed 01:50 | 4 |
| Wed 12-02 | 04:48 | Thu 02:18 | 2 |

The first version of the `complete` flag only checked the end of the window, so 11-27 came out
complete although collection started at 21:54. Now a day is complete only if bronze has an
hour before the window starts and one at or after it ends.

### Departure windows cover the dwell

`[prev_time, event_time]` widths in seconds:

| line | arrival p50 | departure p50 | departure p90 |
|---|---|---|---|
| Blue | 18 | 45 | 71 |
| Green | 10 | 44 | 70 |
| Mattapan | 6 | 16 | 65 |
| Orange | 14 | 48 | 69 |
| Red | 25 | 56 | 89 |

Observed arrivals only. An inferred arrival's window runs from the last observation still
heading for the stop to the first one past it: p50 120 s, p90 235 s.

In 93.5% of the 211,686 departures that follow an observed arrival, `prev_time` is the
arrival's `event_time`: silver saw nothing newer at the stop between STOPPED_AT and leaving.
The departure window is about the dwell (p50 46 s, against 48 s from arrival to departure).
Checked against bronze for 12-02, over dwells that showed STOPPED_AT and then moved on to a
higher stop_sequence on the same trip:

| line | dwells | no message after STOPPED_AT | messages, none with a newer updated_at | last message at the stop to first past it, p50 s | STOPPED_AT to first past it, p50 s |
|---|---|---|---|---|---|
| Blue | 4,594 | 99.9% | 0.0% | 45 | 45 |
| Green | 20,265 | 89.2% | 0.4% | 45 | 47 |
| Mattapan | 1,453 | 96.6% | 0.0% | 15 | 15 |
| Orange | 8,599 | 14.2% | 85.7% | 11 | 48 |
| Red | 7,496 | 65.8% | 29.1% | 41 | 59 |
| all | 42,407 | 71.3% | 22.7% | 40 | 48 |

The stream only sends a vehicle when something about it changes, and a standing train mostly
doesn't change. On Orange it keeps sending (mostly occupancy, per the profile) but `updated_at`
stays put. Red has both. So silver can't measure dwell.

Two of my guesses along the way were wrong. I first blamed the wide windows on frozen
`updated_at` (on 12-02 the last observation at the old stop came more than 10 s after its
`updated_at` in 25.6% of departures). That is real, but mostly on Orange and Red; on most
lines there is simply no message. I also guessed the first sign of leaving is often the vehicle
already STOPPED_AT the next stop. It's 1% (412 of about 43,000 departures on 12-02); 53% are
IN_TRANSIT_TO and 46% INCOMING_AT.

### Why so few inferred arrivals

The profile says 9.8% of stop visits never show STOPPED_AT, so I expected about that share of
arrivals to be inferred. Silver infers 647 of 223,029 (0.3%). On 12-02:

- The profile's visit is a run at one (stop_id, trip_id). Counted that way, 5,057 of 51,931
  runs (9.7%) never show STOPPED_AT. Counted per stop_id alone, 1,660 of 47,503 (3.5%). About
  two thirds of them go away once a trip change in place (rule 3) no longer splits a visit.
- Silver has 1,661 never-stopped visits that day: 614 candidates never confirmed (flipped back,
  or the vehicle went away first), 544 left through a chain break, 307 ended with the vehicle
  gone, and 196 left by an ordinary departure. Only those 196 give an inferred arrival.

### Terminals and other gaps

- Blue has 1,754 more arrivals than departures on complete days. Two stops account for 1,731
  of them: the last stop in each direction, 70060 and 70838, with 860 and 871 arrivals on those
  days and no departures. Every line works the same way: the move from the last stop of one
  trip to the first stop of the next is a trip change or a sequence that doesn't go up, so a
  chain break. The end-of-trip platforms (Orange
  70001 and 70036, Red 70061, 70093 and 70105, Mattapan 70275, Green 70107, 70161, 70201 and
  70237) get arrivals and no or almost no departures. Terminal tracks (Forest Hills-01,
  Alewife-02, Oak Grove-02, Union Square-02, Braintree-01 and the rest) get departures and never
  an arrival.
- 78 observed arrivals, 7 inferred ones and 10 departures have a zero-width window: the status
  changed but `updated_at` didn't, and rule 2 keeps the old time.
- Stops a vehicle was never seen at get no events (on Green some stops are skipped in the feed,
  profile section 3).

### Open questions

- Parent stations from GTFS static, to join terminal platforms and tracks into one station.
- Filling skipped stops needs stop order, from GTFS static or from our own history.
- What gold uses for a departure time. `event_time` is the first message showing the train
  gone. On Orange, the `received_at` of the messages during a dwell would narrow the window
  from 48 s to 11 s, if a message with an old `updated_at` means the train was still there. I
  don't know that it does.
- Long flips keep the premature departure (above).

## 2026-12-03: removes get a 30 s grace

The first version of the silver state machine treated every `remove` as final: drop the
vehicle, and a later `add` is a first sighting. On a real day that discarded about 700 pending
departures (12-02), nearly all on Green. So I looked at what removes are.

Re-adds after a remove, service days 11-28 to 12-03 (12-03 partial), by the delay between the
remove and the add, and what changed across it:

| delay | re-adds | same stop, new trip | same stop, same trip | same trip, ahead | new trip, other stop |
|---|---|---|---|---|---|
| up to 10 s | 4,978 | 3,737 | 984 | 50 | 205 |
| 10 to 30 s | 2,312 | 1,363 | 670 | 85 | 194 |
| 30 to 60 s | 508 | 177 | 82 | 32 | 216 |
| 60 to 120 s | 279 | 79 | 13 | 17 | 167 |
| over 120 s | 580 | 33 | 10 | 22 | 509 |

(A handful of "same trip, not ahead" rows are left out: 12 in total.) 84% come back within
30 s, almost always at the same stop, usually with a new trip id. It looks like the feed
reassigns trips on Green by removing the vehicle and adding it back. Past 30 s the mix turns
into "new trip somewhere else", which breaks the chain anyway, so a longer grace buys little.

Rule 9 now: a remove keeps the vehicle's state for `REMOVE_GRACE_S = 30`. Back within that, the
vehicle continues, and the normal rules handle the trip change (same stop: trip change in place;
other stop: chain break). Back later, or never, the remove is final. One guard: a re-add whose
`updated_at` is older than the vehicle's last time is a first sighting even inside the grace
(the parked-vehicle-with-old-fix case from the profile). That only fired twice; the stale
re-adds in the profile mostly come after long removes, which expire anyway.

Over all 7 service days in bronze: 7,405 removes bridged, 1,401 expired, 1,720 not back before a reset or the
end of the window, 2 stale. Pending departures lost to removes went from 3,307 to 892, and
arrivals that can't be known from 8,753 to 7,910.

Green events per service day, before and after:

| service date | arrivals before | after | departures before | after |
|---|---|---|---|---|
| 11-27 (evening) | 3,884 | 3,906 | 3,786 | 3,875 |
| 11-28 | 17,811 | 18,026 | 17,338 | 17,758 |
| 11-29 | 15,678 | 15,787 | 15,262 | 15,621 |
| 11-30 | 21,130 | 21,257 | 20,553 | 21,002 |
| 12-01 | 21,657 | 21,827 | 21,016 | 21,518 |
| 12-02 | 21,407 | 21,538 | 20,725 | 21,210 |
| 12-03 (partial) | 8,897 | 8,988 | 8,604 | 8,823 |

Arrivals include inferred ones. Departures go up 2 to 2.5% a day, arrivals about 0.6 to 1.2%.
That's smaller than I first expected: about 1,870 Green visits ended in a remove on 12-02, but
before the change a re-add at the same stop opened a fresh visit that still departed normally.
What was really lost was the departure pending when the remove came, and the arrival when the
re-add was already STOPPED_AT. Other routes barely move (Red, Orange, Blue and Mattapan have
about 300 removes in 6 days).

## 2026-12-03: thresholds for silver

Two numbers silver needs: how long to wait before believing a stop change (flip-backs), and
what implied speed means "position correction, not travel". Both now come from
`scripts/profile_bronze.py` sections 9 and 10, same data as the profile below.

### Flip-backs

Stop A, then a neighbouring stop B, then A again, on one trip with nothing in between. Time
away = first observation at B to the first one back at A.

| pattern | n | p50 s | p90 s | p95 s | p99 s | max s | over 30 s | over 60 s |
|---|---|---|---|---|---|---|---|---|
| ahead and back | 2,106 | 7 | 17 | 27 | 100 | 747 | 97 | 55 |
| back and ahead | 53 | 18 | 326 | 525 | 674 | 791 | 24 | 16 |

- Ahead and back is the common one: Red 1,564, Orange 500, everything else under 25. Usually a
  single observation at B.
- My first query also counted A, B, A, B as "back and ahead" (the vehicle snaps back to A and
  then really leaves). That doubled the second row with fake long tails, so it is excluded.
- Blue's few flips are slow (p50 46 s, 22 flips). Not enough to set the window from.

`FLIP_WINDOW_S = 60`: covers 2,051 of 2,106 (97.4%). The cost of a longer window in batch is
small (a candidate only waits until the vehicle reaches a further stop or the window passes), so
I went past p95. The 55 longer flips will show up in silver as sequence-drop chain breaks and
duplicate suppressions, which get counted.

### Implied speed

Straight-line distance between the last position at one stop and the first at the next, over
the `updated_at` gap. No skipped stop: p50 2.3 m/s, p99 16 m/s, p99.9 59 m/s. Of 217k
advances, 532 are over 50 m/s.

Most of the fast ones are not relocations. 422 of the 50 to 100 m/s pairs moved less than 200 m,
and on Green B, C and D the distance is the same 177.0 m almost every time, in about 3 s, always
from STOPPED_AT. That's the feed snapping the position between two fixed points, not travel.
Real relocations are kilometres: 121 pairs moved over 2 km at more than 50 m/s, 70 of them at
more than 300 m/s (13 km in 1 s on Green-D is the top).

Rule: relocation if the move is over `MIN_JUMP_M = 1000` and faster than `MAX_SPEED_MPS = 40`
(about 145 km/h, well above any line speed). That flags 148 advances: 83 with no skipped stop,
14 skipping one, 8 skipping two, and 43 of the 387 skipping three or more. 38 of the 148 are on
`ADDED-` trips. Only 6 more advances over 1 km sit between 25 and 40 m/s.

## 2026-12-03: bronze vehicle profile

Before writing silver I wanted real numbers on how the vehicles feed behaves.
Script: `scripts/profile_bronze.py` (DuckDB, deps in `requirements-processing.txt`).

```
pip install -r requirements-processing.txt
python -m scripts.profile_bronze > report.md     # about 5 s and 3 GB RAM on the laptop
```

### Data

- 138 hourly files, 2026-11-28 02:54 UTC to 2026-12-03 19:01 UTC
  (Fri 11-27 21:54 to Thu 12-03 14:01 Boston).
- 2,138,266 lines. 0 malformed, 0 `parse_error`, 0 duplicate `(conn, seq)`, 0 seq gaps inside
  a connection, `received_at` never goes backwards inside a connection. So the collector is
  doing its job.
- 681 vehicles, 2,128,335 vehicle observations (add + update + each entry of a reset).
- 7 connections. Reconnect gaps are 1.7 to 3.1 s, except one of 91 s at 01:46 Boston on 12-03.
  That one matches `READ_TIMEOUT_S = 90`: the feed went quiet overnight and the collector
  reconnected, so nothing was collected for those 91 s. One connection (`98373f47`) lived only 52 s;
  I don't know why and didn't pull the VM logs.

How pairs work in the script: each observation is compared with the same vehicle's previous one.
A pair is "contiguous" only if both are on the same connection, no `remove` came in between, and
no reset in between left the vehicle out. Of 2,127,654 pairs: 2,117,162 contiguous, 9,373 across
a remove, 1,097 across a reconnect, 22 across a reset that dropped the vehicle.

### Calendar

Service date = Boston date with the day starting at 03:00, so late trains stay on their day.

| service date | day | type | events | vehicles | hours |
|---|---|---|---|---|---|
| 2026-11-27 | Fri | holiday | 67,491 | 97 | 6 (evening only) |
| 2026-11-28 | Sat | weekend | 340,231 | 200 | 24 |
| 2026-11-29 | Sun | weekend | 303,518 | 189 | 24 |
| 2026-11-30 | Mon | weekday | 416,101 | 296 | 24 |
| 2026-12-01 | Tue | weekday | 417,660 | 346 | 24 |
| 2026-12-02 | Wed | weekday | 415,174 | 422 | 24 |
| 2026-12-03 | Thu | weekday | 178,091 | 258 | 12 (partial) |

Thanksgiving Day itself (11-26) is not in the data. The only "holiday" hours are the Friday
evening after it. "Weekend/holiday" below is basically the Thanksgiving weekend Saturday and
Sunday, so it says nothing about holiday service proper. The holiday list is a constant in the
script (11-26, 11-27, 12-25, 01-01).

### 1. How often vehicles update

Contiguous add/update pairs, gap in `received_at`. The second pair of columns only counts pairs
where `updated_at` moved forward.

| group | pairs | gap p50 s | gap p95 s | updated_at gap p50 s | updated_at gap p95 s |
|---|---|---|---|---|---|
| all | 2,116,574 | 7.0 | 60.3 | 7.0 | 65.0 |
| weekday | 1,412,875 | 7.2 | 60.4 | 7.0 | 66.0 |
| weekend/holiday | 703,699 | 6.7 | 60.2 | 6.0 | 62.0 |
| Blue | 124,495 | 15.3 | 65.8 | 17.0 | 73.0 |
| Orange | 342,400 | 13.5 | 37.1 | 19.0 | 60.0 |
| Red | 287,731 | 15.6 | 65.0 | 22.0 | 80.0 |
| Green-B | 274,755 | 5.3 | 62.8 | 5.0 | 67.0 |
| Green-C | 180,287 | 5.9 | 64.9 | 6.0 | 73.0 |
| Green-D | 430,720 | 4.7 | 59.3 | 4.0 | 61.0 |
| Green-E | 321,139 | 5.6 | 61.7 | 6.0 | 63.0 |
| Mattapan | 155,047 | 3.6 | 23.2 | 3.0 | 25.0 |

- Heavy rail updates about every 15 s, Green about every 5 s, Mattapan every 3.6 s. p95 is about
  a minute almost everywhere.
- Weekday and weekend cadence are the same for practical purposes.
- 16% of updates repeat the previous `updated_at`: 50% on Orange, 32% on Red, 2 to 8% elsewhere.
  In a 6 hour sample (12-02, 14:00 to 19:59 UTC), about 81% of the repeats on heavy rail only
  changed `carriages` (occupancy). But across all routes about 5,600 repeats were `current_status`
  changes with no new `updated_at`. So silver can't dedupe on `updated_at`, and a status change
  can come with a stale timestamp.

### 2. current_status transitions

Contiguous pairs, reset entries included.

| from | to | n | % | stop changed | trip changed |
|---|---|---|---|---|---|
| INCOMING_AT | INCOMING_AT | 1,022,596 | 48.30 | 326 | 4,161 |
| IN_TRANSIT_TO | IN_TRANSIT_TO | 325,965 | 15.40 | 1,170 | 4,095 |
| INCOMING_AT | STOPPED_AT | 219,492 | 10.37 | 7,955 | 4,913 |
| STOPPED_AT | STOPPED_AT | 195,988 | 9.26 | 2,487 | 5,785 |
| STOPPED_AT | IN_TRANSIT_TO | 122,924 | 5.81 | 122,905 | 3,637 |
| IN_TRANSIT_TO | INCOMING_AT | 120,278 | 5.68 | 183 | 434 |
| STOPPED_AT | INCOMING_AT | 102,373 | 4.84 | 102,327 | 258 |
| IN_TRANSIT_TO | STOPPED_AT | 5,300 | 0.25 | 1,346 | 770 |
| INCOMING_AT | IN_TRANSIT_TO | 2,246 | 0.11 | 693 | 200 |

- Departures show up two ways: STOPPED_AT to IN_TRANSIT_TO, or straight to INCOMING_AT at the
  next stop (102k, about 45% of departures). Silver has to accept both.
- IN_TRANSIT_TO to STOPPED_AT (no INCOMING_AT in between) is rare, 0.25%.
- Trip ids change while the vehicle sits STOPPED_AT (5,785 times), which is the terminal
  turnaround.

### 3. Skipping a stop between updates

This took three tries to measure honestly.

1. `current_stop_sequence` isn't contiguous (steps of 10, branch gaps like Green-D 130 to 310),
   so "sequence jumped by more than one step" is useless.
2. I switched to witnesses: a stop between a and b counts as skipped if at least 3 other trips on
   that route and direction were seen at a, at that stop, and at b. The top results were Green-E
   "1 to 680, 27 stops skipped in 2 s". Sequence 1 means "first stop of this trip", so it names a
   different stop on short-turn trips. And at Heath St the feed renumbers a vehicle 680, 1, 680
   at the same stop_id before the trip id changes.
3. Final rule: the ends must match on stop_id as well as sequence, a sequence change with the same
   stop_id is "renumbered in place" and not movement, and a witnessed stop only counts if this
   trip instance (vehicle, trip, service date) was never seen there. The last condition removed
   553 jumps where the vehicle went on to show every stop in between (Union Square tracks have
   different stop_ids, so condition two alone didn't catch them).

Results:

- 4,747 of 222,061 advances (2.14%) skip at least one stop, 7,476 stops in total.
- It's a Green Line thing: B 618, C 479, D 1,629, E 2,011 pairs. Blue 0, Mattapan 0, Orange 4,
  Red 6.
- Skips happen on longer gaps: p50 63 s vs 39 s for all advances. Almost all start at
  STOPPED_AT, i.e. the vehicle left a stop and the next update was already one or more stops on.
- By size: 2,717 pairs skip 1 stop, 1,643 skip 2, 387 skip 3 or more. The 3+ bucket includes
  impossible ones: 16 to 23 stops in 5 to 35 s on Green-D, often on `ADDED-` trips. Those are
  position or assignment corrections, not travel.
- With only 1 witness trip required, the count is 8,097 pairs. The threshold of 3 is a judgment
  call.

Going backwards on the same trip, to a different stop: 3,840 pairs.

- One stop back: 2,170, p50 6.3 s, usually INCOMING_AT the next stop then STOPPED_AT the previous
  one again. The feed moves the vehicle ahead, then takes it back.
- End of trip to start: 1,004. The vehicle turned around without getting a new trip id.
- Further back: 666.
- Plus 1,071 same-stop renumberings (67 up, 1,004 down). 683 of the downs go from the trip's last
  sequence to its first, which is the terminal flip described above.

Stop visits that never show STOPPED_AT (a visit is a run of observations at one stop_id of one
trip): 26,038 of 265,039 (9.8%). By route: Green-D 20.7%, Green-E 14.2%, Green-B 8.6%,
Red 7.9%, Mattapan 7.4%, Green-C 7.2%, Orange 5.9%, Blue 0.6%.

### 4. updated_at going backwards

3 of 2,127,654 pairs.

- 1 contiguous: G-10156, 2 s back, on the same update where its trip switched to an `ADDED-` trip.
  Checked against the raw lines.
- 2 across a remove and re-add: 88 s and 1 s.

Inside a connection, seq order and `updated_at` order agree. Clamping `updated_at` to be
non-decreasing per vehicle is enough.

### 5. NON_REVENUE

None. All 2,128,335 observations say REVENUE, for all 681 vehicles.

My first guess was that the `filter[route]` subscription drops non-revenue moves because they
don't carry a route. That was wrong, see below.

Checked 2026-12-03: a request with `filter[revenue]=NON_REVENUE` on Red returned a vehicle
with every car `NOT_ACCEPTING_PASSENGERS`, while bronze has zero NON_REVENUE. So non-revenue
vehicles do exist on our routes, and the default vehicles stream only sends revenue vehicles.
Silver still skips NON_REVENUE, but only as a safeguard in case that default changes.

The same check showed the stream also sends `: keep-alive` comment lines. `parse_sse` already
ignores lines starting with `:`, so they never reach bronze.

### 6. Resets in the middle of a connection

21 resets. All 7 connections start with a seq 0 reset (10 to 107 vehicles). 14 come mid-connection:

- Every service day at 08:59 UTC (03:59 Boston) the feed sends an empty reset. Between 1 and 25
  minutes later another reset follows with 1 or 2 vehicles. That's 6 days, 12 resets.
- Two more single-vehicle resets: 11-30 09:40 UTC and 12-03 08:47 UTC, both in the overnight gap.
- None during service hours.

So a mid-connection reset is the nightly wipe, not churn. Silver should treat vehicles missing
from a reset as gone (22 pairs crossed such a gap), and must not turn that into departures or
arrivals.

### 7. Feed latency (received_at minus updated_at)

"First sighting" is the first time a vehicle's `updated_at` value appears, so re-sent unchanged
timestamps don't inflate the numbers.

| group | first sightings | p50 s | p95 s | all add/update p50 s | all add/update p95 s |
|---|---|---|---|---|---|
| all | 1,788,872 | 4.1 | 6.2 | 4.3 | 45.3 |
| weekday | 1,192,482 | 4.4 | 6.3 | 4.7 | 47.6 |
| weekend/holiday | 596,390 | 3.4 | 4.9 | 3.5 | 41.1 |

- About 4 s everywhere, every route between 4.0 and 4.1 s p50. No negatives (min 0.8 s), so no
  sign of clock skew between the VM and the feed.
- Weekend is about 1 s faster than weekday. Too small to matter for silver; maybe worth watching
  as a model or drift feature.
- 819 first sightings are over 60 s old. 696 are ordinary updates up to 282 s old. 97 are adds
  right after a remove carrying an `updated_at` up to 4 hours old (a parked vehicle coming back
  with its last fix). The other 26 are adds at a vehicle's first sighting or after a reconnect.

Use `updated_at` for event time, not `received_at`. For an add after a remove, an old
`updated_at` means "time unknown", not "this happened 4 hours ago".

### 8. Rows with no stop

4,273 add/update rows (plus 1 reset entry) have both `stop` and `current_stop_sequence` null.
Never just one of the two. All are IN_TRANSIT_TO and REVENUE.

| route | rows | vehicles |
|---|---|---|
| Green-E | 1,532 | 124 |
| Green-B | 800 | 107 |
| Green-D | 555 | 117 |
| Green-C | 551 | 112 |
| Orange | 327 | 16 |
| Red | 276 | 27 |
| Mattapan | 119 | 20 |
| Blue | 113 | 50 |

They come in 1,702 runs over 365 vehicles, p50 2.1 s, p95 486 s. 1,609 runs end at a stop.

- 938 runs (55%) sit between the last stop of one trip and the first stop of the next, p50 1.8 s.
  That's the terminal turnaround.
- 185 go from mid-trip to the first stop of a new trip, and 153 from the last stop to mid-trip on a
  new trip. These are probably short turns or reassignments.
- 42 go mid-trip to mid-trip on the same trip, p50 26 s. These are real dropouts.
- 49 go from mid-trip back to the first stop of the same trip, p50 155 s. Looks like a turnback
  that kept its trip id.

Silver should not emit stop events from these rows, but it should keep them as "between trips"
state rather than treating the vehicle as gone.

### What this means for silver

- Order by `(conn, seq)`, use `updated_at` as event time, clamp it per vehicle.
- Arrivals have to be inferred. About 10% of stop visits never show STOPPED_AT, and on Green some
  stops are never seen at all. A departure from stop n to anything past n+1 means the stops in
  between were passed.
- Debounce stop changes: one-stop-back flips (p50 6 s), same-stop renumbering, and turnarounds
  that keep the old trip id.
- Sanity check implied speed, to drop the multi-stop jumps that happen in seconds.
- Don't dedupe on `updated_at`; status changes arrive without it moving.
- Mid-connection reset means "drop everything", and it happens nightly at 03:59 Boston.
- Keep the NON_REVENUE skip as a safeguard. The default stream sends revenue vehicles only.

### Open questions

- Terminal track stop_ids (`Union Square-01/02`, `Alewife-01/02`) and platform ids need mapping
  to stations. GTFS static `parent_station` would do it.
- Why connection `98373f47` only lasted 52 s.
- Only one weekend and a Friday evening so far. Re-run the day split once there's a real holiday
  in the data (12-25).
