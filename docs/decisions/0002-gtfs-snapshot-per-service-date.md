# 0002: Which GTFS snapshot a service date uses

- Date: 2026-12-03
- Status: accepted

## Context

Gold will join silver to two reference tables built from MBTA GTFS static:
- `stops` maps each stop_id, track ids such as `Alewife-01` included, to its parent station.
- `route_stop_order` lists the stations of each typical route pattern in order, one row per branch.

MBTA republishes the feed several times a month (mbta.com/developers/gtfs). A new feed can move a stop, close a station or change a pattern. So reference data is kept as dated snapshots, and every service date needs one answer to "which snapshot".

What the feed says about its own dates:
- **feed_info has a date range.** `feed_info.txt` has `feed_start_date` and `feed_end_date`. MBTA's GTFS documentation says that of two feeds, "the newer one will always have a newer `feed_start_date`."
- **A feed starts before it is published and runs months ahead.** A feed starts about a week before it is published and runs about four months ahead. The first one we kept ("Winter 2027, 2026-12-03T14:41:27+00:00, version D") covers 2026-11-26 to 2027-04-03.
- **The archive is edited.** MBTA's archive (`archived_feeds.txt`) gives each feed the dates from its own start to the day before the next feed's start. It also says the dates in archived files were adjusted afterwards. So an archived copy is not the feed as it was published, and a version we never fetched can't be recreated faithfully.

## Decision

### Snapshots

`python -m processing.gtfs_snapshots fetch` downloads `https://cdn.mbta.com/MBTA_GTFS.zip`. It sends `If-Modified-Since` with the `Last-Modified` of the latest snapshot from the same URL.

A changed feed is kept as `data/reference/gtfs/<fetch date UTC>_<feed_version slug>/`. It holds the zip as downloaded and `snapshot.json`: url, fetched_at, Last-Modified, ETag, size, sha256 and the feed_info row.

A kept snapshot is never written to again:
- a 304 keeps nothing
- the same sha256 as any kept snapshot keeps nothing
- the same directory name with different bytes is refused, with exit status 1

The fetch uses the standard library only, so it can run from cron on the collector VM.

The tables are built separately (`python -m processing.gtfs_tables`, which needs pyarrow). They go to `data/reference/{stops,route_stop_order}/snapshot=<id>/` and can be rebuilt from the snapshot at any time.

### Which snapshot (`gtfs_snapshots.snapshot_for`)

For service date D, the candidates are the snapshots with `feed_start_date <= D <= feed_end_date`. Use the one with the latest `feed_start_date`. If two tie, take the later fetch, then the snapshot id. If no snapshot covers D, there is no answer, and gold fails for that date rather than guess.

D is the silver service date (ADR 0001, rule 11: 04:00 to 04:00 Boston). GTFS dates are service days in the same sense, since a trip after midnight belongs to the day before. So the two compare directly.

This makes the same choice as MBTA's archive (each feed from its start until the next feed starts), using the snapshots we have. If fetches are missed, the newest older snapshot still covers D, because feeds run months ahead.

## Consequences

- **A new snapshot can change recent choices.** It can change the choice for dates back to its `feed_start_date`, about a week before it was fetched. That is intended: the newer feed is MBTA's current view of those days. Gold records the snapshot id it used for each service date, so a rebuild that picks a different one shows up.
- **The feed has to be fetched daily.** A version we never fetch is gone; at best the archive has an edited copy. The plan is a daily cron job on the VM, not set up yet. Until then, fetch runs by hand. A new version is about 42 MB, and there are several a month.
- **The fetch date in the name is UTC.** A fetch in the Boston evening is named for the next day: the first snapshot was fetched at 20:00 Boston on 12-03 and is named `2026-12-04_...`. The name is only an id. Selection uses the feed_info dates and `fetched_at`.
- **The archive is a last resort for a gap.** `fetch --url <archive_url>` fetches an archived feed. Its feed_info dates are MBTA's edited ones, and `snapshot.json` keeps the URL, so such a snapshot can be told apart.
- **No backfill was needed.** All 7 silver days so far (11-27 to 12-03) use the first snapshot, whose feed starts 11-26.

## Alternatives considered

- **Always the latest snapshot.** Simplest, but a diversion or station change would be applied to the days before it.
- **The latest snapshot fetched on or before D.** This ignores what the feed says about its own dates, and every current silver day comes before the first fetch.
- **Only MBTA's archive, with no fetching of our own.** The archived feed_info is edited after the fact, and this depends on MBTA keeping the archive.
