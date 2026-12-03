"""Profile the bronze vehicles stream with DuckDB.

Answers the questions the silver layer has to be designed around: how often
vehicles update, which current_status transitions happen, how often a vehicle
gets past a stop between two updates, how often updated_at goes backwards,
how many vehicles are NON_REVENUE, how often reset shows up mid-connection,
what the rows without a stop look like, how far behind the feed runs, how
long a vehicle shows a neighbouring stop before snapping back, and how fast
vehicles appear to move when their stop changes.

    python -m scripts.profile_bronze [--root data/bronze/mbta] [--out report.md]

Reads every closed (.jsonl.gz) and open (.jsonl) hour file of the vehicles
stream and prints a markdown report. It never writes under data/.

How observations are ordered and paired:
  * One observation is one vehicle state: an add, an update, or one entry of
    a reset list. Removes are kept separately.
  * A vehicle's observations are ordered by connection (by when it started)
    and then by seq within the connection.
  * Each observation is paired with the vehicle's previous one. The pair is
    "contiguous" only if both are on the same connection, no remove for the
    vehicle came in between, and no reset in between left the vehicle out.
    State metrics (cadence, transitions, skips) use contiguous pairs only.
"""

from __future__ import annotations

import argparse
import sys
from datetime import date
from pathlib import Path

import duckdb

from processing.bronze import LOCAL_TZ, SERVICE_DAY_START_HOUR, find_files

STREAM = "vehicles"
# Days with holiday service, or close to it. Extend as more data comes in.
HOLIDAYS = {
    date(2026, 11, 26): "Thanksgiving",
    date(2026, 11, 27): "Day after Thanksgiving",
    date(2026, 12, 25): "Christmas",
    date(2027, 1, 1): "New Year's Day",
}
# A stop between two observed stops counts as skipped only if at least this
# many trips on the same route and direction were seen at all three.
DEFAULT_MIN_WITNESS_TRIPS = 3
# Longest line seen so far is under 100 KB (a full reset). DuckDB sizes its
# read buffers from this, so keep it modest.
MAX_LINE_BYTES = 4 * 1024 * 1024

ENVELOPE = ('{"received_at":"VARCHAR","stream":"VARCHAR","conn":"VARCHAR","seq":"BIGINT",'
            '"event":"VARCHAR","parse_error":"BOOLEAN","data":"JSON"}')
VEHICLE = ('{"id":"VARCHAR",'
           '"attributes":{"current_status":"VARCHAR","current_stop_sequence":"BIGINT",'
           '"direction_id":"BIGINT","updated_at":"VARCHAR","revenue":"VARCHAR",'
           '"latitude":"DOUBLE","longitude":"DOUBLE"},'
           '"relationships":{"route":{"data":{"id":"VARCHAR"}},"stop":{"data":{"id":"VARCHAR"}},'
           '"trip":{"data":{"id":"VARCHAR"}}}}')


# ---------------------------------------------------------------- setup

def connect() -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB session with the calendar and time helpers."""
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    holidays = ", ".join(f"DATE '{d.isoformat()}'" for d in sorted(HOLIDAYS))
    con.execute(f"""
        CREATE MACRO service_date(ts) AS
            CAST(timezone('{LOCAL_TZ}', ts) - INTERVAL {SERVICE_DAY_START_HOUR} HOUR AS DATE);
        CREATE MACRO day_type(d) AS CASE
            WHEN list_contains([{holidays}], d) THEN 'holiday'
            WHEN dayofweek(d) IN (0, 6) THEN 'weekend'
            ELSE 'weekday' END;
        CREATE MACRO day_group(d) AS
            CASE WHEN day_type(d) = 'weekday' THEN 'weekday' ELSE 'weekend/holiday' END;
        CREATE MACRO secs(a, b) AS (epoch_ms(a) - epoch_ms(b)) / 1000.0;
        CREATE MACRO utc_text(ts) AS strftime(ts, '%Y-%m-%d %H:%M:%S');
        CREATE MACRO haversine_m(lat1, lon1, lat2, lon2) AS
            2 * 6371000 * asin(sqrt(
                pow(sin(radians(lat2 - lat1) / 2), 2)
                + cos(radians(lat1)) * cos(radians(lat2)) * pow(sin(radians(lon2 - lon1) / 2), 2)));
        CREATE MACRO local_text(ts) AS strftime(timezone('{LOCAL_TZ}', ts), '%Y-%m-%d %H:%M:%S');
    """)
    return con


def _sql_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def load(con: duckdb.DuckDBPyConnection, files: list[str]) -> None:
    """Build the events, conns, resets and obs tables from bronze files."""
    file_list = "[" + ", ".join(_sql_str(f) for f in files) + "]"

    # Lines are read as raw text so a malformed line (say, a half-written
    # last line in the open file) is counted instead of failing the run or
    # vanishing. 0x1f never appears in JSON text, so each line is one value.
    con.execute(f"""
        CREATE TABLE events AS
        WITH raw AS (
            SELECT filename AS file, line
            FROM read_csv({file_list}, columns = {{'line': 'VARCHAR'}}, header = false,
                          delim = E'\\x1f', quote = '', escape = '', auto_detect = false,
                          filename = true, max_line_size = {MAX_LINE_BYTES})
        ), env AS (
            SELECT file, CASE WHEN json_valid(line) THEN from_json(line, '{ENVELOPE}') END AS e
            FROM raw
        ), typed AS (
            SELECT file,
                   e.conn IS NOT NULL AND e.seq IS NOT NULL AND e.event IS NOT NULL
                       AND TRY_CAST(e.received_at AS TIMESTAMPTZ) IS NOT NULL AS valid,
                   TRY_CAST(e.received_at AS TIMESTAMPTZ) AS received_at,
                   e.conn, e.seq, e.event,
                   coalesce(e.parse_error, false) AS parse_error,
                   CASE WHEN e.event <> 'reset' THEN from_json(e.data, '{VEHICLE}') END AS v,
                   CASE WHEN e.event = 'reset' THEN e.data END AS reset_json
            FROM env
        )
        SELECT *,
               valid AND row_number() OVER (PARTITION BY valid, conn, seq ORDER BY file) > 1 AS dup,
               valid AND row_number() OVER (PARTITION BY valid, conn, seq ORDER BY file) = 1 AS keep
        FROM typed
    """)

    con.execute("""
        CREATE TABLE conns AS
        SELECT conn, min(received_at) AS conn_start, max(received_at) AS conn_end,
               count(*) AS events, count(*) FILTER (WHERE event = 'reset') AS resets,
               arg_min(event, seq) AS first_event, min(seq) AS first_seq
        FROM events WHERE keep GROUP BY conn
    """)

    con.execute("""
        CREATE TABLE resets AS
        SELECT conn, seq, row_number() OVER (PARTITION BY conn ORDER BY seq) AS rn
        FROM events WHERE keep AND event = 'reset'
    """)

    con.execute(f"""
        CREATE TABLE obs_base AS
        WITH ev AS (
            SELECT * FROM events WHERE keep AND NOT parse_error
        ), flat AS (
            SELECT conn, seq, received_at, event AS source, v
            FROM ev WHERE event IN ('add', 'update')
            UNION ALL
            SELECT conn, seq, received_at, 'reset' AS source,
                   unnest(from_json(reset_json, '[{VEHICLE}]')) AS v
            FROM ev WHERE event = 'reset'
        ), states AS (
            SELECT f.conn, c.conn_start, f.seq, f.received_at, f.source, false AS is_remove,
                   v.id AS vehicle_id,
                   v.relationships.route.data.id AS route_id,
                   v.relationships.trip.data.id AS trip_id,
                   v.relationships.stop.data.id AS stop_id,
                   v.attributes.direction_id AS direction_id,
                   v.attributes.current_status AS current_status,
                   v.attributes.current_stop_sequence AS stop_seq,
                   TRY_CAST(v.attributes.updated_at AS TIMESTAMPTZ) AS updated_at,
                   v.attributes.revenue AS revenue,
                   v.attributes.latitude AS lat,
                   v.attributes.longitude AS lon
            FROM flat f JOIN conns c USING (conn)
            WHERE v.id IS NOT NULL
        ), removals AS (
            SELECT e.conn, c.conn_start, e.seq, e.received_at, 'remove' AS source,
                   true AS is_remove, e.v.id AS vehicle_id
            FROM ev e JOIN conns c USING (conn)
            WHERE e.event = 'remove' AND e.v.id IS NOT NULL
        ), counted AS (
            SELECT *,
                   sum(is_remove::INTEGER) OVER (
                       PARTITION BY vehicle_id ORDER BY conn_start, conn, seq
                       ROWS UNBOUNDED PRECEDING) AS removes_so_far
            FROM (SELECT * FROM states UNION ALL BY NAME SELECT * FROM removals)
        ), with_resets AS (
            SELECT o.*, coalesce(r.rn, 0) AS resets_so_far
            FROM (SELECT * EXCLUDE (is_remove) FROM counted WHERE NOT is_remove) o
            ASOF LEFT JOIN resets r ON o.conn = r.conn AND o.seq >= r.seq
        )
        SELECT *,
               row_number() OVER (
                   PARTITION BY vehicle_id
                   ORDER BY conn_start, conn, seq, updated_at, trip_id, stop_seq,
                            current_status, route_id, stop_id, revenue, direction_id) AS vord,
               service_date(received_at) AS service_date,
               day_type(service_date(received_at)) AS day_type,
               day_group(service_date(received_at)) AS day_group,
               stop_seq IS NULL OR stop_id IS NULL AS nostop
        FROM with_resets
    """)

    con.execute("""
        CREATE TABLE obs AS
        WITH lagged AS (
            SELECT *,
                   lag(conn) OVER w AS p_conn,
                   lag(source) OVER w AS p_source,
                   lag(received_at) OVER w AS p_received_at,
                   lag(updated_at) OVER w AS p_updated_at,
                   lag(current_status) OVER w AS p_status,
                   lag(stop_seq) OVER w AS p_stop_seq,
                   lag(stop_id) OVER w AS p_stop_id,
                   lag(trip_id) OVER w AS p_trip_id,
                   lag(revenue) OVER w AS p_revenue,
                   lag(lat) OVER w AS p_lat,
                   lag(lon) OVER w AS p_lon,
                   lag(nostop) OVER w AS p_nostop,
                   lag(resets_so_far) OVER w AS p_resets,
                   lag(removes_so_far) OVER w AS p_removes
            FROM obs_base
            WINDOW w AS (PARTITION BY vehicle_id ORDER BY vord)
        )
        SELECT *,
               CASE
                   WHEN p_conn IS NULL THEN NULL
                   WHEN p_conn <> conn THEN 'connection'
                   WHEN p_removes <> removes_so_far THEN 'remove'
                   -- a reset between the two that did not list the vehicle
                   WHEN resets_so_far - (source = 'reset')::INTEGER > p_resets THEN 'reset_gap'
                   ELSE 'contiguous'
               END AS kind
        FROM lagged
    """)
    con.execute("DROP TABLE obs_base")


# ---------------------------------------------------------------- queries

def _rows(con, sql: str) -> list[dict]:
    cur = con.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def _one(con, sql: str) -> dict:
    return _rows(con, sql)[0]


def _grouped(con, base: str, select: str, groups: dict[str, str]) -> dict[str, list[dict]]:
    """Run the same aggregate once per grouping, e.g. overall, by route."""
    return {
        name: _rows(con, f"{base} SELECT {expr} AS grp, {select} FROM p GROUP BY 1 ORDER BY 1")
        for name, expr in groups.items()
    }


GROUPS = {"all": "'all'", "by_day_group": "day_group", "by_route": "route_id"}


def overview(con, files: list[str], skipped: list[str]) -> dict:
    out = _one(con, """
        SELECT count(*) AS lines,
               count(*) FILTER (WHERE NOT valid) AS malformed,
               count(*) FILTER (WHERE keep AND parse_error) AS parse_errors,
               count(*) FILTER (WHERE dup) AS duplicates,
               utc_text(min(received_at)) AS first_utc, utc_text(max(received_at)) AS last_utc,
               local_text(min(received_at)) AS first_local, local_text(max(received_at)) AS last_local
        FROM events
    """)
    out["files"] = len(files)
    out["skipped_open_files"] = len(skipped)
    out |= _one(con, """
        WITH e AS (
            SELECT received_at < lag(received_at) OVER w AS back, seq - lag(seq) OVER w AS step
            FROM events WHERE keep WINDOW w AS (PARTITION BY conn ORDER BY seq)
        )
        SELECT count(*) FILTER (WHERE back) AS received_backwards,
               count(*) FILTER (WHERE step > 1) AS seq_gaps,
               coalesce(sum(step - 1) FILTER (WHERE step > 1), 0) AS seq_missing
        FROM e
    """)
    out |= _one(con, """
        SELECT count(DISTINCT vehicle_id) AS vehicles, count(*) AS observations,
               count(*) FILTER (WHERE updated_at IS NULL) AS updated_at_unparsed
        FROM obs
    """)
    out["events_by_type"] = _rows(con, """
        SELECT event, count(*) AS n FROM events WHERE keep GROUP BY 1 ORDER BY 1
    """)
    out["pair_kinds"] = _rows(con, """
        SELECT coalesce(kind, 'first sighting') AS kind, count(*) AS n
        FROM obs GROUP BY 1 ORDER BY 2 DESC, 1
    """)
    out["service_dates"] = _rows(con, """
        WITH e AS (
            SELECT service_date(received_at) AS d, count(*) AS events,
                   count(DISTINCT strftime(timezone('America/New_York', received_at), '%Y-%m-%d %H'))
                       AS hours,
                   local_text(min(received_at)) AS first_local, local_text(max(received_at)) AS last_local
            FROM events WHERE keep GROUP BY 1
        ), v AS (
            SELECT service_date AS d, count(DISTINCT vehicle_id) AS vehicles FROM obs GROUP BY 1
        )
        SELECT e.d AS service_date, strftime(e.d, '%a') AS dow, day_type(e.d) AS day_type,
               e.events, coalesce(v.vehicles, 0) AS vehicles, e.hours, e.first_local, e.last_local
        FROM e LEFT JOIN v USING (d) ORDER BY e.d
    """)
    out["conns"] = _rows(con, """
        SELECT conn, utc_text(conn_start) AS start_utc, utc_text(conn_end) AS end_utc,
               round(secs(conn_end, conn_start) / 3600, 2) AS hours, events, resets,
               first_event = 'reset' AND first_seq = 0 AS starts_with_reset,
               secs(conn_start, lag(conn_end) OVER (ORDER BY conn_start, conn)) AS gap_before_s
        FROM conns ORDER BY conn_start, conn
    """)
    return out


def cadence(con) -> dict:
    base = """
        WITH p AS (
            SELECT route_id, day_group,
                   secs(received_at, p_received_at) AS gap_s,
                   CASE WHEN updated_at > p_updated_at THEN secs(updated_at, p_updated_at) END
                       AS ua_gap_s,
                   updated_at = p_updated_at AS ua_same
            FROM obs
            WHERE kind = 'contiguous' AND source IN ('add', 'update')
              AND p_source IN ('add', 'update')
        )"""
    select = """
        count(*) AS pairs,
        quantile_cont(gap_s, 0.5) AS gap_p50, quantile_cont(gap_s, 0.95) AS gap_p95,
        quantile_cont(ua_gap_s, 0.5) AS ua_gap_p50, quantile_cont(ua_gap_s, 0.95) AS ua_gap_p95,
        count(*) FILTER (WHERE ua_same) AS ua_same"""
    return _grouped(con, base, select, GROUPS)


def transitions(con) -> list[dict]:
    return _rows(con, """
        SELECT p_status AS from_status, current_status AS to_status, count(*) AS n,
               count(*) FILTER (WHERE stop_seq IS DISTINCT FROM p_stop_seq) AS stop_changed,
               count(*) FILTER (WHERE trip_id IS DISTINCT FROM p_trip_id) AS trip_changed
        FROM obs WHERE kind = 'contiguous'
        GROUP BY 1, 2 ORDER BY n DESC, 1, 2
    """)


def skips(con, min_witness_trips: int) -> dict:
    n = int(min_witness_trips)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE trip_stops AS
        SELECT DISTINCT route_id, direction_id, trip_id, stop_seq, stop_id FROM obs
        WHERE route_id IS NOT NULL AND direction_id IS NOT NULL
          AND trip_id IS NOT NULL AND stop_seq IS NOT NULL AND stop_id IS NOT NULL
    """)
    # Stops each trip instance (one vehicle on one trip on one service day)
    # was seen at. Trip ids repeat from day to day, so trip_id alone is not
    # enough to say what this run of the trip did.
    con.execute("""
        CREATE OR REPLACE TEMP TABLE instance_stops AS
        SELECT DISTINCT vehicle_id, trip_id, service_date, stop_seq FROM obs
        WHERE trip_id IS NOT NULL AND stop_seq IS NOT NULL AND stop_id IS NOT NULL
    """)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE same_trip AS
        SELECT vehicle_id, vord, conn, seq, route_id, direction_id, trip_id, service_date,
               p_stop_seq AS a, p_stop_id AS a_stop, stop_seq AS b, stop_id AS b_stop,
               p_stop_id = stop_id AS same_stop,
               p_status, current_status, secs(received_at, p_received_at) AS gap_s,
               secs(updated_at, p_updated_at) AS ua_gap_s,
               haversine_m(p_lat, p_lon, lat, lon) AS dist_m
        FROM obs
        WHERE kind = 'contiguous' AND trip_id = p_trip_id
          AND NOT nostop AND NOT p_nostop
          AND route_id IS NOT NULL AND direction_id IS NOT NULL
    """)
    # For each distinct jump a -> b, the stops c in between that other trips
    # on the same route and direction were seen at, along with a and b. The
    # ends must match on stop_id as well as sequence: sequence 1 means "first
    # stop of this trip", so it names a different stop on short-turn trips.
    con.execute("""
        CREATE OR REPLACE TEMP TABLE witnessed AS
        WITH j AS (
            SELECT DISTINCT route_id, direction_id, a, a_stop, b, b_stop FROM same_trip
            WHERE b > a AND NOT same_stop
        )
        SELECT j.route_id, j.direction_id, j.a, j.a_stop, j.b, j.b_stop, tc.stop_seq AS c,
               count(DISTINCT ta.trip_id) AS n_trips
        FROM j
        JOIN trip_stops ta ON ta.route_id = j.route_id AND ta.direction_id = j.direction_id
                          AND ta.stop_seq = j.a AND ta.stop_id = j.a_stop
        JOIN trip_stops tb ON tb.route_id = ta.route_id AND tb.direction_id = ta.direction_id
                          AND tb.trip_id = ta.trip_id AND tb.stop_seq = j.b
                          AND tb.stop_id = j.b_stop
        JOIN trip_stops tc ON tc.route_id = ta.route_id AND tc.direction_id = ta.direction_id
                          AND tc.trip_id = ta.trip_id AND tc.stop_seq > j.a AND tc.stop_seq < j.b
        GROUP BY ALL
    """)
    # A witnessed stop only counts as skipped if this trip instance was never
    # seen there. At terminals the feed sometimes jumps the sequence (1 to
    # 660 on Green-D) and then walks through every stop in between anyway.
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE advances AS
        WITH adv AS (
            SELECT * FROM same_trip WHERE b > a AND NOT same_stop
        ), m AS (
            SELECT adv.vehicle_id, adv.vord, w.c, w.n_trips,
                   EXISTS (SELECT 1 FROM instance_stops i
                           WHERE i.vehicle_id = adv.vehicle_id AND i.trip_id = adv.trip_id
                             AND i.service_date = adv.service_date AND i.stop_seq = w.c) AS own_seen
            FROM adv JOIN witnessed w USING (route_id, direction_id, a, a_stop, b, b_stop)
        ), per_pair AS (
            SELECT vehicle_id, vord,
                   count(*) FILTER (WHERE n_trips >= {n} AND NOT own_seen) AS skipped,
                   count(*) FILTER (WHERE NOT own_seen) AS skipped_any_witness,
                   count(*) FILTER (WHERE n_trips >= {n} AND own_seen) AS seen_by_trip
            FROM m GROUP BY 1, 2
        )
        SELECT adv.*, coalesce(p.skipped, 0) AS skipped,
               coalesce(p.skipped_any_witness, 0) AS skipped_any_witness,
               coalesce(p.seen_by_trip, 0) AS seen_by_trip
        FROM adv LEFT JOIN per_pair p USING (vehicle_id, vord)
    """)
    out = _one(con, """
        SELECT (SELECT count(*) FROM same_trip) AS same_trip_pairs,
               (SELECT count(*) FROM same_trip WHERE b < a AND NOT same_stop) AS stop_seq_decreased,
               (SELECT count(*) FROM same_trip WHERE b > a AND same_stop) AS renumbered_up,
               (SELECT count(*) FROM same_trip WHERE b < a AND same_stop) AS renumbered_down,
               count(*) AS advances,
               count(*) FILTER (WHERE skipped > 0) AS skip_pairs,
               coalesce(sum(skipped), 0) AS stops_skipped,
               count(*) FILTER (WHERE skipped_any_witness > 0) AS skip_pairs_any_witness,
               count(*) FILTER (WHERE skipped = 0 AND seen_by_trip > 0) AS jumps_walked_back,
               quantile_cont(gap_s, 0.5) AS gap_p50, quantile_cont(gap_s, 0.95) AS gap_p95,
               quantile_cont(gap_s, 0.5) FILTER (WHERE skipped > 0) AS skip_gap_p50,
               quantile_cont(gap_s, 0.95) FILTER (WHERE skipped > 0) AS skip_gap_p95
        FROM advances
    """)
    out["min_witness_trips"] = n
    out["by_size"] = _rows(con, """
        SELECT CASE WHEN skipped >= 3 THEN '3+' ELSE skipped::VARCHAR END AS skipped,
               count(*) AS pairs,
               quantile_cont(gap_s, 0.5) AS gap_p50, quantile_cont(gap_s, 0.95) AS gap_p95,
               count(*) FILTER (WHERE trip_id LIKE 'ADDED-%') AS on_added_trips
        FROM advances GROUP BY 1 ORDER BY 1
    """)
    out["by_route"] = _rows(con, """
        SELECT route_id, count(*) AS advances, count(*) FILTER (WHERE skipped > 0) AS skip_pairs,
               coalesce(sum(skipped), 0) AS stops_skipped
        FROM advances GROUP BY 1 ORDER BY 1
    """)
    out["by_status"] = _rows(con, """
        SELECT p_status AS from_status, current_status AS to_status,
               count(*) AS skip_pairs, sum(skipped) AS stops_skipped
        FROM advances WHERE skipped > 0 GROUP BY 1, 2 ORDER BY 3 DESC, 1, 2
    """)
    # Going backwards on the same trip: either one stop back (the feed moved
    # the vehicle ahead and then took it back) or from the end of the trip to
    # its start (the vehicle turned around without a new trip id).
    out["decreases"] = _rows(con, """
        WITH t AS (
            SELECT vehicle_id, trip_id, service_date,
                   min(stop_seq) AS first_seq, max(stop_seq) AS last_seq
            FROM instance_stops GROUP BY 1, 2, 3
        ), d AS (
            SELECT s.*,
                   CASE WHEN s.a = t.last_seq AND s.b = t.first_seq THEN 'end of trip to start'
                        WHEN NOT EXISTS (SELECT 1 FROM instance_stops x
                                         WHERE x.vehicle_id = s.vehicle_id AND x.trip_id = s.trip_id
                                           AND x.service_date = s.service_date
                                           AND x.stop_seq > s.b AND x.stop_seq < s.a)
                            THEN 'one stop back'
                        ELSE 'further back' END AS pattern
            FROM same_trip s JOIN t USING (vehicle_id, trip_id, service_date)
            WHERE s.b < s.a AND NOT s.same_stop
        ), top AS (
            SELECT pattern, p_status || '->' || current_status AS statuses
            FROM d GROUP BY 1, 2
            QUALIFY row_number() OVER (PARTITION BY pattern ORDER BY count(*) DESC, statuses) = 1
        )
        SELECT d.pattern, count(*) AS n, quantile_cont(d.gap_s, 0.5) AS gap_p50,
               top.statuses AS most_common_statuses
        FROM d JOIN top USING (pattern) GROUP BY 1, 4 ORDER BY 2 DESC, 1
    """)
    out["examples"] = _rows(con, """
        SELECT vehicle_id, conn, seq, route_id, trip_id, a AS from_seq, b AS to_seq, skipped,
               round(gap_s, 1) AS gap_s
        FROM advances WHERE skipped > 0
        ORDER BY skipped DESC, conn, seq, vehicle_id LIMIT 5
    """)

    # A visit is a run of contiguous observations at one stop_id of one trip.
    # Silver gets an arrival for free only when a visit shows STOPPED_AT.
    con.execute("""
        CREATE OR REPLACE TEMP TABLE visits AS
        WITH v AS (
            SELECT *, sum(CASE WHEN kind = 'contiguous' AND trip_id IS NOT DISTINCT FROM p_trip_id
                                    AND stop_id IS NOT DISTINCT FROM p_stop_id
                               THEN 0 ELSE 1 END)
                      OVER (PARTITION BY vehicle_id ORDER BY vord ROWS UNBOUNDED PRECEDING) AS visit
            FROM obs
        )
        SELECT vehicle_id, visit, min(route_id) AS route_id,
               bool_or(current_status = 'STOPPED_AT') AS stopped,
               array_to_string(list_sort(list_distinct(list(current_status))), ' + ') AS statuses
        FROM v WHERE stop_id IS NOT NULL
        GROUP BY 1, 2
    """)
    out["visits"] = _one(con, """
        SELECT count(*) AS visits, count(*) FILTER (WHERE NOT stopped) AS without_stopped
        FROM visits
    """)
    out["visit_statuses"] = _rows(con, """
        SELECT statuses, count(*) AS visits FROM visits GROUP BY 1 ORDER BY 2 DESC, 1
    """)
    out["visits_by_route"] = _rows(con, """
        SELECT route_id, count(*) AS visits, count(*) FILTER (WHERE NOT stopped) AS without_stopped
        FROM visits GROUP BY 1 ORDER BY 1
    """)
    return out


def updated_at_order(con) -> dict:
    by = _rows(con, """
        SELECT kind, p_source || '->' || source AS sources, count(*) AS pairs,
               count(*) FILTER (WHERE updated_at = p_updated_at) AS equal,
               count(*) FILTER (WHERE updated_at < p_updated_at) AS backwards,
               quantile_cont(secs(p_updated_at, updated_at), 0.5)
                   FILTER (WHERE updated_at < p_updated_at) AS back_p50_s,
               max(secs(p_updated_at, updated_at)) FILTER (WHERE updated_at < p_updated_at)
                   AS back_max_s
        FROM obs WHERE kind IS NOT NULL
        GROUP BY 1, 2 ORDER BY 1, 2
    """)
    examples = _rows(con, """
        SELECT vehicle_id, conn, seq, kind, p_source || '->' || source AS sources,
               utc_text(p_updated_at) AS prev_updated_at, utc_text(updated_at) AS updated_at,
               secs(p_updated_at, updated_at) AS back_s
        FROM obs WHERE updated_at < p_updated_at
        ORDER BY back_s DESC, conn, seq, vehicle_id LIMIT 5
    """)
    return {"by_kind": by, "examples": examples}


def revenue(con) -> dict:
    out = _one(con, """
        WITH v AS (
            SELECT vehicle_id, bool_or(revenue = 'NON_REVENUE') AS ever_non,
                   bool_or(revenue = 'REVENUE') AS ever_rev
            FROM obs GROUP BY 1
        )
        SELECT count(*) AS vehicles,
               count(*) FILTER (WHERE ever_non) AS ever_non_revenue,
               count(*) FILTER (WHERE ever_non AND NOT ever_rev) AS only_non_revenue,
               count(*) FILTER (WHERE ever_non AND ever_rev) AS both,
               (SELECT count(*) FROM obs) AS observations,
               (SELECT count(*) FROM obs WHERE revenue = 'NON_REVENUE') AS non_revenue_observations,
               (SELECT count(*) FROM obs WHERE revenue IS NULL OR revenue NOT IN ('REVENUE', 'NON_REVENUE'))
                   AS other_observations
        FROM v
    """)
    out["by_route"] = _rows(con, """
        SELECT route_id, count(DISTINCT vehicle_id) AS vehicles,
               count(DISTINCT vehicle_id) FILTER (WHERE revenue = 'NON_REVENUE') AS non_revenue_vehicles,
               count(*) AS observations,
               count(*) FILTER (WHERE revenue = 'NON_REVENUE') AS non_revenue_observations
        FROM obs GROUP BY 1 ORDER BY 1
    """)
    out["flips"] = _rows(con, """
        SELECT p_revenue AS from_revenue, revenue AS to_revenue, count(*) AS n
        FROM obs WHERE kind = 'contiguous' AND revenue IS DISTINCT FROM p_revenue
        GROUP BY 1, 2 ORDER BY 3 DESC, 1, 2
    """)
    return out


def resets(con) -> dict:
    con.execute("""
        CREATE OR REPLACE TEMP TABLE reset_events AS
        WITH e AS (
            SELECT conn, seq, event, received_at, reset_json,
                   lag(received_at) OVER w AS prev_at, lead(received_at) OVER w AS next_at,
                   lag(event) OVER w AS prev_event, lead(event) OVER w AS next_event,
                   min(seq) OVER (PARTITION BY conn) AS first_seq
            FROM events WHERE keep
            WINDOW w AS (PARTITION BY conn ORDER BY seq)
        )
        SELECT conn, seq, received_at, utc_text(received_at) AS utc, local_text(received_at) AS local,
               service_date(received_at) AS service_date,
               CASE WHEN reset_json IS NOT NULL THEN json_array_length(reset_json) END AS vehicles,
               secs(received_at, prev_at) AS since_prev_s, secs(next_at, received_at) AS until_next_s,
               coalesce(prev_event = 'reset', false) AS after_reset,
               seq = first_seq AS first_in_conn
        FROM e WHERE event = 'reset'
    """)
    out = _one(con, """
        SELECT count(*) AS resets,
               count(*) FILTER (WHERE first_in_conn) AS first_in_conn,
               count(*) FILTER (WHERE NOT first_in_conn) AS mid_connection,
               count(*) FILTER (WHERE NOT first_in_conn AND after_reset) AS mid_right_after_reset,
               (SELECT count(*) FROM conns) AS conns,
               (SELECT count(*) FROM conns WHERE first_event = 'reset' AND first_seq = 0)
                   AS conns_starting_with_reset
        FROM reset_events
    """)
    out["mid"] = _rows(con, """
        SELECT conn, seq, utc, local, service_date, vehicles,
               round(since_prev_s, 1) AS since_prev_s, round(until_next_s, 1) AS until_next_s,
               after_reset
        FROM reset_events WHERE NOT first_in_conn ORDER BY received_at, conn, seq
    """)
    out["first_sizes"] = _one(con, """
        SELECT min(vehicles) AS min_vehicles, max(vehicles) AS max_vehicles
        FROM reset_events WHERE first_in_conn
    """)
    return out


def null_stops(con) -> dict:
    out = _one(con, """
        SELECT count(*) FILTER (WHERE source IN ('add', 'update')) AS add_update_rows,
               count(*) FILTER (WHERE source = 'reset') AS reset_rows,
               count(*) FILTER (WHERE stop_seq IS NULL AND stop_id IS NOT NULL) AS seq_only_null,
               count(*) FILTER (WHERE stop_id IS NULL AND stop_seq IS NOT NULL) AS stop_only_null,
               count(DISTINCT vehicle_id) AS vehicles
        FROM obs WHERE nostop
    """)
    out["breakdown"] = _rows(con, """
        SELECT route_id, current_status, revenue, count(*) AS rows,
               count(DISTINCT vehicle_id) AS vehicles
        FROM obs WHERE nostop AND source IN ('add', 'update')
        GROUP BY 1, 2, 3 ORDER BY 4 DESC, 1, 2, 3
    """)
    # Runs of consecutive null-stop observations of one vehicle, with the
    # observation just before and just after when those are contiguous.
    con.execute("""
        CREATE OR REPLACE TEMP TABLE null_runs AS
        WITH t AS (
            SELECT trip_id, max(stop_seq) AS last_seq, min(stop_seq) AS first_seq
            FROM obs WHERE trip_id IS NOT NULL AND stop_seq IS NOT NULL GROUP BY 1
        ), o AS (
            SELECT *,
                   lead(kind) OVER w AS n_kind, lead(nostop) OVER w AS n_nostop,
                   lead(received_at) OVER w AS n_received_at, lead(trip_id) OVER w AS n_trip_id,
                   lead(stop_seq) OVER w AS n_stop_seq
            FROM obs WINDOW w AS (PARTITION BY vehicle_id ORDER BY vord)
        ), flagged AS (
            SELECT *,
                   nostop AND NOT coalesce(kind = 'contiguous' AND p_nostop, false) AS run_start,
                   nostop AND NOT coalesce(n_kind = 'contiguous' AND n_nostop, false) AS run_end
            FROM o
        ), r AS (
            SELECT *, sum(run_start::INTEGER) OVER (PARTITION BY vehicle_id ORDER BY vord
                                                     ROWS UNBOUNDED PRECEDING) AS run
            FROM flagged
        ), first_last AS (
            -- each run has exactly one run_start row and one run_end row
            SELECT vehicle_id, run, count(*) AS rows, min(route_id) AS route_id,
                   max(CASE WHEN run_start THEN received_at END) AS start_at,
                   max(CASE WHEN run_end THEN received_at END) AS last_at,
                   max(CASE WHEN run_start AND kind = 'contiguous' THEN p_trip_id END) AS before_trip,
                   max(CASE WHEN run_start AND kind = 'contiguous' THEN p_stop_seq END) AS before_seq,
                   max(CASE WHEN run_end AND n_kind = 'contiguous' THEN n_trip_id END) AS after_trip,
                   max(CASE WHEN run_end AND n_kind = 'contiguous' THEN n_stop_seq END) AS after_seq,
                   max(CASE WHEN run_end AND n_kind = 'contiguous' THEN n_received_at END) AS after_at
            FROM r WHERE nostop GROUP BY 1, 2
        )
        SELECT f.*,
               secs(coalesce(f.after_at, f.last_at), f.start_at) AS duration_s,
               tb.last_seq AS before_trip_last_seq, ta.first_seq AS after_trip_first_seq
        FROM first_last f
        LEFT JOIN t tb ON tb.trip_id = f.before_trip
        LEFT JOIN t ta ON ta.trip_id = f.after_trip
    """)
    out["runs"] = _one(con, """
        SELECT count(*) AS runs, count(DISTINCT vehicle_id) AS vehicles, sum(rows) AS rows,
               quantile_cont(duration_s, 0.5) AS duration_p50, quantile_cont(duration_s, 0.95)
                   AS duration_p95,
               count(*) FILTER (WHERE after_at IS NOT NULL) AS ended_at_stop
        FROM null_runs
    """)
    out["run_context"] = _rows(con, """
        SELECT CASE WHEN before_seq IS NULL THEN 'no stop before'
                    WHEN before_seq = before_trip_last_seq THEN 'last stop of trip'
                    ELSE 'mid-trip stop' END AS before,
               CASE WHEN after_seq IS NULL THEN 'no stop after'
                    WHEN after_seq = after_trip_first_seq THEN 'first stop of trip'
                    ELSE 'mid-trip stop' END AS after,
               CASE WHEN before_trip IS NULL OR after_trip IS NULL THEN '-'
                    WHEN before_trip = after_trip THEN 'same trip'
                    ELSE 'trip changed' END AS trip,
               count(*) AS runs, sum(rows) AS rows,
               quantile_cont(duration_s, 0.5) AS duration_p50
        FROM null_runs GROUP BY 1, 2, 3 ORDER BY 4 DESC, 1, 2, 3
    """)
    return out


def latency(con) -> dict:
    base = """
        WITH k AS (
            SELECT *, row_number() OVER (PARTITION BY vehicle_id, updated_at ORDER BY vord) AS k
            FROM obs WHERE updated_at IS NOT NULL
        ), p AS (
            SELECT route_id, day_group, k = 1 AS first_seen, secs(received_at, updated_at) AS lat_s
            FROM k WHERE source IN ('add', 'update')
        )"""
    first = """
        count(*) FILTER (WHERE first_seen) AS n,
        quantile_cont(lat_s, 0.5) FILTER (WHERE first_seen) AS p50,
        quantile_cont(lat_s, 0.95) FILTER (WHERE first_seen) AS p95,
        count(*) FILTER (WHERE first_seen AND lat_s < 0) AS negative,
        min(lat_s) FILTER (WHERE first_seen) AS min_s,
        max(lat_s) FILTER (WHERE first_seen) AS max_s,
        count(*) AS n_all,
        quantile_cont(lat_s, 0.5) AS p50_all, quantile_cont(lat_s, 0.95) AS p95_all"""
    out = _grouped(con, base, first, GROUPS)
    out["over_60s"] = _rows(con, """
        WITH k AS (
            SELECT *, row_number() OVER (PARTITION BY vehicle_id, updated_at ORDER BY vord) AS k
            FROM obs WHERE updated_at IS NOT NULL
        )
        SELECT source, coalesce(kind, 'first sighting') AS after, count(*) AS n,
               max(secs(received_at, updated_at)) AS max_s
        FROM k WHERE k = 1 AND source IN ('add', 'update') AND secs(received_at, updated_at) > 60
        GROUP BY 1, 2 ORDER BY 3 DESC, 1, 2
    """)
    return out


def flip_backs(con) -> dict:
    """Vehicle at stop A, then at a neighbouring stop B, then at A again, all
    on one trip with nothing else in between. away_s runs from the first
    observation at B to the first one back at A (updated_at).

    "back and ahead" (B is the earlier stop) leaves out A, B, A, B: that is
    the vehicle snapping back and then really leaving, already counted as
    "ahead and back"."""
    con.execute("""
        CREATE OR REPLACE TEMP TABLE visit_runs AS
        WITH v AS (
            SELECT *,
                   sum(CASE WHEN kind = 'contiguous' AND trip_id IS NOT DISTINCT FROM p_trip_id
                                 AND stop_id IS NOT DISTINCT FROM p_stop_id
                            THEN 0 ELSE 1 END)
                       OVER (PARTITION BY vehicle_id ORDER BY vord ROWS UNBOUNDED PRECEDING) AS visit,
                   sum(CASE WHEN kind = 'contiguous' THEN 0 ELSE 1 END)
                       OVER (PARTITION BY vehicle_id ORDER BY vord ROWS UNBOUNDED PRECEDING) AS chain
            FROM obs
        )
        SELECT vehicle_id, visit, min(chain) AS chain, min(route_id) AS route_id,
               min(trip_id) AS trip_id, min(stop_id) AS stop_id,
               arg_min(stop_seq, vord) AS stop_seq, min(updated_at) AS first_ua, count(*) AS n
        FROM v GROUP BY 1, 2
    """)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE flips AS
        WITH s AS (
            SELECT *,
                   lag(stop_id) OVER w AS p_stop, lag(trip_id) OVER w AS p_trip,
                   lag(stop_seq) OVER w AS p_seq, lag(chain) OVER w AS p_chain,
                   lag(stop_id, 2) OVER w AS pp_stop,
                   lead(stop_id) OVER w AS n_stop, lead(trip_id) OVER w AS n_trip,
                   lead(chain) OVER w AS n_chain, lead(first_ua) OVER w AS n_first_ua
            FROM visit_runs WINDOW w AS (PARTITION BY vehicle_id ORDER BY visit)
        )
        SELECT CASE WHEN stop_seq > p_seq THEN 'ahead and back' ELSE 'back and ahead' END AS pattern,
               route_id, n AS obs_away, secs(n_first_ua, first_ua) AS away_s
        FROM s
        WHERE stop_id IS NOT NULL AND p_stop IS NOT NULL AND stop_id <> p_stop AND n_stop = p_stop
          AND trip_id = p_trip AND n_trip = trip_id AND chain = p_chain AND chain = n_chain
          AND (stop_seq > p_seq OR pp_stop IS DISTINCT FROM stop_id)
    """)
    select = """
        count(*) AS n,
        quantile_cont(away_s, 0.5) AS p50, quantile_cont(away_s, 0.9) AS p90,
        quantile_cont(away_s, 0.95) AS p95, quantile_cont(away_s, 0.99) AS p99,
        max(away_s) AS max_s, quantile_cont(obs_away, 0.5) AS obs_p50,
        count(*) FILTER (WHERE away_s > 30) AS over_30s,
        count(*) FILTER (WHERE away_s > 60) AS over_60s"""
    return {
        "by_pattern": _rows(con, f"SELECT pattern, {select} FROM flips GROUP BY 1 ORDER BY 1"),
        "by_route": _rows(con, f"""
            SELECT route_id, {select} FROM flips WHERE pattern = 'ahead and back'
            GROUP BY 1 ORDER BY 1"""),
    }


def speeds(con) -> dict:
    """Implied speed between the last observation at one stop and the first at
    the next, for advances on the same trip (needs skips() first)."""
    select = """
        count(*) AS pairs,
        count(*) FILTER (WHERE dist_m IS NULL) AS no_position,
        count(*) FILTER (WHERE dist_m IS NOT NULL AND ua_gap_s <= 0) AS no_time_gap,
        quantile_cont(dist_m / ua_gap_s, 0.5) FILTER (WHERE ua_gap_s > 0) AS p50,
        quantile_cont(dist_m / ua_gap_s, 0.95) FILTER (WHERE ua_gap_s > 0) AS p95,
        quantile_cont(dist_m / ua_gap_s, 0.99) FILTER (WHERE ua_gap_s > 0) AS p99,
        quantile_cont(dist_m / ua_gap_s, 0.999) FILTER (WHERE ua_gap_s > 0) AS p999,
        max(dist_m / ua_gap_s) FILTER (WHERE ua_gap_s > 0) AS max_mps,
        count(*) FILTER (WHERE ua_gap_s > 0 AND dist_m / ua_gap_s > 25) AS over_25,
        count(*) FILTER (WHERE ua_gap_s > 0 AND dist_m / ua_gap_s > 35) AS over_35,
        count(*) FILTER (WHERE ua_gap_s > 0 AND dist_m / ua_gap_s > 50) AS over_50"""
    size = "CASE WHEN skipped >= 3 THEN '3+' ELSE skipped::VARCHAR END"
    return {
        "by_size": _rows(con, f"SELECT {size} AS skipped, {select} FROM advances GROUP BY 1 ORDER BY 1"),
        "by_route": _rows(con, f"""
            SELECT route_id, {select} FROM advances WHERE skipped = 0 GROUP BY 1 ORDER BY 1"""),
        "fastest": _rows(con, """
            SELECT vehicle_id, conn, seq, route_id, trip_id, a AS from_seq, b AS to_seq, skipped,
                   round(dist_m) AS dist_m, ua_gap_s, round(dist_m / ua_gap_s, 1) AS mps
            FROM advances WHERE ua_gap_s > 0 AND dist_m IS NOT NULL
            ORDER BY dist_m / ua_gap_s DESC, conn, seq, vehicle_id LIMIT 5
        """),
    }


def profile(root: Path, min_witness_trips: int = DEFAULT_MIN_WITNESS_TRIPS) -> dict:
    files, skipped = find_files(root, STREAM)
    if not files:
        raise SystemExit(f"no bronze files for stream={STREAM} under {root}")
    con = connect()
    load(con, files)
    return {
        "overview": overview(con, files, skipped),
        "cadence": cadence(con),
        "transitions": transitions(con),
        "skips": skips(con, min_witness_trips),
        "updated_at": updated_at_order(con),
        "revenue": revenue(con),
        "resets": resets(con),
        "latency": latency(con),
        "null_stops": null_stops(con),
        "flip_backs": flip_backs(con),
        "speeds": speeds(con),
    }


# ---------------------------------------------------------------- report

def _fmt(v) -> str:
    if v is None:
        return "-"
    if isinstance(v, bool):
        return "yes" if v else "no"
    if isinstance(v, int):
        return f"{v:,}"
    if isinstance(v, float):
        return f"{v:,.1f}"
    return str(v)


def _pct(n, d) -> str:
    return "-" if not d else f"{100 * n / d:.2f}%"


def _table(rows: list[dict], cols: list[str] | None = None, headers: list[str] | None = None) -> str:
    if not rows:
        return "_none_\n"
    cols = cols or list(rows[0])
    headers = headers or cols
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(cols)]
    out += ["| " + " | ".join(_fmt(r[c]) for c in cols) + " |" for r in rows]
    return "\n".join(out) + "\n"


def render(res: dict) -> str:
    o = res["overview"]
    lines = ["# Bronze vehicles profile", ""]
    lines += [
        "## Overview", "",
        f"- Window: {o['first_utc']} to {o['last_utc']} UTC "
        f"({o['first_local']} to {o['last_local']} Boston)",
        f"- Files: {_fmt(o['files'])} (open files skipped because a .gz exists: "
        f"{_fmt(o['skipped_open_files'])})",
        f"- Lines: {_fmt(o['lines'])}, malformed: {_fmt(o['malformed'])}, "
        f"parse_error: {_fmt(o['parse_errors'])}, duplicate (conn, seq): {_fmt(o['duplicates'])}",
        f"- Within a connection: received_at going backwards {_fmt(o['received_backwards'])}, "
        f"seq gaps {_fmt(o['seq_gaps'])} ({_fmt(o['seq_missing'])} seq numbers missing)",
        f"- Vehicles: {_fmt(o['vehicles'])}, observations (add + update + reset entries): "
        f"{_fmt(o['observations'])}, unparseable updated_at: {_fmt(o['updated_at_unparsed'])}",
        "",
        _table(o["events_by_type"]),
        "Pair kinds (each observation vs. the same vehicle's previous one):", "",
        _table(o["pair_kinds"]),
        "### Service dates", "",
        f"Service date is the Boston date, with the day starting at {SERVICE_DAY_START_HOUR:02d}:00.", "",
        _table(o["service_dates"]),
        "### Connections", "",
        _table(o["conns"]),
    ]

    c = res["cadence"]
    lines += [
        "## 1. Update cadence", "",
        "Contiguous add/update pairs. gap = received_at difference. updated_at gap only counts "
        "pairs where updated_at moved forward; same = updated_at unchanged.", "",
    ]
    cad_cols = ["grp", "pairs", "gap_p50", "gap_p95", "ua_gap_p50", "ua_gap_p95", "ua_same"]
    cad_hdr = ["group", "pairs", "gap p50 s", "gap p95 s", "updated_at gap p50 s",
               "updated_at gap p95 s", "updated_at same"]
    for name in GROUPS:
        lines += [_table(c[name], cad_cols, cad_hdr)]
    same = c["all"][0]
    lines += [f"updated_at unchanged in {_pct(same['ua_same'], same['pairs'])} of update pairs.", ""]

    t = res["transitions"]
    total = sum(r["n"] for r in t)
    lines += ["## 2. current_status transitions", "",
              f"Contiguous pairs, reset entries included. Total {_fmt(total)}.", ""]
    lines += [_table([r | {"pct": _pct(r["n"], total)} for r in t],
                     ["from_status", "to_status", "n", "pct", "stop_changed", "trip_changed"])]

    s = res["skips"]
    lines += [
        "## 3. Stop skips", "",
        f"Contiguous pairs on the same trip where current_stop_sequence went up and the stop_id "
        f"changed. A stop in between counts as skipped if at least {s['min_witness_trips']} trips "
        "on the same route and direction were seen at both ends (same sequence and stop_id) "
        "and at that stop, and this trip instance (vehicle, trip, service date) was never seen "
        "there.", "",
        f"- Same-trip pairs: {_fmt(s['same_trip_pairs'])}, stop_sequence went down to another "
        f"stop: {_fmt(s['stop_seq_decreased'])}",
        f"- Sequence changed but stop_id did not (renumbered in place): up "
        f"{_fmt(s['renumbered_up'])}, down {_fmt(s['renumbered_down'])}",
        f"- Advances: {_fmt(s['advances'])}, with a skipped stop: {_fmt(s['skip_pairs'])} "
        f"({_pct(s['skip_pairs'], s['advances'])}), stops skipped: {_fmt(s['stops_skipped'])}",
        f"- Jumps whose in-between stops the same trip showed anyway (not skips): "
        f"{_fmt(s['jumps_walked_back'])}",
        f"- With any single witness trip instead: {_fmt(s['skip_pairs_any_witness'])}",
        f"- Gap p50/p95 s, all advances: {_fmt(s['gap_p50'])} / {_fmt(s['gap_p95'])}; "
        f"skip pairs: {_fmt(s['skip_gap_p50'])} / {_fmt(s['skip_gap_p95'])}",
        "",
        "Advances by number of stops skipped (0 = moved to the next stop):", "",
        _table(s["by_size"]),
        _table(s["by_route"]),
        _table(s["by_status"]),
        "stop_sequence going down on the same trip:", "",
        _table(s["decreases"]),
        "Examples:", "",
        _table(s["examples"]),
        "### Stop visits without STOPPED_AT", "",
        f"A visit is a run of observations at one stop_id of one trip. "
        f"{_fmt(s['visits']['visits'])} visits, "
        f"{_fmt(s['visits']['without_stopped'])} "
        f"({_pct(s['visits']['without_stopped'], s['visits']['visits'])}) never show STOPPED_AT.", "",
        _table(s["visit_statuses"]),
        _table(s["visits_by_route"]),
    ]

    u = res["updated_at"]
    pairs = sum(r["pairs"] for r in u["by_kind"])
    back = sum(r["backwards"] for r in u["by_kind"])
    lines += [
        "## 4. updated_at going backwards", "",
        f"All consecutive observations of a vehicle. Backwards: {_fmt(back)} of {_fmt(pairs)} "
        f"({_pct(back, pairs)}).", "",
        _table(u["by_kind"]),
        "Largest:", "",
        _table(u["examples"]),
    ]

    r = res["revenue"]
    lines += [
        "## 5. NON_REVENUE", "",
        f"- Vehicles: {_fmt(r['vehicles'])}, ever NON_REVENUE: {_fmt(r['ever_non_revenue'])}, "
        f"only NON_REVENUE: {_fmt(r['only_non_revenue'])}, seen as both: {_fmt(r['both'])}",
        f"- Observations NON_REVENUE: {_fmt(r['non_revenue_observations'])} of "
        f"{_fmt(r['observations'])} ({_pct(r['non_revenue_observations'], r['observations'])}), "
        f"other or missing value: {_fmt(r['other_observations'])}",
        "",
        _table(r["by_route"]),
        "Revenue flips in contiguous pairs:", "",
        _table(r["flips"]),
    ]

    z = res["resets"]
    lines += [
        "## 6. Resets", "",
        f"- Resets: {_fmt(z['resets'])}, first on their connection: {_fmt(z['first_in_conn'])}, "
        f"mid-connection: {_fmt(z['mid_connection'])} "
        f"(right after another reset: {_fmt(z['mid_right_after_reset'])})",
        f"- Connections starting with a seq 0 reset: {_fmt(z['conns_starting_with_reset'])} of "
        f"{_fmt(z['conns'])}",
        f"- First resets carry {_fmt(z['first_sizes']['min_vehicles'])} to "
        f"{_fmt(z['first_sizes']['max_vehicles'])} vehicles",
        "",
        _table(z["mid"]),
    ]

    lat = res["latency"]
    lat_cols = ["grp", "n", "p50", "p95", "negative", "min_s", "max_s", "n_all", "p50_all", "p95_all"]
    lat_hdr = ["group", "first sightings", "p50 s", "p95 s", "negative", "min s", "max s",
               "all add/update", "all p50 s", "all p95 s"]
    lines += [
        "## 7. Feed latency", "",
        "received_at minus updated_at. First sighting = the first time a vehicle's updated_at "
        "value shows up, so re-sent unchanged timestamps don't count twice.", "",
    ]
    for name in GROUPS:
        lines += [_table(lat[name], lat_cols, lat_hdr)]
    lines += ["First sightings more than 60 s old, by what came before:", "", _table(lat["over_60s"])]

    n = res["null_stops"]
    runs = n["runs"]
    lines += [
        "## 8. Rows with no stop", "",
        f"- Add/update rows with null stop or stop_sequence: {_fmt(n['add_update_rows'])}, "
        f"reset entries: {_fmt(n['reset_rows'])}, vehicles: {_fmt(n['vehicles'])}",
        f"- Only stop_sequence null: {_fmt(n['seq_only_null'])}, only stop null: "
        f"{_fmt(n['stop_only_null'])}",
        f"- Runs: {_fmt(runs['runs'])} over {_fmt(runs['vehicles'])} vehicles, "
        f"duration p50/p95 s: {_fmt(runs['duration_p50'])} / {_fmt(runs['duration_p95'])}, "
        f"ended at a stop: {_fmt(runs['ended_at_stop'])}",
        "",
        "Add/update rows by route, status and revenue:", "",
        _table(n["breakdown"]),
        "What comes before and after each run:", "",
        _table(n["run_context"]),
    ]
    f = res["flip_backs"]
    flip_cols = ["n", "p50", "p90", "p95", "p99", "max_s", "obs_p50", "over_30s", "over_60s"]
    flip_hdr = ["n", "away p50 s", "p90 s", "p95 s", "p99 s", "max s", "obs away p50",
                "over 30 s", "over 60 s"]
    lines += [
        "## 9. Flip-backs", "",
        "Stop A, then a neighbouring stop B, then A again, on one trip with nothing in between. "
        "Away = first observation at B to the first one back at A (updated_at).", "",
        _table(f["by_pattern"], ["pattern"] + flip_cols, ["pattern"] + flip_hdr),
        "Ahead and back, by route:", "",
        _table(f["by_route"], ["route_id"] + flip_cols, ["route"] + flip_hdr),
    ]

    sp = res["speeds"]
    sp_cols = ["pairs", "no_position", "no_time_gap", "p50", "p95", "p99", "p999", "max_mps",
               "over_25", "over_35", "over_50"]
    sp_hdr = ["pairs", "no position", "no time gap", "p50 m/s", "p95", "p99", "p99.9", "max",
              "> 25 m/s", "> 35 m/s", "> 50 m/s"]
    lines += [
        "## 10. Implied speed at stop changes", "",
        "Advances from section 3: straight-line distance between the two vehicle positions over "
        "the updated_at gap.", "",
        "By number of stops skipped:", "",
        _table(sp["by_size"], ["skipped"] + sp_cols, ["skipped"] + sp_hdr),
        "No skipped stop, by route:", "",
        _table(sp["by_route"], ["route_id"] + sp_cols, ["route"] + sp_hdr),
        "Fastest:", "",
        _table(sp["fastest"]),
    ]
    return "\n".join(lines).rstrip() + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Profile bronze vehicle events.")
    parser.add_argument("--root", type=Path, default=Path("data/bronze/mbta"),
                        help="bronze root holding stream=vehicles/")
    parser.add_argument("--out", type=Path, help="write the report here instead of stdout")
    parser.add_argument("--min-witness-trips", type=int, default=DEFAULT_MIN_WITNESS_TRIPS)
    args = parser.parse_args(argv)

    report = render(profile(args.root, args.min_witness_trips))
    if args.out:
        args.out.write_text(report, encoding="utf-8")
    else:
        sys.stdout.write(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
