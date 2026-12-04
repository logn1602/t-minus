"""A tiny hand-written GTFS static feed for tests, shaped like the MBTA's.

Red (subway) runs Alpha - Beta and then branches to Gamma or Delta, so each
direction has two typical patterns, plus an atypical short turn. Alpha has a
platform, two track stop_ids and an entrance. Green-X (light rail) has a
typical pattern in direction 0 but only a canonical one and a diversion in
direction 1. Bus1 is a bus route. stop_times rows are out of order, and
r1-0 uses stop_sequence 1, 9, 10 so a text sort would get it wrong.

Calendar: s1 runs weekdays and s2 weekends, 2026-11-26 to 2027-04-03.
Thanksgiving (Thu 11-26) swaps s1 for the holiday service h1 (typicality 3),
and on Tue 12-01 Green-X also has m1, a planned modified service
(typicality 4). b1 is the bus service.
"""

import textwrap
import zipfile
from pathlib import Path

VERSION = "Winter 2027, 2026-12-03T14:41:27+00:00, version D"


def _csv(text):
    return textwrap.dedent(text).lstrip()


FILES = {
    "agency.txt": """
        agency_id,agency_name,agency_url,agency_timezone
        1,MBTA,http://www.mbta.com,America/New_York
        """,
    "stops.txt": """
        stop_id,stop_name,stop_desc,platform_code,platform_name,stop_lat,stop_lon,location_type,parent_station,vehicle_type
        place-a,Alpha,,,,42.3960,-71.1420,1,,
        a1,Alpha,Alpha - Red Line,,Red Line,42.3961,-71.1421,0,place-a,1
        A-01,Alpha,Alpha - Red Line - Track 1,1,Track 1,42.3962,-71.1422,0,place-a,1
        A-02,Alpha,Alpha - Red Line - Track 2,2,Track 2,42.3963,-71.1423,0,place-a,1
        door-a,Alpha - Main Street,,,,42.3964,-71.1424,2,place-a,
        place-b,Beta,,,,42.3880,-71.1190,1,,
        b0,Beta,Beta - Red Line - Southbound,,Southbound,42.3881,-71.1191,0,place-b,1
        b1,Beta,Beta - Red Line - Northbound,,Northbound,42.3882,-71.1192,0,place-b,1
        place-c,Gamma,,,,42.2840,-71.0640,1,,
        c0,Gamma,Gamma - Red Line,,Exit Only,42.2841,-71.0641,0,place-c,1
        c1,Gamma,Gamma - Red Line,,Red Line,42.2842,-71.0642,0,place-c,1
        place-d,Delta,,,,42.2070,-71.0010,1,,
        d0,Delta,Delta - Red Line,,Exit Only,42.2071,-71.0011,0,place-d,1
        d1,Delta,Delta - Red Line,,Red Line,42.2072,-71.0012,0,place-d,1
        place-g,Gee,,,,42.3500,-71.1000,1,,
        g0,Gee,Gee - Green Line,,Westbound,42.3501,-71.1001,0,place-g,0
        g1,Gee,Gee - Green Line,,Eastbound,42.3502,-71.1002,0,place-g,0
        place-h,Aitch,,,,42.3400,-71.1200,1,,
        h0,Aitch,Aitch - Green Line,,Westbound,42.3401,-71.1201,0,place-h,0
        h1,Aitch,Aitch - Green Line,,Eastbound,42.3402,-71.1202,0,place-h,0
        bus1,Main St @ Elm St,,,,42.3000,-71.1000,0,,3
        bus2,Elm St @ Oak St,,,,42.3010,-71.1010,0,,3
        """,
    "routes.txt": """
        route_id,agency_id,route_short_name,route_long_name,route_type
        Red,1,,Red Line,1
        Green-X,1,X,Green Line X,0
        Bus1,1,1,Main Street,3
        """,
    "route_patterns.txt": """
        route_pattern_id,route_id,direction_id,route_pattern_name,route_pattern_time_desc,route_pattern_typicality,route_pattern_sort_order,representative_trip_id,canonical_route_pattern
        Red-3-0,Red,0,Alpha - Delta,,1,100011,r3-0,1
        Red-1-0,Red,0,Alpha - Gamma,,1,100010,r1-0,1
        Red-9-0,Red,0,Beta - Gamma,Early mornings only,3,100019,r9-0,2
        Red-1-1,Red,1,Gamma - Alpha,,1,100020,r1-1,1
        Red-3-1,Red,1,Delta - Alpha,,1,100021,r3-1,1
        Green-X-1-0,Green-X,0,Gee - Aitch,,1,200010,g-0,1
        Green-X-1-1,Green-X,1,Aitch - Gee,,5,200020,g-1,1
        Green-X-4-1,Green-X,1,Aitch - Gee via shuttle,,4,200021,g-4-1,2
        Bus1-0,Bus1,0,Main St - Elm St,,1,300010,bus-0,1
        """,
    "trips.txt": """
        route_id,service_id,trip_id,direction_id,route_pattern_id
        Red,s1,r1-0,0,Red-1-0
        Red,s1,r1-0-b,0,Red-1-0
        Red,s1,r3-0,0,Red-3-0
        Red,s1,r9-0,0,Red-9-0
        Red,s1,r1-1,1,Red-1-1
        Red,s1,r3-1,1,Red-3-1
        Green-X,s1,g-0,0,Green-X-1-0
        Green-X,s1,g-1,1,Green-X-1-1
        Green-X,s1,g-4-1,1,Green-X-4-1
        Bus1,b1,bus-0,0,Bus1-0
        Red,s2,r1-0-w,0,Red-1-0
        Green-X,s2,g-0-w,0,Green-X-1-0
        Red,h1,r1-0-h,0,Red-1-0
        Green-X,h1,g-0-h,0,Green-X-1-0
        Green-X,m1,g-0-m,0,Green-X-1-0
        """,
    "calendar.txt": """
        service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date
        s1,1,1,1,1,1,0,0,20261126,20270403
        s2,0,0,0,0,0,1,1,20261126,20270403
        b1,1,1,1,1,1,1,1,20261126,20270403
        """,
    "calendar_dates.txt": """
        service_id,date,exception_type
        s1,20261126,2
        h1,20261126,1
        m1,20261201,1
        """,
    "calendar_attributes.txt": """
        service_id,service_description,service_schedule_name,service_schedule_type,service_schedule_typicality
        s1,Weekday schedule,Weekday,Weekday,1
        s2,Weekend schedule,Weekend,Saturday,1
        h1,Holiday (Sunday schedule),Thanksgiving Day,Sunday,3
        m1,Weekday schedule (modified service),Weekday,Weekday,4
        b1,Bus schedule,Weekday,Weekday,1
        """,
    "stop_times.txt": """
        trip_id,arrival_time,departure_time,stop_id,stop_sequence
        r1-0,05:20:00,05:20:00,c0,10
        r3-1,05:00:00,05:00:00,d1,1
        r1-0,05:00:00,05:00:00,a1,1
        r1-0-b,06:00:00,06:00:00,a1,1
        r1-0-b,06:10:00,06:10:00,b0,9
        r1-0,05:10:00,05:10:00,b0,9
        r3-0,05:00:00,05:00:00,a1,1
        r3-0,05:10:00,05:10:00,b0,2
        r3-0,05:30:00,05:30:00,d0,3
        r9-0,04:50:00,04:50:00,b0,1
        r9-0,05:00:00,05:00:00,c0,2
        r1-1,05:00:00,05:00:00,c1,1
        r1-1,05:10:00,05:10:00,b1,2
        r1-1,05:20:00,05:20:00,a1,3
        r3-1,05:10:00,05:10:00,b1,2
        r3-1,05:30:00,05:30:00,a1,3
        g-0,05:00:00,05:00:00,g0,1
        g-0,05:05:00,05:05:00,h0,2
        g-1,05:00:00,05:00:00,h1,1
        g-1,05:05:00,05:05:00,g1,2
        g-4-1,05:00:00,05:00:00,h1,1
        g-4-1,05:20:00,05:20:00,g1,2
        bus-0,05:00:00,05:00:00,bus1,1
        bus-0,05:05:00,05:05:00,bus2,2
        """,
}


def feed_info(version=VERSION, start="20261126", end="20270403"):
    return (
        "feed_publisher_name,feed_publisher_url,feed_lang,feed_start_date,"
        "feed_end_date,feed_version,feed_contact_email,feed_id\n"
        f'MBTA,http://www.mbta.com,EN,{start},{end},"{version}",developer@mbta.com,mbta-ma-us\n'
    )


def write_gtfs(path, version=VERSION, start="20261126", end="20270403", **files) -> Path:
    """Write the fixture feed to path as a zip and return path.

    Keyword arguments replace a file by its stem (stops="...") with new CSV
    text, or drop it when None. The zip bytes depend only on the content."""
    content = {name: _csv(text) for name, text in FILES.items()}
    content["feed_info.txt"] = feed_info(version, start, end)
    for stem, text in files.items():
        if text is None:
            content.pop(f"{stem}.txt", None)
        else:
            content[f"{stem}.txt"] = _csv(text)
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        for name in sorted(content):
            info = zipfile.ZipInfo(name, date_time=(2026, 12, 3, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            z.writestr(info, content[name])
    return path
