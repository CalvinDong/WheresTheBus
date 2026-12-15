"""Generate synthetic realtime snapshots with known delay hotspots.

Trips come from a real static GTFS bundle. Each trip accumulates small random
delay on every stop-to-stop segment plus extra delay on chosen "hotspot"
segments. Snapshots are written through the same Bronze path as real data, and
ground_truth.json records the hotspots so later layers (Silver/Gold) can be
checked: the pipeline should rediscover exactly these segments.

Like the real TfNSW feed, a stop drops out of the feed once the bus passes it: it
lingers for passed_linger seconds (default 10, which with 60 s polling catches about
the share of passed reports seen in real data), and a trip leaves the feed once it
has no stops left to report.

Example:
    python ingestion/synthetic.py data/bronze/gtfs_static/.../feed.zip \\
        --date 2026-12-16 --route 333 --route 370 --start 06:00 --end 10:00
"""

import argparse
from collections import Counter
import csv
from datetime import date, datetime, time as dtime
import io
import json
import logging
from pathlib import Path
import random
from uuid import uuid4
import zipfile
from zoneinfo import ZoneInfo

from google.transit import gtfs_realtime_pb2

from ingest import collect, write_json

SYDNEY = ZoneInfo("Australia/Sydney")
PEAK_HOURS = (range(7, 10), range(16, 19))  # local hour of the segment's scheduled start
LOOKAHEAD = 600  # seconds a trip appears in the feed before its first stop
LINGER = 120  # seconds a trip stays in the feed after its last stop (if it has stops to show)
PASSED_LINGER = 10  # seconds a passed stop stays in the feed, like TfNSW
LOG = logging.getLogger(__name__)


def parse_gtfs_time(value):
    """GTFS times are seconds after service-day noon minus 12h and may exceed 24:00."""
    hours, minutes, seconds = (int(part) for part in value.strip().split(":"))
    return hours * 3600 + minutes * 60 + seconds


def service_day_origin(service_date):
    """Epoch seconds of 'noon minus 12h' local time; correct across DST changes."""
    noon = datetime.combine(service_date, dtime(12), tzinfo=SYDNEY)
    return int(noon.timestamp()) - 12 * 3600


def read_table(archive, name):
    with archive.open(name) as raw:
        yield from csv.DictReader(io.TextIOWrapper(raw, "utf-8-sig"))


def active_services(archive, service_date):
    day = service_date.strftime("%Y%m%d")
    weekday = service_date.strftime("%A").lower()
    names = set(archive.namelist())
    active = set()
    if "calendar.txt" in names:
        for row in read_table(archive, "calendar.txt"):
            if row["start_date"] <= day <= row["end_date"] and row[weekday] == "1":
                active.add(row["service_id"])
    if "calendar_dates.txt" in names:
        for row in read_table(archive, "calendar_dates.txt"):
            if row["date"] == day:
                (active.add if row["exception_type"] == "1" else active.discard)(row["service_id"])
    return active


def load_trips(static_zip, service_date, routes):
    """Return {trip_id: trip} for the routes, each with ordered timed stops."""
    with zipfile.ZipFile(static_zip) as archive:
        wanted = set(routes)
        route_ids = {row["route_id"] for row in read_table(archive, "routes.txt")
                     if row["route_id"] in wanted or row.get("route_short_name") in wanted}
        if not route_ids:
            raise ValueError(f"No routes match {sorted(wanted)}")
        services = active_services(archive, service_date)
        trips = {row["trip_id"]: {"trip_id": row["trip_id"], "route_id": row["route_id"],
                                  "direction_id": row.get("direction_id", ""), "stops": []}
                 for row in read_table(archive, "trips.txt")
                 if row["route_id"] in route_ids and row["service_id"] in services}
        if not trips:
            raise ValueError(f"No trips for {sorted(wanted)} run on {service_date}")
        for row in read_table(archive, "stop_times.txt"):
            trip = trips.get(row["trip_id"])
            arrival = row.get("arrival_time") or row.get("departure_time")
            if trip is not None and arrival:  # untimed stops cannot be scheduled against
                trip["stops"].append((int(row["stop_sequence"]), row["stop_id"], parse_gtfs_time(arrival)))
    for trip in trips.values():
        trip["stops"].sort()
    return {trip_id: trip for trip_id, trip in trips.items() if len(trip["stops"]) >= 2}


def choose_hotspots(trips, count, rng):
    """Pick segments from each route/direction's most common stop pattern."""
    patterns = Counter((t["route_id"], t["direction_id"], tuple(s[1] for s in t["stops"]))
                       for t in trips.values())
    seen, candidates = set(), []
    for (route_id, direction_id, stops), _ in patterns.most_common():
        if (route_id, direction_id) in seen:
            continue
        seen.add((route_id, direction_id))
        candidates += [(route_id, a, b) for a, b in zip(stops, stops[1:])]
    picks = rng.sample(candidates, min(count, len(candidates)))
    return [{"route_id": route_id, "from_stop_id": a, "to_stop_id": b,
             "extra_seconds": rng.randrange(120, 361, 30), "peak_only": rng.random() < 0.5}
            for route_id, a, b in picks]


def is_peak(epoch):
    hour = datetime.fromtimestamp(epoch, SYDNEY).hour
    return any(hour in hours for hours in PEAK_HOURS)


def simulate(trips, service_date, hotspots, rng, noise_seconds=10):
    """Give each trip actual per-stop delays (seconds)."""
    origin = service_day_origin(service_date)
    lookup = {(h["route_id"], h["from_stop_id"], h["to_stop_id"]): h for h in hotspots}
    for trip_id in sorted(trips):  # sorted so a seed always reproduces the same run
        trip = trips[trip_id]
        delay = rng.randint(-30, 90)
        delays = [delay]
        for (_, a, start), (_, b, _) in zip(trip["stops"], trip["stops"][1:]):
            delay += round(rng.gauss(0, noise_seconds))
            hotspot = lookup.get((trip["route_id"], a, b))
            if hotspot and (not hotspot["peak_only"] or is_peak(origin + start)):
                delay += hotspot["extra_seconds"]
            delays.append(delay)
        trip["delays"] = delays
    return origin


def build_feed(trips, origin, service_date, now, passed_linger=PASSED_LINGER):
    """Feed as seen at `now`: passed stops carry actual delay, later stops a naive prediction.

    A passed stop is shown only while now - arrival < passed_linger (None keeps every
    passed stop, 0 drops it the moment the bus arrives).
    """
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.incrementality = gtfs_realtime_pb2.FeedHeader.FULL_DATASET
    feed.header.timestamp = now
    for trip_id in sorted(trips):
        trip = trips[trip_id]
        actual = [origin + sched + delay for (_, _, sched), delay in zip(trip["stops"], trip["delays"])]
        if not actual[0] - LOOKAHEAD <= now <= actual[-1] + LINGER:
            continue
        known = 0  # prediction before departure: on time
        shown = []
        for (sequence, stop_id, sched), delay, arrived in zip(trip["stops"], trip["delays"], actual):
            if arrived <= now:
                known = delay
                if passed_linger is not None and now - arrived >= passed_linger:
                    continue  # passed long enough ago to have dropped out of the feed
                shown.append((sequence, stop_id, sched, delay))
            else:
                # A stop not yet reached is never predicted in the past, so time <= now means passed.
                shown.append((sequence, stop_id, sched, max(known, now + 1 - (origin + sched))))
        if not shown:
            continue  # nothing left to report: the trip leaves the feed
        entity = feed.entity.add(id=trip_id)
        update = entity.trip_update
        update.trip.trip_id = trip_id
        update.trip.route_id = trip["route_id"]
        update.trip.start_date = service_date.strftime("%Y%m%d")
        update.trip.schedule_relationship = gtfs_realtime_pb2.TripDescriptor.SCHEDULED
        update.timestamp = now
        for sequence, stop_id, sched, delay in shown:
            stu = update.stop_time_update.add(stop_sequence=sequence, stop_id=stop_id)
            stu.arrival.delay = delay
            stu.arrival.time = origin + sched + delay
    return feed


class _FixedSession:
    """Serves one payload through collect(), like the real HTTP session."""

    def __init__(self, payload):
        self.payload = payload
        self.status_code, self.headers = 200, {}

    def get(self, *args, **kwargs):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def iter_content(self, chunk_size):
        yield self.payload


def generate(static_zip, output, service_date, routes, start, end, step=60,
             hotspot_count=3, hotspots=None, seed=0, passed_linger=PASSED_LINGER):
    """Write snapshots for [start, end] local time; returns the run folder."""
    if step < 1 or end <= start:
        raise ValueError("Need a positive step and end after start")
    if passed_linger is not None and passed_linger < 0:
        raise ValueError("passed_linger must be zero or more seconds")
    rng = random.Random(seed)
    trips = load_trips(static_zip, service_date, routes)
    if hotspots is None:
        hotspots = choose_hotspots(trips, hotspot_count, rng)
    origin = simulate(trips, service_date, hotspots, rng)
    run = output / f"run={datetime.now().strftime('%Y%m%dT%H%M%S')}_{uuid4().hex[:8]}"
    first = int(datetime.combine(service_date, start, tzinfo=SYDNEY).timestamp())
    last = int(datetime.combine(service_date, end, tzinfo=SYDNEY).timestamp())
    snapshots = 0
    for now in range(first, last + 1, step):
        feed = build_feed(trips, origin, service_date, now, passed_linger)
        collect(_FixedSession(feed.SerializeToString()), "realtime", run)
        snapshots += 1
    write_json(run / "ground_truth.json", {
        "schema_version": 1, "static_zip": str(static_zip), "service_date": service_date.isoformat(),
        "routes": sorted(routes), "window_local": [start.isoformat(), end.isoformat()],
        "step_seconds": step, "seed": seed, "passed_linger_seconds": passed_linger,
        "trip_count": len(trips), "snapshot_count": snapshots,
        "peak_hours_local": [[h.start, h.stop] for h in PEAK_HOURS], "hotspots": hotspots,
    })
    LOG.info("Wrote %d synthetic snapshots for %d trips: %s", snapshots, len(trips), run)
    return run


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("static_zip", type=Path, help="Bronze static feed.zip")
    parser.add_argument("--date", type=date.fromisoformat, required=True, help="Service date YYYY-MM-DD")
    parser.add_argument("--route", action="append", required=True, help="route_id or route_short_name; repeatable")
    parser.add_argument("--start", type=dtime.fromisoformat, default=dtime(6))
    parser.add_argument("--end", type=dtime.fromisoformat, default=dtime(10))
    parser.add_argument("--step", type=int, default=60, help="Seconds between snapshots")
    parser.add_argument("--hotspots", type=int, default=3, help="Number of hotspot segments")
    parser.add_argument("--seed", type=int, default=0)
    linger = parser.add_mutually_exclusive_group()
    linger.add_argument("--passed-linger", type=int, default=PASSED_LINGER,
                        help="Seconds a passed stop stays in the feed (default 10, like TfNSW; 0 drops at once)")
    linger.add_argument("--keep-passed", action="store_true",
                        help="Keep every passed stop in the feed (easier to inspect, unlike TfNSW)")
    parser.add_argument("--output", type=Path, default=Path("data/synthetic"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("ingest").setLevel(logging.WARNING)  # one line per snapshot is noise here
    try:
        generate(args.static_zip, args.output, args.date, args.route, args.start, args.end,
                 args.step, args.hotspots, seed=args.seed,
                 passed_linger=None if args.keep_passed else args.passed_linger)
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
