"""Gold behaviour on small hand-built timetables and feeds with known answers."""

from datetime import date, datetime, time
import hashlib
import io
from pathlib import Path
import sys
import tempfile
import unittest
from zoneinfo import ZoneInfo
import zipfile

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "pipelines"), str(ROOT / "ingestion")]

from google.transit import gtfs_realtime_pb2 as rt  # noqa: E402

from ingest import collect  # noqa: E402
import synthetic  # noqa: E402
from wtb import bronze, gold, silver_realtime, silver_static  # noqa: E402
from wtb.lake import Lake  # noqa: E402
from wtb.spark import get_spark  # noqa: E402

SYDNEY = ZoneInfo("Australia/Sydney")
WED, SAT = date(2026, 12, 16), date(2026, 12, 19)
STOPS = "ABCD"
STOP_DIST = {"A": 0, "B": 250, "C": 480, "D": 600, "E": 700}  # metres along shapes S1/S2
lon_at = lambda dist: round(151.2 + dist / 100000, 6)


class FixedSession:
    def __init__(self, payload):
        self.payload, self.status_code, self.headers = payload, 200, {}

    def get(self, *args, **kwargs):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def iter_content(self, chunk_size):
        yield self.payload


def gtfs(trips, with_dist=True, minutes_apart=5, stops=STOPS):
    """trips: {trip_id: (first stop minute after service-day origin, shape_id)} over `stops`."""
    times = ["trip_id,arrival_time,departure_time,stop_id,stop_sequence,shape_dist_traveled"]
    for trip_id, (start, _) in trips.items():
        for i, stop in enumerate(stops):
            m = start + i * minutes_apart
            hhmm = f"{m // 60:02d}:{m % 60:02d}:00"
            times.append(f"{trip_id},{hhmm},{hhmm},{stop},{i + 1},{STOP_DIST[stop] if with_dist else ''}")
    shapes = ["shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence,shape_dist_traveled"]
    for shape_id, lat in (("S1", -33.8), ("S2", -33.9)):
        for i, dist in enumerate(range(0, 800, 100)):
            shapes.append(f"{shape_id},{lat},{lon_at(dist)},{i + 1},{dist if with_dist else ''}")
    tables = {
        "routes.txt": "route_id,route_short_name,route_type\nR1,100,700\n",
        "trips.txt": "route_id,service_id,trip_id,direction_id,shape_id\n"
                     + "".join(f"R1,ALL,{t},0,{shape}\n" for t, (_, shape) in trips.items()),
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\n"
                     + "".join(f"{s},Stop {s},-33.8,{lon_at(STOP_DIST[s])}\n" for s in stops),
        "stop_times.txt": "\n".join(times) + "\n",
        "calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                        "ALL,1,1,1,1,1,1,1,20261201,20270131\n",
        "shapes.txt": "\n".join(shapes) + "\n",
    }
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, text in tables.items():
            archive.writestr(name, text)
    return buffer.getvalue()


def origin(day):
    """Service-day origin (midnight here: no daylight-saving change in December)."""
    return int(datetime.combine(day, time(0), tzinfo=SYDNEY).timestamp())


def passed_feed(day, trips, minutes_apart=5):
    """One feed after the trips finish, reporting each listed stop as passed.

    trips: {trip_id: (first stop minute, {stop: delay seconds})}"""
    feed = rt.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = max(origin(day) + (start + 30) * 60 for start, _ in trips.values())
    for trip_id, (start, delays) in trips.items():
        update = feed.entity.add(id=f"{trip_id}-{day}").trip_update
        update.trip.trip_id, update.trip.route_id = trip_id, "R1"
        update.trip.start_date = day.strftime("%Y%m%d")
        for i, stop in enumerate(STOPS):
            if stop in delays:
                stu = update.stop_time_update.add(stop_sequence=i + 1, stop_id=stop)
                stu.arrival.delay = delays[stop]
                stu.arrival.time = origin(day) + (start + i * minutes_apart) * 60 + delays[stop]
    return feed.SerializeToString()


class GoldTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("wtb-gold-tests")

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.landing = self.root / "landing"
        self.lake = Lake(self.root / "lake")

    def land(self, kind, payload):
        return collect(FixedSession(payload), kind, self.landing)

    def run_all(self, extra_landing=()):
        bronze.run(self.spark, [self.landing, *extra_landing], self.lake)
        silver_static.run(self.spark, self.lake)
        silver_realtime.run(self.spark, self.lake)
        return gold.run(self.spark, self.lake)

    def table(self, name):
        return self.spark.read.format("delta").load(self.lake.table("gold", name))

    def observations(self):
        return {(r.trip_id, r.start_date, r.from_stop_id + r.to_stop_id): r
                for r in self.table("segment_observations").collect()}

    def test_observations_measure_delay_added_in_sydney_hours_and_service_day_types(self):
        self.land("static", gtfs({"t1": (8 * 60, "S1"), "late": (24 * 60 + 10, "S1")}))
        self.land("realtime", passed_feed(WED, {"t1": (8 * 60, {"A": 60, "B": 90, "C": 300, "D": 310})}))
        self.land("realtime", passed_feed(SAT, {"late": (24 * 60 + 10, {"A": 0, "B": 20, "C": 20, "D": 50})}))
        self.assertEqual(self.run_all()["service_dates_rebuilt"], 2)
        obs = self.observations()
        added = {seg: obs[("t1", WED, seg)].delay_added for seg in ("AB", "BC", "CD")}
        self.assertEqual(added, {"AB": 30, "BC": 210, "CD": 10})
        bc = obs[("t1", WED, "BC")]
        self.assertEqual((bc.scheduled_seconds, bc.actual_seconds), (300, 510))
        self.assertEqual((bc.hour, bc.day_type, bc.quality, bc.direction_id, bc.shape_id),
                         (8, "weekday", "both_passed", 0, "S1"))
        self.assertEqual((bc.delay_at_from, bc.delay_at_to), (90, 300))
        # 24:15 on Saturday's service day is 00:15 on Sunday: hour 0, but still a Saturday trip.
        late = obs[("late", SAT, "BC")]
        self.assertEqual((late.hour, late.day_type, late.delay_added), (0, "saturday", 0))
        self.assertEqual(late.scheduled_departure.timestamp(),
                         datetime(2026, 12, 20, 0, 15, tzinfo=SYDNEY).timestamp())

    def test_a_missing_middle_stop_breaks_the_stretch(self):
        self.land("static", gtfs({"t1": (8 * 60, "S1")}))
        self.land("realtime", passed_feed(WED, {"t1": (8 * 60, {"A": 0, "B": 30, "D": 400})}))
        self.run_all()
        self.assertEqual(set(seg for _, _, seg in self.observations()), {"AB"})  # no B->D jump

    def test_arriving_before_the_previous_stop_is_flagged_and_left_out_of_segment_delay(self):
        self.land("static", gtfs({"t1": (8 * 60, "S1"), "t2": (8 * 60 + 10, "S1")}))
        # t1 reaches B 100 s before it reached A (500 s late at A, 100 s early at B): impossible.
        self.land("realtime", passed_feed(WED, {"t1": (8 * 60, {"A": 500, "B": -100, "C": -90}),
                                                "t2": (8 * 60 + 10, {"A": 0, "B": 20, "C": 30})}))
        self.run_all()
        obs = self.observations()
        self.assertEqual(obs[("t1", WED, "AB")].quality, "implausible")
        self.assertEqual(obs[("t1", WED, "BC")].quality, "both_passed")
        ab = self.table("segment_delay").filter("from_stop_id = 'A' AND day_type = 'all' AND hour IS NULL").first()
        self.assertEqual((ab.samples, ab.median_delay_added), (1, 20))  # t2 only

    def test_segment_delay_statistics_and_rollups(self):
        hour8 = {f"m{i}": (8 * 60 + i, added) for i, added in enumerate([10, 20, 30, 40, 100])}
        hour9 = {"n0": (9 * 60, 50)}
        trips = {**hour8, **hour9}
        self.land("static", gtfs({t: (start, "S1") for t, (start, _) in trips.items()}))
        self.land("realtime", passed_feed(WED, {t: (start, {"A": 0, "B": 0, "C": added, "D": added})
                                                for t, (start, added) in trips.items()}))
        self.run_all()
        rows = {(r.day_type, r.hour): r for r in self.table("segment_delay")
                .filter("from_stop_id = 'B' AND to_stop_id = 'C'").collect()}
        self.assertEqual(set(rows), {("weekday", 8), ("weekday", 9), ("weekday", None),
                                     ("all", 8), ("all", 9), ("all", None)})
        h8 = rows[("weekday", 8)]
        self.assertEqual((h8.samples, h8.trips, h8.median_delay_added, h8.p90_delay_added), (5, 5, 30, 100))
        self.assertAlmostEqual(h8.mean_delay_added, 40)
        self.assertAlmostEqual(h8.share_adding_over_60s, 0.2)
        self.assertEqual((h8.median_scheduled_seconds, h8.median_actual_seconds), (300, 330))
        self.assertEqual(h8.samples_both_passed, 5)
        for key in (("weekday", None), ("all", None)):  # all hours, then all days
            self.assertEqual((rows[key].samples, rows[key].median_delay_added), (6, 30))
            self.assertAlmostEqual(rows[key].mean_delay_added, 250 / 6)
        self.assertEqual(rows[("weekday", 9)].median_delay_added, 50)
        ab = self.table("segment_delay").filter("from_stop_id = 'A' AND hour IS NULL AND day_type = 'all'").first()
        self.assertEqual((ab.samples, ab.median_delay_added, ab.share_adding_over_60s), (6, 0, 0))

    def test_all_days_at_an_hour_combines_day_types_for_that_hour_only(self):
        # B->C adds 100 s on a Wednesday 8am trip, 20 s on a Saturday 8am trip, 500 s at 9am Saturday.
        self.land("static", gtfs({"w8": (8 * 60, "S1"), "s8": (8 * 60, "S1"), "s9": (9 * 60, "S1")}))
        self.land("realtime", passed_feed(WED, {"w8": (8 * 60, {"A": 0, "B": 0, "C": 100})}))
        self.land("realtime", passed_feed(SAT, {"s8": (8 * 60, {"A": 0, "B": 0, "C": 20}),
                                                "s9": (9 * 60, {"A": 0, "B": 0, "C": 500})}))
        self.run_all()
        rows = {(r.day_type, r.hour): (r.samples, r.median_delay_added) for r in self.table("segment_delay")
                .filter("from_stop_id = 'B' AND to_stop_id = 'C'").collect()}
        self.assertEqual(rows[("all", 8)], (2, 20))  # Wednesday and Saturday at 8am, not 9am
        self.assertEqual(rows[("all", 9)], (1, 500))
        self.assertEqual((rows[("weekday", 8)], rows[("saturday", 8)]), ((1, 100), (1, 20)))
        self.assertEqual(rows[("all", None)][0], 3)
        self.assertNotIn(("weekday", 9), rows)  # no weekday 9am trips

    def test_geometry_follows_the_most_common_shape_between_the_two_stops(self):
        self.land("static", gtfs({"t1": (8 * 60, "S1"), "t2": (9 * 60, "S1"), "t3": (10 * 60, "S2")}))
        self.land("realtime", passed_feed(WED, {"t1": (8 * 60, {"A": 0, "B": 0})}))
        self.run_all()
        geo = {r.from_stop_id + r.to_stop_id: r for r in self.table("segment_geometry").collect()}
        self.assertEqual(set(geo), {"AB", "BC", "CD"})
        bc, cd = geo["BC"], geo["CD"]
        self.assertEqual((bc.shape_id, bc.geometry_source, bc.length_m), ("S1", "shape", 230))
        self.assertEqual((bc.from_stop_name, bc.to_stop_name), ("Stop B", "Stop C"))
        # Stop B, the shape points at 300 m and 400 m, then stop C, in order along S1 (lat -33.8).
        self.assertEqual([list(c) for c in bc.coordinates],
                         [[lon_at(250), -33.8], [lon_at(300), -33.8], [lon_at(400), -33.8], [lon_at(480), -33.8]])
        # C->D crosses the 500 m bucket edge; points from both buckets are kept once each.
        self.assertEqual([c[0] for c in cd.coordinates], [lon_at(480), lon_at(500), lon_at(600), lon_at(600)])

    def test_geometry_without_shape_distances_is_a_straight_line(self):
        self.land("static", gtfs({"t1": (8 * 60, "S1")}, with_dist=False))
        self.land("realtime", passed_feed(WED, {"t1": (8 * 60, {"A": 0, "B": 0})}))
        self.run_all()
        ab = self.table("segment_geometry").filter("from_stop_id = 'A'").first()
        self.assertEqual(ab.geometry_source, "straight_line")
        self.assertIsNone(ab.length_m)
        self.assertEqual([list(c) for c in ab.coordinates], [[lon_at(0), -33.8], [lon_at(250), -33.8]])

    def test_only_service_dates_with_changed_arrivals_are_rebuilt(self):
        thu = date(2026, 12, 17)
        self.land("static", gtfs({"t1": (8 * 60, "S1")}))
        self.land("realtime", passed_feed(WED, {"t1": (8 * 60, {"A": 0, "B": 30})}))
        self.assertEqual(self.run_all(), {"service_dates_rebuilt": 1, "geometry_versions": 1})
        self.assertEqual(self.run_all(), {"service_dates_rebuilt": 0, "geometry_versions": 0})

        self.land("realtime", passed_feed(thu, {"t1": (8 * 60, {"A": 0, "B": 45})}))
        self.assertEqual(self.run_all()["service_dates_rebuilt"], 1)
        self.assertEqual({(d, seg): r.delay_added for (_, d, seg), r in self.observations().items()},
                         {(WED, "AB"): 30, (thu, "AB"): 45})

        # Later reports finish more of Wednesday's trip: only Wednesday is rebuilt.
        self.land("realtime", passed_feed(WED, {"t1": (8 * 60, {"B": 30, "C": 100})}))
        self.assertEqual(self.run_all()["service_dates_rebuilt"], 1)
        self.assertEqual({(d, seg): r.delay_added for (_, d, seg), r in self.observations().items()},
                         {(WED, "AB"): 30, (WED, "BC"): 70, (thu, "AB"): 45})
        rows = self.table("segment_delay").filter("day_type = 'all' AND hour IS NULL AND from_stop_id = 'A'").first()
        self.assertEqual(rows.samples, 2)  # aggregates see both dates

    def test_each_service_date_uses_the_timetable_in_effect(self):
        old = gtfs({"t1": (8 * 60, "S1")})
        sha = lambda payload: hashlib.sha256(payload).hexdigest()
        # Pick a newer timetable whose checksum sorts *before* the old one, so ordering
        # versions by checksum instead of by when they were seen gives the wrong answer.
        new = next(p for p in (gtfs({"t1": (8 * 60 + m, "S1")}) for m in range(1, 60)) if sha(p) < sha(old))
        self.land("static", old)
        self.run_all()
        self.land("static", new)
        self.run_all()
        versions = {r.feed_version: r for r in self.spark.read.format("delta")
                    .load(self.lake.table("silver", "feed_versions")).collect()}
        oldest, newest = sorted(versions, key=lambda v: versions[v].first_seen)
        picked = {r.start_date: r.feed_version
                  for r in gold.version_by_date(self.spark, self.lake, [date(2020, 1, 1), date(2030, 1, 1)]).collect()}
        # Before any timetable was seen: the oldest; long after: the newest, even if seen the same day.
        self.assertEqual(picked, {date(2020, 1, 1): oldest, date(2030, 1, 1): newest})

    def test_synthetic_peak_hotspot_shows_in_peak_hours_only_and_on_the_map(self):
        # Five stops: the first stretch is often unmeasurable (before departure every stop is
        # a delay-0 placeholder, as in real feeds) and the last stop is never confirmed, so
        # C->D is the non-hotspot stretch that is reliably measured.
        static = self.land("static", gtfs({"t1": (8 * 60, "S1"), "t2": (8 * 60 + 30, "S1"),
                                           "t7": (12 * 60, "S1")}, stops="ABCDE"))
        hotspot = {"route_id": "R1", "from_stop_id": "B", "to_stop_id": "C", "extra_seconds": 300,
                   "peak_only": True}
        run = synthetic.generate(static / "feed.zip", self.root / "synthetic", WED, ["100"], time(7, 45),
                                 time(12, 30), step=30, hotspots=[hotspot], seed=4)  # TfNSW-like dropping
        self.run_all(extra_landing=[run / "bronze"])
        rows = {(r.hour, r.from_stop_id + r.to_stop_id): r.median_delay_added for r in
                self.table("segment_delay").filter("day_type = 'weekday' AND hour IS NOT NULL").collect()}
        self.assertGreaterEqual(rows[(8, "BC")], 240)
        self.assertLess(abs(rows[(12, "BC")]), 60)  # 12:05 is off-peak
        self.assertLess(abs(rows[(8, "CD")]), 60)
        self.assertEqual(max(rows, key=rows.get), (8, "BC"))

        collection = gold.geojson(self.spark, self.lake, "100", day_type="weekday", hour=8)
        by_stretch = {(f["properties"]["from"], f["properties"]["to"]): f for f in collection["features"]}
        self.assertEqual(by_stretch[("Stop B", "Stop C")]["properties"]["stroke"], "#c62828")  # red
        self.assertEqual(by_stretch[("Stop B", "Stop C")]["geometry"]["coordinates"][0], [lon_at(250), -33.8])
        with self.assertRaisesRegex(ValueError, "No route"):
            gold.geojson(self.spark, self.lake, "999")


if __name__ == "__main__":
    unittest.main()
