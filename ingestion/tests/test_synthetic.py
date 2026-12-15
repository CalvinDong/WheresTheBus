from datetime import date, datetime, time
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import unittest
from zoneinfo import ZoneInfo
import zipfile

from google.transit import gtfs_realtime_pb2
from synthetic import build_feed, generate, load_trips, simulate

SYDNEY = ZoneInfo("Australia/Sydney")
SCRIPT = Path(__file__).resolve().parents[1] / "synthetic.py"
WEDNESDAY = date(2026, 12, 16)
B_TO_C = {"route_id": "R1", "from_stop_id": "B", "to_stop_id": "C", "extra_seconds": 300}

TABLES = {
    "routes.txt": "route_id,route_short_name\nR1,100\nR2,200\n",
    "calendar.txt": (
        "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
        "WK,1,1,1,1,1,0,0,20261201,20261231\n"
        "WK2,1,1,1,1,1,0,0,20261201,20261231\n"
        "SAT,0,0,0,0,0,1,0,20261201,20261231\n"
    ),
    "calendar_dates.txt": "service_id,date,exception_type\nXMAS,20261216,1\nWK2,20261216,2\n",
    "trips.txt": (
        "route_id,service_id,trip_id,direction_id\n"
        "R1,WK,t1,0\nR1,WK,t2,0\nR1,SAT,t3,0\nR2,WK,t4,0\nR1,XMAS,t5,0\n"
        "R1,WK2,t6,0\nR1,WK,t7,0\nR1,WK,late,0\n"
    ),
}


def trip_rows(trip_id, first_minute):
    """Stops A-D five minutes apart, starting first_minute after service-day origin."""
    rows = []
    for index, stop in enumerate("ABCD"):
        minutes = first_minute + index * 5
        rows.append(f"{trip_id},{minutes // 60:02d}:{minutes % 60:02d}:00,"
                    f"{minutes // 60:02d}:{minutes % 60:02d}:00,{stop},{index + 1}")
    return rows


def write_static(path):
    stop_times = ["trip_id,arrival_time,departure_time,stop_id,stop_sequence"]
    starts = {"t1": 8 * 60, "t2": 8 * 60 + 30, "t3": 8 * 60, "t4": 8 * 60, "t5": 8 * 60 + 15,
              "t6": 8 * 60, "t7": 12 * 60, "late": 24 * 60 + 10}
    for trip_id, start in starts.items():
        stop_times += trip_rows(trip_id, start)
    with zipfile.ZipFile(path, "w") as archive:
        for name, text in TABLES.items():
            archive.writestr(name, text)
        archive.writestr("stop_times.txt", "\n".join(stop_times) + "\n")


def snapshots(run):
    feeds = []
    for metadata_file in run.rglob("metadata.json"):
        feed = gtfs_realtime_pb2.FeedMessage()
        feed.ParseFromString((metadata_file.parent / "feed.pb").read_bytes())
        feeds.append((json.loads(metadata_file.read_text()), feed))
    return sorted(feeds, key=lambda item: item[1].header.timestamp)


def observed_delays(run):
    """Delay per trip and stop once the bus has passed it (arrival time <= feed time)."""
    final = {}
    for _, feed in snapshots(run):
        for entity in feed.entity:
            for stu in entity.trip_update.stop_time_update:
                if stu.arrival.time <= feed.header.timestamp:
                    final.setdefault(entity.id, {})[stu.stop_id] = stu.arrival.delay
    return final


def increments(delays):
    return {f"{a}{b}": delays[b] - delays[a] for a, b in zip("ABC", "BCD")}


class SyntheticTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.static = self.root / "feed.zip"
        write_static(self.static)

    def run_generator(self, start, end, hotspots=None, **kwargs):
        return generate(self.static, self.root / "out", WEDNESDAY, ["100"], start, end,
                        hotspots=hotspots, **kwargs)

    def test_only_trips_running_on_the_date_for_the_route_are_loaded(self):
        trips = load_trips(self.static, WEDNESDAY, ["100"])
        # t3 Saturday only, t4 other route, t6 removed by exception; t5 added by exception.
        self.assertEqual(set(trips), {"t1", "t2", "t5", "t7", "late"})
        self.assertEqual([stop for _, stop, _ in trips["t1"]["stops"]], list("ABCD"))
        self.assertEqual(set(load_trips(self.static, WEDNESDAY, ["R2"])), {"t4"})

    def test_hotspot_is_the_segment_where_delay_builds_up(self):
        run = self.run_generator(time(7, 45), time(9, 0), passed_linger=None,
                                 hotspots=[{**B_TO_C, "peak_only": False}])
        observed = observed_delays(run)
        self.assertEqual(set(observed), {"t1", "t2", "t5"})
        for trip_id, delays in observed.items():
            steps = increments(delays)
            self.assertGreaterEqual(steps["BC"], 240, trip_id)
            self.assertLess(abs(steps["AB"]), 60, trip_id)
            self.assertLess(abs(steps["CD"]), 60, trip_id)

    def test_peak_only_hotspot_is_not_applied_off_peak(self):
        run = self.run_generator(time(7, 45), time(12, 30), step=120, passed_linger=None,
                                 hotspots=[{**B_TO_C, "peak_only": True}])
        observed = observed_delays(run)
        self.assertGreaterEqual(increments(observed["t1"])["BC"], 240)  # 08:05 is peak
        self.assertLess(abs(increments(observed["t7"])["BC"]), 60)  # 12:05 is off-peak

    def test_passed_stop_delay_is_fixed_and_trips_leave_the_feed(self):
        run = self.run_generator(time(7, 40), time(8, 40), passed_linger=None,
                                 hotspots=[{**B_TO_C, "peak_only": False}])
        feeds = snapshots(run)
        settled = {}
        present = {}
        for _, feed in feeds:
            present[feed.header.timestamp] = {entity.id for entity in feed.entity}
            for entity in feed.entity:
                for stu in entity.trip_update.stop_time_update:
                    if stu.arrival.time <= feed.header.timestamp:
                        key = (entity.id, stu.stop_id)
                        self.assertEqual(settled.setdefault(key, stu.arrival.delay), stu.arrival.delay, key)
        at = lambda hh, mm: int(datetime(2026, 12, 16, hh, mm, tzinfo=SYDNEY).timestamp())
        self.assertNotIn("t1", present[at(7, 40)])  # more than 10 minutes before its 08:00 start
        self.assertIn("t1", present[at(8, 5)])
        self.assertNotIn("t1", present[at(8, 40)])  # finished well before
        # Before reaching C, the prediction for D is the last actual delay, not the hotspot.
        before_c = next(f for _, f in feeds if f.header.timestamp == at(8, 7))
        t1 = next(e.trip_update for e in before_c.entity if e.id == "t1")
        by_stop = {stu.stop_id: stu.arrival.delay for stu in t1.stop_time_update}
        self.assertEqual(by_stop["D"], by_stop["B"])

    def test_times_after_midnight_use_the_sydney_service_day(self):
        trips = load_trips(self.static, WEDNESDAY, ["100"])
        late = {"late": trips["late"]}
        origin = simulate(late, WEDNESDAY, [], random.Random(1))
        now = int(datetime(2026, 12, 17, 0, 15, tzinfo=SYDNEY).timestamp())
        feed = build_feed(late, origin, WEDNESDAY, now, passed_linger=None)
        update = feed.entity[0].trip_update
        self.assertEqual(update.trip.start_date, "20261216")  # service date, not calendar date
        first = update.stop_time_update[0]
        scheduled = int(datetime(2026, 12, 17, 0, 10, tzinfo=SYDNEY).timestamp())
        self.assertEqual(first.arrival.time, scheduled + first.arrival.delay)

    def test_passed_stops_drop_out_after_the_linger_like_tfnsw(self):
        trips = load_trips(self.static, WEDNESDAY, ["100"])
        t1 = {"t1": trips["t1"]}
        origin = simulate(t1, WEDNESDAY, [], random.Random(5))
        reach_b = origin + t1["t1"]["stops"][1][2] + t1["t1"]["delays"][1]  # actual arrival at B
        stops_at = lambda now, linger: [stu.stop_id for stu in
                                        build_feed(t1, origin, WEDNESDAY, now, linger).entity[0].trip_update.stop_time_update]
        self.assertEqual(stops_at(reach_b, 10), list("BCD"))  # A passed minutes ago; B just reached
        self.assertEqual(stops_at(reach_b + 9, 10), list("BCD"))
        self.assertEqual(stops_at(reach_b + 10, 10), list("CD"))
        self.assertEqual(stops_at(reach_b, 0), list("CD"))  # 0 drops a stop the moment it is reached
        self.assertEqual(stops_at(reach_b + 600, None), list("ABCD"))  # keep-passed: every stop stays

    def test_trip_leaves_the_feed_once_no_stops_remain_and_default_hides_passed_stops(self):
        run = self.run_generator(time(7, 45), time(9, 0), hotspots=[], seed=2)  # no extra delay
        truth = json.loads((run / "ground_truth.json").read_text())
        self.assertEqual(truth["passed_linger_seconds"], 10)
        for _, feed in snapshots(run):
            for entity in feed.entity:
                stops = entity.trip_update.stop_time_update
                self.assertTrue(stops, entity.id)  # never an empty trip
                for stu in stops:
                    self.assertLess(feed.header.timestamp - stu.arrival.time, 10, (entity.id, stu.stop_id))
        at = lambda hh, mm: int(datetime(2026, 12, 16, hh, mm, tzinfo=SYDNEY).timestamp())
        present = {f.header.timestamp: {e.id for e in f.entity} for _, f in snapshots(run)}
        self.assertNotIn("t1", present[at(8, 25)])  # D (08:15 + small delay) passed long ago

    def test_negative_linger_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "passed_linger"):
            self.run_generator(time(8), time(9), passed_linger=-1)

    def test_seed_reproduces_the_run(self):
        payloads = lambda run: [f.SerializeToString() for _, f in snapshots(run)]
        first = self.run_generator(time(8), time(8, 30), seed=7)
        again = self.run_generator(time(8), time(8, 30), seed=7)
        other = self.run_generator(time(8), time(8, 30), seed=8)
        self.assertEqual(payloads(first), payloads(again))
        self.assertNotEqual(payloads(first), payloads(other))
        truth = lambda run: json.loads((run / "ground_truth.json").read_text())["hotspots"]
        self.assertEqual(truth(first), truth(again))

    def test_seed_reproduces_the_run_across_processes(self):
        def cli_run(hash_seed):
            out = self.root / f"cli{hash_seed}"
            env = {**os.environ, "PYTHONHASHSEED": str(hash_seed)}
            subprocess.run([sys.executable, str(SCRIPT), str(self.static), "--date", "2026-12-16",
                            "--route", "100", "--start", "07:55", "--end", "08:40", "--seed", "3",
                            "--output", str(out)], check=True, capture_output=True, env=env)
            return [f.SerializeToString() for _, f in snapshots(out)]
        self.assertEqual(cli_run(1), cli_run(2))

    def test_ground_truth_and_snapshots_are_valid_bronze(self):
        run = self.run_generator(time(8), time(8, 20), step=300, hotspot_count=2)
        truth = json.loads((run / "ground_truth.json").read_text())
        feeds = snapshots(run)
        self.assertEqual(truth["snapshot_count"], 5)  # 08:00, 08:05 ... 08:20 inclusive
        self.assertEqual(len(feeds), 5)
        self.assertEqual(len(truth["hotspots"]), 2)
        for hotspot in truth["hotspots"]:
            self.assertIn(hotspot["from_stop_id"] + hotspot["to_stop_id"], {"AB", "BC", "CD"})
            self.assertEqual(hotspot["route_id"], "R1")
        for metadata, feed in feeds:
            self.assertEqual(metadata["kind"], "realtime")
            self.assertEqual(metadata["entity_count"], len(feed.entity))

    def test_invalid_requests_are_rejected_without_output(self):
        with self.assertRaisesRegex(ValueError, "No routes"):
            generate(self.static, self.root / "out", WEDNESDAY, ["999"], time(8), time(9))
        with self.assertRaisesRegex(ValueError, "No trips"):
            generate(self.static, self.root / "out", date(2027, 6, 1), ["100"], time(8), time(9))
        with self.assertRaisesRegex(ValueError, "end after start"):
            self.run_generator(time(9), time(8))
        self.assertFalse((self.root / "out").exists())


if __name__ == "__main__":
    unittest.main()
