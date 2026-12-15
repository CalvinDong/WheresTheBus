"""Bronze and Silver behaviour on small hand-built feeds with known answers."""

from datetime import date, time
import hashlib
import io
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "pipelines"), str(ROOT / "ingestion")]

from google.transit import gtfs_realtime_pb2 as rt  # noqa: E402
from pyspark.sql import Window, functions as F  # noqa: E402

from ingest import collect  # noqa: E402
import synthetic  # noqa: E402
from wtb import bronze, silver_realtime, silver_static  # noqa: E402
from wtb.lake import Lake  # noqa: E402
from wtb.spark import get_spark  # noqa: E402

STOPS = "ABCD"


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


def static_zip(route_name="100", late_trip=True):
    """Route R1 over stops A-D, five minutes apart; optional trip after midnight."""
    times = ["trip_id,arrival_time,departure_time,stop_id,stop_sequence"]
    starts = {"t1": 8 * 60, "t2": 8 * 60 + 30, **({"late": 24 * 60 + 10} if late_trip else {})}
    for trip_id, start in starts.items():
        for i, stop in enumerate(STOPS):
            m = start + 5 * i
            hhmm = f"{m // 60:02d}:{m % 60:02d}:00"
            times.append(f"{trip_id},{hhmm},{hhmm},{stop},{i + 1}")
    tables = {
        # Leading byte-order mark, as many GTFS producers write.
        "routes.txt": f"﻿route_id,route_short_name,route_type\nR1,{route_name},700\n",
        "trips.txt": "route_id,service_id,trip_id,direction_id,shape_id\n"
                     + "".join(f"R1,WK,{t},0,S1\n" for t in starts),
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\n"
                     + "".join(f"{s},Stop {s},-33.8{i},151.2{i}\n" for i, s in enumerate(STOPS)),
        "stop_times.txt": "\n".join(times) + "\n",
        "calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                        "WK,1,1,1,1,1,0,0,20261201,20261231\n",
        "calendar_dates.txt": "service_id,date,exception_type\nWK,20261225,2\n",
        "shapes.txt": "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\nS1,-33.80,151.20,1\nS1,-33.83,151.23,2\n",
    }
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, text in tables.items():
            archive.writestr(name, text)
    return buffer.getvalue()


def trip_feed(timestamp, trips):
    """trips: {trip_id: [(stop_sequence, stop_id, time, delay_or_None), ...] or 'CANCELED'}"""
    feed = rt.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = timestamp
    for trip_id, stops in trips.items():
        update = feed.entity.add(id=trip_id).trip_update
        update.trip.trip_id = trip_id
        update.trip.route_id = "R1"
        update.trip.start_date = "20261216"
        if stops == "CANCELED":
            update.trip.schedule_relationship = rt.TripDescriptor.CANCELED
            continue
        for sequence, stop_id, when, delay, *skipped in stops:
            stu = update.stop_time_update.add(stop_sequence=sequence, stop_id=stop_id)
            if skipped:
                stu.schedule_relationship = rt.TripUpdate.StopTimeUpdate.SKIPPED
                continue
            stu.arrival.time = when
            if delay is not None:
                stu.arrival.delay = delay
    return feed.SerializeToString()


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("wtb-tests")

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.landing = Path(temp.name) / "landing"
        self.lake = Lake(Path(temp.name) / "lake")

    def land(self, kind, payload, landing=None):
        return collect(FixedSession(payload), kind, landing or self.landing)

    def table(self, layer, name):
        return self.spark.read.format("delta").load(self.lake.table(layer, name))

    def run_all(self, landing=None):
        bronze.run(self.spark, [landing or self.landing], self.lake)
        silver_static.run(self.spark, self.lake)
        return silver_realtime.run(self.spark, self.lake)

    def arrivals(self):
        rows = self.table("silver", "trip_stop_arrivals").collect()
        return {(r.trip_id, r.stop_sequence): r for r in rows}

    # Bronze ---------------------------------------------------------------

    def test_bronze_registers_each_completed_snapshot_once(self):
        first = self.land("realtime", trip_feed(1000, {"t1": [(1, "A", 1100, 5)]}))
        second = self.land("realtime", trip_feed(1060, {"t1": [(1, "A", 1100, 7)]}))
        vehicle = self.land("vehiclepos", rt.FeedMessage(header={"gtfs_realtime_version": "2.0"}).SerializeToString())
        incomplete = self.landing / "bronze/gtfs_realtime/date=2026-12-15/hour=09/broken"
        incomplete.mkdir(parents=True)
        (incomplete / "feed.pb").write_bytes(b"partial download")
        (incomplete / "feed.json").write_text('{"snapshot_id": "broken", "kind": "realtime"}')  # --json, crashed

        added = bronze.run(self.spark, [self.landing], self.lake)
        self.assertEqual(added, {"snapshots": 3, "realtime_payloads": 2, "vehiclepos_payloads": 1})
        self.assertEqual(bronze.run(self.spark, [self.landing], self.lake),
                         {"snapshots": 0, "realtime_payloads": 0, "vehiclepos_payloads": 0})

        ids = {r.snapshot_id: r.kind for r in self.table("bronze", "snapshots").collect()}
        self.assertEqual(ids, {first.name: "realtime", second.name: "realtime", vehicle.name: "vehiclepos"})
        payloads = {r.snapshot_id: bytes(r.content) for r in self.table("bronze", "realtime_payloads").collect()}
        self.assertEqual(payloads[first.name], (first / "feed.pb").read_bytes())
        self.assertEqual(payloads[second.name], (second / "feed.pb").read_bytes())

    def test_payloads_still_load_after_a_crash_between_registering_and_loading(self):
        first = self.land("realtime", trip_feed(1000, {"t1": [(1, "A", 1100, 5)]}))
        self.land("realtime", trip_feed(1060, {"t1": [(1, "A", 1100, 7)]}))
        bronze.register_snapshots(self.spark, [self.landing], self.lake)  # then the run dies

        added = bronze.run(self.spark, [self.landing], self.lake)
        self.assertEqual(added, {"snapshots": 0, "realtime_payloads": 2, "vehiclepos_payloads": 0})
        payloads = {r.snapshot_id: bytes(r.content) for r in self.table("bronze", "realtime_payloads").collect()}
        self.assertEqual(len(payloads), 2)
        self.assertEqual(payloads[first.name], (first / "feed.pb").read_bytes())

    # Silver static ---------------------------------------------------------

    def test_static_tables_are_typed_and_versioned_by_content(self):
        payload = static_zip()
        self.land("static", payload)
        self.land("static", payload)  # unchanged daily download
        self.run_all()
        version = hashlib.sha256(payload).hexdigest()
        self.assertEqual([r.feed_version for r in self.table("silver", "feed_versions").collect()], [version])

        late = self.table("silver", "stop_times").filter("trip_id = 'late' AND stop_sequence = 1").first()
        self.assertEqual(late.arrival_seconds, 24 * 3600 + 10 * 60)  # 24:10:00 kept past midnight
        self.assertEqual(late.departure_seconds, 24 * 3600 + 10 * 60)
        stop = self.table("silver", "stops").filter("stop_id = 'B'").first()
        self.assertAlmostEqual(stop.stop_lat, -33.81)
        calendar = self.table("silver", "calendar").first()
        self.assertEqual((calendar.start_date, calendar.wednesday), (date(2026, 12, 1), 1))
        holiday = self.table("silver", "calendar_dates").first()
        self.assertEqual((holiday.date, holiday.exception_type), (date(2026, 12, 25), 2))
        route = self.table("silver", "routes").first()  # BOM stripped from "route_id"
        self.assertEqual((route.route_id, route.route_type, route.feed_version), ("R1", 700, version))
        self.assertEqual(self.table("silver", "shapes").count(), 2)

        changed = static_zip(route_name="100X", late_trip=False)
        self.land("static", changed)
        self.run_all()
        versions = {r.feed_version for r in self.table("silver", "feed_versions").collect()}
        self.assertEqual(versions, {version, hashlib.sha256(changed).hexdigest()})
        names = {r.feed_version: r.route_short_name for r in self.table("silver", "routes").collect()}
        self.assertEqual(names, {version: "100", hashlib.sha256(changed).hexdigest(): "100X"})
        late_rows = self.table("silver", "stop_times").filter("trip_id = 'late'").select("feed_version").distinct()
        self.assertEqual([r.feed_version for r in late_rows.collect()], [version])

    def test_static_bundle_without_required_tables_is_rejected(self):
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr("routes.txt", "route_id\nR1\n")
            archive.writestr("agency.txt", "agency_id\nA\n")
        self.land("static", buffer.getvalue())
        bronze.run(self.spark, [self.landing], self.lake)
        with self.assertRaisesRegex(ValueError, "missing"):
            silver_static.run(self.spark, self.lake)
        self.assertFalse(Path(self.lake.table("silver", "feed_versions")).exists())

    # Silver realtime -------------------------------------------------------

    def test_stop_updates_keep_missing_delay_distinct_from_zero_and_keep_cancellations(self):
        self.land("realtime", trip_feed(1000, {
            "t1": [(1, "A", 1100, 0), (2, "B", 1400, None)],
            "t9": "CANCELED",
        }))
        self.run_all()
        rows = {(r.trip_id, r.stop_id): r for r in self.table("silver", "stop_time_updates").collect()}
        self.assertEqual(rows[("t1", "A")].arrival_delay, 0)
        self.assertIsNone(rows[("t1", "B")].arrival_delay)
        self.assertEqual(rows[("t1", "B")].arrival_time, 1400)
        self.assertEqual(rows[("t1", "A")].start_date, date(2026, 12, 16))
        cancelled = rows[("t9", None)]
        self.assertEqual(cancelled.trip_schedule_relationship, "CANCELED")
        self.assertIsNone(cancelled.stop_sequence)
        self.assertEqual(len(rows), 3)

    def test_identical_payloads_are_decoded_once(self):
        payload = trip_feed(1000, {"t1": [(1, "A", 1100, 5), (2, "B", 1400, 5)]})
        self.land("realtime", payload)
        self.land("realtime", payload)
        self.assertEqual(self.run_all()["trip_update_payloads"], 1)
        self.assertEqual(self.table("silver", "stop_time_updates").count(), 2)
        self.assertEqual(self.run_all()["trip_update_payloads"], 0)
        self.assertEqual(self.table("silver", "stop_time_updates").count(), 2)
        self.assertEqual(self.arrivals()[("t1", 1)].report_count, 1)

    FEEDS = [
        # S1 passes at 1150, its actual time is revised to 1160; S2 passes exactly at the
        # 1500 feed time (boundary counts as passed); S3 never passes.
        trip_feed(1000, {"t1": [(1, "A", 1100, 10), (2, "B", 1400, 10), (3, "C", 1700, 10)]}),
        trip_feed(1200, {"t1": [(1, "A", 1150, 60), (2, "B", 1450, 60), (3, "C", 1750, 60)]}),
        trip_feed(1300, {"t1": [(1, "A", 1160, 70), (2, "B", 1480, 90), (3, "C", 1780, 90), (4, "D", 0, None, "SKIP")]}),
        trip_feed(1500, {"t1": [(2, "B", 1500, 100), (3, "C", 1790, 100)]}),
    ]

    def assert_expected_arrivals(self):
        got = self.arrivals()
        s1, s2, s3 = got[("t1", 1)], got[("t1", 2)], got[("t1", 3)]
        self.assertEqual((s1.observed_time.timestamp(), s1.observed_delay, s1.report_count), (1160, 70, 3))
        self.assertEqual(s1.observed_in_feed_at.timestamp(), 1300)
        self.assertEqual((s2.observed_time.timestamp(), s2.observed_delay, s2.report_count), (1500, 100, 4))
        self.assertIsNone(s3.observed_time)  # predictions only; never passed
        self.assertIsNone(s3.observed_delay)
        self.assertEqual(s3.report_count, 4)
        self.assertEqual((s3.last_report_time.timestamp(), s3.last_report_delay), (1790, 100))
        self.assertEqual((s1.last_report_time.timestamp(), s1.last_report_delay), (1160, 70))
        self.assertNotIn(("t1", 4), got)  # skipped stop is not an arrival
        inferred = {r.stop_sequence: r for r in silver_realtime.inferred_arrivals(self.spark, self.lake).collect()}
        self.assertEqual(set(inferred), {1, 2})  # S3 is still ahead of the bus in the newest feed
        self.assertEqual((inferred[1].method, inferred[1].arrival_time.timestamp(), inferred[1].arrival_delay),
                         ("passed_report", 1160, 70))
        self.assertEqual((inferred[2].method, inferred[2].arrival_delay), ("passed_report", 100))

    def test_arrival_is_newest_report_after_bus_passed(self):
        for payload in self.FEEDS:
            self.land("realtime", payload)
        self.run_all()
        self.assert_expected_arrivals()

    def test_arrivals_are_the_same_when_feeds_arrive_over_several_runs_out_of_order(self):
        for batch in (self.FEEDS[2:], self.FEEDS[:2]):  # newer feeds processed first
            for payload in batch:
                self.land("realtime", payload)
            self.run_all()
        self.assert_expected_arrivals()

    def test_retry_after_a_crash_mid_chunk_does_not_double_count(self):
        for payload in self.FEEDS:
            self.land("realtime", payload)
        bronze.run(self.spark, [self.landing], self.lake)

        def crash_after_writing(spark, lake, batch):
            silver_realtime.decode_trip_update_batch(spark, lake, batch)
            raise RuntimeError("worker lost")  # dies before the chunk is marked processed

        with self.assertRaisesRegex(RuntimeError, "worker lost"):
            silver_realtime.process(self.spark, self.lake, "realtime", crash_after_writing, chunk_size=120)
        self.assertEqual(silver_realtime.run(self.spark, self.lake)["trip_update_payloads"], 4)  # retried

        self.assert_expected_arrivals()  # report counts 3, 4, 4 rather than doubled
        self.assertEqual(self.table("silver", "stop_time_updates").count(), 12)
        self.assertEqual(silver_realtime.run(self.spark, self.lake)["trip_update_payloads"], 0)

    def test_stop_that_drops_out_of_the_feed_uses_its_last_prediction(self):
        # TfNSW removes passed stops: A is never reported as passed, it just disappears.
        self.land("realtime", trip_feed(1000, {"t1": [(1, "A", 1100, 20), (2, "B", 1400, 20)],
                                               "t2": [(1, "A", 1300, 5)]}))
        self.land("realtime", trip_feed(1060, {"t1": [(1, "A", 1110, 30), (2, "B", 1410, 30)],
                                               "t2": [(1, "A", 1300, 5)]}))
        self.land("realtime", trip_feed(1180, {"t1": [(2, "B", 1420, 40)]}))  # t2 left the feed
        self.run_all()
        inferred = {(r.trip_id, r.stop_sequence): r
                    for r in silver_realtime.inferred_arrivals(self.spark, self.lake).collect()}
        # t1/B is still ahead; t2/A vanished with its whole trip, so it was not shown to be passed.
        self.assertEqual(set(inferred), {("t1", 1)})
        a = inferred[("t1", 1)]
        self.assertEqual((a.method, a.arrival_time.timestamp(), a.arrival_delay, a.report_count),
                         ("last_prediction", 1110, 30, 2))

    def test_real_feed_quirks_are_not_mistaken_for_arrivals(self):
        """Patterns seen in real TfNSW data (trip 2798322 on 2026-12-15), scaled down.

        Stops 1-6 are scheduled at 10000, 10300, 10500, 10900, 11200, 11500 and the bus
        runs 600 s late throughout."""
        def feed(ts, stops):
            message = rt.FeedMessage()
            message.header.gtfs_realtime_version = "2.0"
            message.header.timestamp = ts
            update = message.entity.add(id="t1").trip_update
            update.trip.trip_id, update.trip.route_id, update.trip.start_date = "t1", "R1", "20261216"
            for seq, arr_time, delay, departure, no_data in stops:
                stu = update.stop_time_update.add(stop_sequence=seq, stop_id=f"S{seq}")
                stu.arrival.time, stu.arrival.delay = arr_time, delay
                if departure is not None:
                    stu.departure.time, stu.departure.delay = departure
                if no_data:
                    stu.schedule_relationship = rt.TripUpdate.StopTimeUpdate.NO_DATA
            return message.SerializeToString()

        late = lambda seq, at: (seq, at, 600, None, False)
        no_data = (5, 11200, 0, None, True)  # no prediction for stop 5, ever
        first_stop = (1, 0, 0, (10600, 600), False)  # arrival time 0 (1970), delay 0; departure is real
        for payload in [
            feed(9000, [(1, 10000, 0, None, False), (2, 10300, 0, None, False), (6, 11500, 0, None, False)]),  # placeholder
            feed(10500, [first_stop, late(2, 10900), late(3, 11100), late(4, 11500), no_data, late(6, 12100)]),
            feed(10700, [first_stop, late(2, 10900), late(3, 11100), late(4, 11500), no_data, late(6, 12100)]),
            feed(10950, [late(2, 10900), late(3, 11100), late(4, 11500), no_data, late(6, 12100)]),
            feed(11010, [no_data, late(6, 12100)]),  # stops 2-4 all vanish at once: a reset
            feed(11070, [(6, 11500, 0, None, False)]),  # placeholder again
            feed(11100, [no_data, (6, 12150, 650, None, False)]),
            feed(11600, [(6, 11500, 0, None, False)]),  # placeholder timed in the past
        ]:
            self.land("realtime", payload)
        self.run_all()

        inferred = {r.stop_sequence: r for r in silver_realtime.inferred_arrivals(self.spark, self.lake).collect()}
        self.assertEqual(set(inferred), {1, 2, 3})
        # Stop 1: its departure (600 s late), not the 1970 arrival or a 0 delay.
        self.assertEqual((inferred[1].method, inferred[1].arrival_time.timestamp(), inferred[1].arrival_delay),
                         ("passed_report", 10600, 600))
        self.assertEqual((inferred[2].method, inferred[2].arrival_delay), ("passed_report", 600))
        # Stop 3 vanished 150 s before its predicted arrival: plausible. Stop 4 vanished in
        # the same reset while predicted 550 s ahead, so it is not treated as passed.
        self.assertEqual((inferred[3].method, inferred[3].arrival_time.timestamp()), ("last_prediction", 11100))
        rows = {r.stop_sequence: r for r in self.table("silver", "trip_stop_arrivals").collect()}
        self.assertNotIn(5, rows)  # NO_DATA never counts as a report
        # Stop 6: placeholders (delay 0) are ignored, even the one timed in the past.
        self.assertIsNone(rows[6].observed_time)
        self.assertEqual((rows[6].report_count, rows[6].last_report_delay), (5, 650))
        self.assertEqual(rows[1].report_count, 2)

    def test_a_one_off_passed_report_is_ignored_when_the_stop_is_predicted_again(self):
        # Seen in real data (trip 2305887): one snapshot puts the stop in the past, the
        # next goes back to predicting it, so the bus had not actually passed.
        for payload in [
            trip_feed(1000, {"t1": [(1, "A", 1100, 250), (2, "B", 1400, 260)]}),
            trip_feed(1060, {"t1": [(1, "A", 1050, -100), (2, "B", 1400, 260)]}),  # glitch: A "passed"
            trip_feed(1120, {"t1": [(1, "A", 1140, 290), (2, "B", 1430, 290)]}),
            trip_feed(1180, {"t1": [(2, "B", 1440, 300)]}),  # A gone: passed for real
        ]:
            self.land("realtime", payload)
        self.run_all()
        self.assertEqual(self.arrivals()[("t1", 1)].observed_delay, -100)  # Silver keeps what the feed said
        a = {r.stop_sequence: r for r in silver_realtime.inferred_arrivals(self.spark, self.lake).collect()}[1]
        self.assertEqual((a.method, a.arrival_time.timestamp(), a.arrival_delay), ("last_prediction", 1140, 290))

    def test_vehicle_positions_are_decoded(self):
        feed = rt.FeedMessage()
        feed.header.gtfs_realtime_version = "2.0"
        feed.header.timestamp = 1000
        vehicle = feed.entity.add(id="e1").vehicle
        vehicle.trip.trip_id = "t1"
        vehicle.trip.start_date = "20261216"
        vehicle.vehicle.id = "bus-7"
        vehicle.position.latitude, vehicle.position.longitude = -33.87, 151.21
        vehicle.timestamp = 990
        self.land("vehiclepos", feed.SerializeToString())
        self.assertEqual(self.run_all()["vehicle_position_payloads"], 1)
        row = self.table("silver", "vehicle_positions").first()
        self.assertEqual((row.trip_id, row.vehicle_id, row.start_date), ("t1", "bus-7", date(2026, 12, 16)))
        self.assertAlmostEqual(row.latitude, -33.87, places=5)
        self.assertEqual(row.position_time.timestamp(), 990)
        self.assertIsNone(row.bearing)

    # End to end ------------------------------------------------------------

    HOTSPOT = {"route_id": "R1", "from_stop_id": "B", "to_stop_id": "C", "extra_seconds": 300, "peak_only": False}

    def test_synthetic_hotspot_is_where_passed_reports_add_delay(self):
        static = self.land("static", static_zip())
        run = synthetic.generate(static / "feed.zip", self.landing.parent / "synthetic", date(2026, 12, 16),
                                 ["100"], time(7, 45), time(9, 0), hotspots=[self.HOTSPOT], seed=3,
                                 passed_linger=None)  # every passed stop stays: tests passed reports
        bronze.run(self.spark, [self.landing, run / "bronze"], self.lake)
        silver_static.run(self.spark, self.lake)
        silver_realtime.run(self.spark, self.lake)

        order = Window.partitionBy("trip_id", "start_date").orderBy("stop_sequence")
        added = (self.table("silver", "trip_stop_arrivals")
                 .withColumn("from_stop", F.lag("stop_id").over(order))
                 .withColumn("added", F.col("observed_delay") - F.lag("observed_delay").over(order))
                 .filter("added IS NOT NULL").collect())
        self.assertEqual({r.trip_id for r in added}, {"t1", "t2"})
        for row in added:
            if (row.from_stop, row.stop_id) == ("B", "C"):
                self.assertGreaterEqual(row.added, 240, row)
            else:
                self.assertLess(abs(row.added), 60, row)
        self.assertEqual(sum((r.from_stop, r.stop_id) == ("B", "C") for r in added), 2)

    def test_synthetic_hotspot_is_found_when_passed_stops_drop_out_like_tfnsw(self):
        static = self.land("static", static_zip())
        run = synthetic.generate(static / "feed.zip", self.landing.parent / "synthetic", date(2026, 12, 16),
                                 ["100"], time(7, 45), time(9, 0), step=20, hotspots=[self.HOTSPOT], seed=3,
                                 passed_linger=0)  # a stop vanishes the moment the bus reaches it
        bronze.run(self.spark, [self.landing, run / "bronze"], self.lake)
        silver_static.run(self.spark, self.lake)
        silver_realtime.run(self.spark, self.lake)

        arrivals = silver_realtime.inferred_arrivals(self.spark, self.lake)
        self.assertEqual({r.method for r in arrivals.select("method").distinct().collect()}, {"last_prediction"})
        # D is each trip's last stop: the trip leaves the feed with it, so it is never confirmed.
        finished = {(r.trip_id, r.stop_id) for r in arrivals.collect()}
        self.assertEqual(finished, {(t, s) for t in ("t1", "t2") for s in "ABC"})
        order = Window.partitionBy("trip_id", "start_date").orderBy("stop_sequence")
        added = (arrivals.withColumn("from_stop", F.lag("stop_id").over(order))
                 .withColumn("added", F.col("arrival_delay") - F.lag("arrival_delay").over(order))
                 .filter("added IS NOT NULL").collect())
        steps = {(r.trip_id, r.from_stop + r.stop_id): r.added for r in added}
        self.assertEqual(set(steps), {(t, seg) for t in ("t1", "t2") for seg in ("AB", "BC")})
        for (trip_id, segment), seconds in steps.items():
            if segment == "BC":
                self.assertGreaterEqual(seconds, 240, trip_id)
            else:
                self.assertLess(abs(seconds), 60, trip_id)


if __name__ == "__main__":
    unittest.main()
