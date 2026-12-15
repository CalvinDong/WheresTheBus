"""Serving export: Gold copied faithfully into the SQLite database the API reads."""

import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

import test_gold as fx  # module import keeps GoldTests from being collected twice
from wtb import bronze, gold, serving, silver_realtime, silver_static
from wtb.lake import Lake
from wtb.spark import get_spark


class ServingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("wtb-serving-tests")

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.landing = self.root / "landing"
        self.lake = Lake(self.root / "lake")
        self.db = self.root / "serving" / "wheresthebus.db"

    def land(self, kind, payload):
        return fx.collect(fx.FixedSession(payload), kind, self.landing)

    def build(self):
        bronze.run(self.spark, [self.landing], self.lake)
        silver_static.run(self.spark, self.lake)
        silver_realtime.run(self.spark, self.lake)
        gold.run(self.spark, self.lake)

    def query(self, sql, *args):
        with sqlite3.connect(self.db) as conn:
            return conn.execute(sql, args).fetchall()

    def test_export_copies_gold_delay_geometry_routes_and_metadata(self):
        self.land("static", fx.gtfs({"t1": (8 * 60, "S1"), "t2": (9 * 60, "S1")}))
        self.land("realtime", fx.passed_feed(fx.WED, {"t1": (8 * 60, {"A": 0, "B": 30, "C": 250}),
                                                      "t2": (9 * 60, {"A": 10, "B": 20, "C": 90})}))
        self.build()
        counts = serving.export(self.spark, self.lake, self.db)

        gold_delay = self.spark.read.format("delta").load(self.lake.table("gold", "segment_delay"))
        self.assertEqual(counts["delay_rows"], gold_delay.count())
        self.assertEqual(self.query("SELECT count(*) FROM segment_delay")[0][0], gold_delay.count())
        # All-hours, all-days row for B->C: t1 added 220 s, t2 added 70 s.
        row = self.query("""SELECT samples, median_delay_added, p90_delay_added, samples_both_passed,
                                   first_service_date, last_service_date
                            FROM segment_delay WHERE from_stop_id = 'B' AND day_type = 'all' AND hour IS NULL""")
        self.assertEqual(row, [(2, 70.0, 220.0, 2, "2026-12-16", "2026-12-16")])
        hours = self.query("SELECT hour FROM segment_delay WHERE from_stop_id = 'B' AND day_type = 'weekday' "
                           "ORDER BY hour IS NULL, hour")
        self.assertEqual([h for (h,) in hours], [8, 9, None])

        geometry = self.query("SELECT from_stop_name, to_stop_name, coordinates, length_m FROM segment_geometry "
                              "WHERE from_stop_id = 'B'")
        self.assertEqual(len(geometry), 1)
        name_from, name_to, coordinates, length = geometry[0]
        self.assertEqual((name_from, name_to, length), ("Stop B", "Stop C", 230.0))
        self.assertEqual(json.loads(coordinates),
                         [[fx.lon_at(250), -33.8], [fx.lon_at(300), -33.8], [fx.lon_at(400), -33.8],
                          [fx.lon_at(480), -33.8]])
        self.assertEqual(self.query("SELECT route_id, short_name, route_type FROM routes"), [("R1", "100", 700)])
        meta = dict(self.query("SELECT key, value FROM meta"))
        # Two trips x two stretches (A->B, B->C) each.
        self.assertEqual((meta["data_from"], meta["data_to"], meta["observations"]), ("2026-12-16", "2026-12-16", "4"))
        self.assertIn("exported_at", meta)

    def test_newest_timetable_wins_and_reexport_replaces_the_file(self):
        self.land("static", fx.gtfs({"t1": (8 * 60, "S1")}))
        self.land("realtime", fx.passed_feed(fx.WED, {"t1": (8 * 60, {"A": 0, "B": 30})}))
        self.build()
        serving.export(self.spark, self.lake, self.db)
        first = self.query("SELECT coordinates FROM segment_geometry WHERE from_stop_id = 'A'")

        # A newer timetable routes A->B along shape S2 (lat -33.9) instead of S1.
        self.land("static", fx.gtfs({"t1": (8 * 60, "S2")}))
        self.build()
        serving.export(self.spark, self.lake, self.db)
        rows = self.query("SELECT coordinates FROM segment_geometry WHERE from_stop_id = 'A'")
        self.assertEqual(len(rows), 1)  # one geometry per stretch, not one per version
        self.assertNotEqual(rows, first)
        self.assertEqual({lat for _, lat in json.loads(rows[0][0])[1:-1]}, {-33.9})
        self.assertEqual(list(self.db.parent.iterdir()), [self.db])  # no .partial left behind

    def test_export_before_gold_exists_is_rejected_without_touching_the_database(self):
        with self.assertRaisesRegex(ValueError, "No Gold tables"):
            serving.export(self.spark, self.lake, self.db)
        self.assertFalse(self.db.parent.exists() and any(self.db.parent.iterdir()))


if __name__ == "__main__":
    unittest.main()
