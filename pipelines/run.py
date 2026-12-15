"""Run the lakehouse layers locally.

    python pipelines/run.py all                      # bronze, silver, then gold
    python pipelines/run.py bronze --landing data/bronze --lake data/lakehouse
    # synthetic realtime plus the real timetable it was generated from:
    python pipelines/run.py all --landing data/bronze/gtfs_static \
        --landing data/synthetic/run=<id>/bronze --lake data/lakehouse_synthetic

    # copy Gold into the SQLite database the API reads (default data/serving/wheresthebus.db)
    python pipelines/run.py export

    # quick look: one route's stretches coloured by delay, for geojson.io
    python pipelines/run.py geojson --route 333 --out route-333.geojson

Each step only processes what is new, so it is safe to re-run.
"""

import argparse
import json
import logging
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))

from wtb import bronze, gold, serving, silver_realtime, silver_static  # noqa: E402
from wtb.lake import Lake  # noqa: E402
from wtb.spark import get_spark  # noqa: E402

LOG = logging.getLogger("wtb")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=["bronze", "silver", "gold", "all", "geojson", "export"])
    parser.add_argument("--landing", type=Path, action="append",
                        help="Raw snapshot folder written by ingestion; repeatable (default data/bronze)")
    parser.add_argument("--lake", type=Path, default=Path("data/lakehouse"), help="Delta tables root")
    parser.add_argument("--route", help="geojson: route_id or route_short_name")
    parser.add_argument("--day-type", default="all", choices=["all", "weekday", "saturday", "sunday"])
    parser.add_argument("--hour", type=int, help="geojson: local hour 0-23 (default all hours)")
    parser.add_argument("--out", type=Path, help="geojson: output file; export: database path")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.step == "geojson":
        if not args.route or not args.out:
            parser.error("geojson needs --route and --out")
        spark = get_spark()
        try:
            collection = gold.geojson(spark, Lake(args.lake), args.route, args.day_type, args.hour)
        except ValueError as exc:
            parser.error(str(exc))
        args.out.write_text(json.dumps(collection))
        LOG.info("Wrote %d stretches to %s", len(collection["features"]), args.out)
        return
    if args.step == "export":
        out = args.out or Path("data/serving/wheresthebus.db")
        try:
            counts = serving.export(get_spark(), Lake(args.lake), out)
        except ValueError as exc:
            parser.error(str(exc))
        LOG.info("Exported %s to %s", json.dumps(counts), out)
        return
    landing = args.landing or [Path("data/bronze")]
    missing = [str(p) for p in landing if not p.is_dir()]
    if missing:
        parser.error(f"Landing folder(s) not found: {missing}")
    spark = get_spark()
    lake = Lake(args.lake)
    steps = []
    if args.step in ("bronze", "all"):
        steps.append(("bronze", lambda: bronze.run(spark, landing, lake)))
    if args.step in ("silver", "all"):
        steps.append(("silver_static", lambda: silver_static.run(spark, lake)))
        steps.append(("silver_realtime", lambda: silver_realtime.run(spark, lake)))
    if args.step in ("gold", "all"):
        steps.append(("gold", lambda: gold.run(spark, lake)))
    for name, step in steps:
        started = time.monotonic()
        result = step()
        LOG.info("%s done in %.1fs: %s", name, time.monotonic() - started, json.dumps(result))


if __name__ == "__main__":
    main()
