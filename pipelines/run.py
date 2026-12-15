"""Run the lakehouse layers locally.

    python pipelines/run.py all                      # bronze then silver
    python pipelines/run.py bronze --landing data/bronze --lake data/lakehouse
    # synthetic realtime plus the real timetable it was generated from:
    python pipelines/run.py all --landing data/bronze/gtfs_static \
        --landing data/synthetic/run=<id>/bronze --lake data/lakehouse_synthetic

Each step only processes what is new, so it is safe to re-run.
"""

import argparse
import json
import logging
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))

from wtb import bronze, silver_realtime, silver_static  # noqa: E402
from wtb.lake import Lake  # noqa: E402
from wtb.spark import get_spark  # noqa: E402

LOG = logging.getLogger("wtb")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=["bronze", "silver", "all"])
    parser.add_argument("--landing", type=Path, action="append",
                        help="Raw snapshot folder written by ingestion; repeatable (default data/bronze)")
    parser.add_argument("--lake", type=Path, default=Path("data/lakehouse"), help="Delta tables root")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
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
    for name, step in steps:
        started = time.monotonic()
        result = step()
        LOG.info("%s done in %.1fs: %s", name, time.monotonic() - started, json.dumps(result))


if __name__ == "__main__":
    main()
