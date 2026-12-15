"""Serving export: copy Gold into a small SQLite database for the API.

This stands in for the warehouse (Snowflake later): the API never reads Delta files
directly. The schema lives in contracts/serving-schema.sql, shared with the API tests.
The database is written to a temporary file and swapped in, so a reader never sees a
half-written export.
"""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3

from pyspark.sql import Window, functions as F

from wtb.lake import Lake, exists, read

SCHEMA = Path(__file__).resolve().parents[2] / "contracts" / "serving-schema.sql"
STRETCH = ["route_id", "direction_id", "from_stop_id", "to_stop_id"]
DELAY_COLUMNS = [
    "route_id", "direction_id", "from_stop_id", "to_stop_id", "day_type", "hour", "samples", "trips",
    "median_delay_added", "p90_delay_added", "mean_delay_added", "median_scheduled_seconds",
    "median_actual_seconds", "share_adding_over_60s", "samples_both_passed",
    "first_service_date", "last_service_date",
]
BATCH = 5000


def newest_per_key(df, keys, versions):
    """Keep each key's row from the most recently seen timetable version."""
    newest = Window.partitionBy(*keys).orderBy(F.desc("first_seen"), F.desc("feed_version"))
    return (df.join(versions, "feed_version")
            .withColumn("_n", F.row_number().over(newest)).filter("_n = 1").drop("_n", "first_seen"))


def insert(conn, table, columns, rows):
    sql = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join('?' * len(columns))})"
    batch, count = [], 0
    for row in rows:
        batch.append(row)
        if len(batch) == BATCH:
            conn.executemany(sql, batch)
            count += len(batch)
            batch = []
    conn.executemany(sql, batch)
    return count + len(batch)


def export(spark, lake: Lake, out_path):
    for name in ("segment_delay", "segment_geometry"):
        if not exists(spark, lake.table("gold", name)):
            raise ValueError("No Gold tables yet; run `python pipelines/run.py all` first")
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = out_path.with_name(out_path.name + ".partial")
    temporary.unlink(missing_ok=True)

    versions = read(spark, lake.table("silver", "feed_versions")).select("feed_version", "first_seen")
    routes = read(spark, lake.table("silver", "routes"))
    for optional in ("route_short_name", "route_long_name", "route_type"):  # optional in GTFS
        if optional not in routes.columns:
            routes = routes.withColumn(optional, F.lit(None).cast("string"))
    routes = newest_per_key(routes, ["route_id"], versions)
    geometry = newest_per_key(read(spark, lake.table("gold", "segment_geometry")), STRETCH, versions)
    delay = read(spark, lake.table("gold", "segment_delay"))
    observations = read(spark, lake.table("gold", "segment_observations"))
    span = observations.agg(F.min("start_date"), F.max("start_date"), F.count("*")).first()

    conn = sqlite3.connect(temporary)
    try:
        conn.executescript(SCHEMA.read_text())
        counts = {
            "routes": insert(conn, "routes", ["route_id", "short_name", "long_name", "route_type"],
                             ((r.route_id, r.route_short_name, r.route_long_name, r.route_type)
                              for r in routes.toLocalIterator())),
            "stretches": insert(
                conn, "segment_geometry",
                ["route_id", "direction_id", "from_stop_id", "to_stop_id", "from_stop_name", "to_stop_name",
                 "coordinates", "length_m"],
                ((r.route_id, r.direction_id, r.from_stop_id, r.to_stop_id, r.from_stop_name, r.to_stop_name,
                  json.dumps([[round(lon, 6), round(lat, 6)] for lon, lat in r.coordinates]), r.length_m)
                 for r in geometry.toLocalIterator())),
            "delay_rows": insert(
                conn, "segment_delay", DELAY_COLUMNS,
                (tuple(str(v) if c.endswith("_date") and v is not None else v
                       for c, v in zip(DELAY_COLUMNS, (r[c] for c in DELAY_COLUMNS)))
                 for r in delay.select(*DELAY_COLUMNS).toLocalIterator())),
        }
        meta = {
            "exported_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "data_from": span[0].isoformat() if span[0] else None,
            "data_to": span[1].isoformat() if span[1] else None,
            "observations": str(span[2]),
            **{k: str(v) for k, v in counts.items()},
        }
        conn.executemany("INSERT INTO meta (key, value) VALUES (?, ?)", meta.items())
        conn.commit()
    except BaseException:
        conn.close()
        temporary.unlink(missing_ok=True)
        raise
    conn.close()
    os.replace(temporary, out_path)  # atomic swap: readers see the old or the new file
    return counts
