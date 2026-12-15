"""Silver static: typed GTFS timetable tables, one version per distinct static bundle.

feed_version is the bundle's SHA-256, so the daily download of an unchanged
timetable adds nothing. A version is recorded in silver.feed_versions only after
all its tables are written, so a failed run is redone next time.
"""

import shutil
from urllib.parse import urlparse
import zipfile

from pyspark.sql import functions as F

from wtb.lake import Lake, exists, merge_insert_new, read

TABLES = ("agency", "routes", "trips", "stops", "stop_times", "shapes", "calendar", "calendar_dates")
REQUIRED = ("routes", "trips", "stops", "stop_times")
DAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
# Columns not listed stay strings. Times become seconds after service-day origin
# ("noon minus 12h"), so 25:10:00 is 90600 and never wraps to the next calendar day.
TYPES = {
    "routes": {"route_type": "int"},
    "trips": {"direction_id": "int", "wheelchair_accessible": "int"},
    "stops": {"stop_lat": "double", "stop_lon": "double", "location_type": "int", "wheelchair_boarding": "int"},
    "stop_times": {"stop_sequence": "int", "pickup_type": "int", "drop_off_type": "int",
                   "shape_dist_traveled": "double", "timepoint": "int",
                   "arrival_time": "seconds", "departure_time": "seconds"},
    "shapes": {"shape_pt_lat": "double", "shape_pt_lon": "double", "shape_pt_sequence": "int",
               "shape_dist_traveled": "double"},
    "calendar": {**{day: "int" for day in DAYS}, "start_date": "date", "end_date": "date"},
    "calendar_dates": {"date": "date", "exception_type": "int"},
}


def gtfs_seconds(column):
    parts = F.split(F.trim(F.col(column)), ":")
    seconds = parts[0].cast("int") * 3600 + parts[1].cast("int") * 60 + parts[2].cast("int")
    return F.when(F.trim(F.col(column)) == "", None).otherwise(seconds)


def typed(df, table):
    for column, kind in TYPES.get(table, {}).items():
        if column not in df.columns:
            continue
        if kind == "seconds":
            df = df.withColumn(column.replace("_time", "_seconds"), gtfs_seconds(column))
        elif kind == "date":
            df = df.withColumn(column, F.to_date(column, "yyyyMMdd"))
        else:
            df = df.withColumn(column, F.nullif(F.trim(F.col(column)), F.lit("")).cast(kind))
    return df


def local_path(uri):
    return urlparse(uri).path if uri.startswith("file:") else uri


def extract(zip_path, folder):
    """Unzip the GTFS tables we use. Spark cannot read CSV inside a ZIP directly."""
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir(parents=True)
    with zipfile.ZipFile(zip_path) as archive:
        names = {name.lower(): name for name in archive.namelist()}
        if any(name.endswith(".zip") for name in names):
            raise ValueError("Nested operator archives are not supported yet")
        missing = [t for t in REQUIRED if f"{t}.txt" not in names]
        if missing:
            raise ValueError(f"Static bundle is missing {missing}")
        found = []
        for table in TABLES:
            if f"{table}.txt" in names:
                with archive.open(names[f"{table}.txt"]) as src, (folder / f"{table}.txt").open("wb") as dst:
                    shutil.copyfileobj(src, dst)
                found.append(table)
    return found


def read_csv(spark, path):
    df = spark.read.option("header", "true").option("encoding", "UTF-8").csv(str(path))
    # GTFS files often start with a byte-order mark that would stick to the first column name.
    return df.toDF(*[c.lstrip("﻿").strip() for c in df.columns])


def write_version(spark, path, df, version):
    df = df.withColumn("feed_version", F.lit(version))
    if exists(spark, path):
        (df.write.format("delta").mode("overwrite")
         .option("replaceWhere", f"feed_version = '{version}'")
         .option("mergeSchema", "true").save(path))
    else:
        df.write.format("delta").partitionBy("feed_version").save(path)


def new_versions(spark, lake):
    """Distinct static bundles in Bronze that Silver has not finished yet."""
    static = (read(spark, lake.table("bronze", "snapshots")).filter(F.col("kind") == "static")
              .groupBy(F.col("sha256").alias("feed_version"))
              .agg(F.min("requested_at").alias("first_seen"),
                   F.min_by("payload_path", "requested_at").alias("payload_path")))
    versions = lake.table("silver", "feed_versions")
    if exists(spark, versions):
        static = static.join(read(spark, versions).select("feed_version"), "feed_version", "left_anti")
    return static.orderBy("first_seen").collect()


def run(spark, lake: Lake):
    if not exists(spark, lake.table("bronze", "snapshots")):
        return {"static_versions": 0}
    done = 0
    for version in new_versions(spark, lake):
        folder = lake.staging("static", version.feed_version)
        tables = extract(local_path(version.payload_path), folder)
        for table in tables:
            df = typed(read_csv(spark, folder / f"{table}.txt"), table)
            write_version(spark, lake.table("silver", table), df, version.feed_version)
        record = spark.createDataFrame([(version.feed_version, version.first_seen, version.payload_path,
                                         ",".join(tables))],
                                       "feed_version string, first_seen timestamp, payload_path string, tables string")
        merge_insert_new(spark, lake.table("silver", "feed_versions"), record, ["feed_version"])
        shutil.rmtree(folder, ignore_errors=True)
        done += 1
    return {"static_versions": done}
