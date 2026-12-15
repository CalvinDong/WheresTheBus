"""Gold: where on each route delay builds up, ready to draw on a map.

segment_observations  one row per (trip, service date, stretch between consecutive stops):
                      delay at each end and the delay added in between. Rebuilt only for
                      service dates whose arrivals changed, found with Delta Change Data Feed.
segment_delay         one row per (route, direction, stretch, day type, hour) with the
                      median / 90th percentile / mean delay added; GROUPING SETS add
                      all-hours (hour null) and all-days (day_type 'all') rows.
segment_geometry      the road path for each (route, direction, stretch), cut out of the
                      route shape between the two stops.
"""

from pyspark.sql import Window, functions as F

from wtb.lake import Lake, exists, read, version
from wtb.silver_realtime import inferred_arrivals

SYDNEY = "Australia/Sydney"
STRETCH = ["route_id", "direction_id", "from_stop_id", "to_stop_id"]
LATE_SECONDS = 60  # a stretch "adds a lot" when a bus loses more than this on it
GEOMETRY_BIN_METRES = 500  # range-join bucket size for cutting shapes (see stretch_geometry)


# Timetable version per service date ---------------------------------------------------

def version_by_date(spark, lake, dates):
    """The timetable version in effect on each service date: the newest one first seen on
    or before that date (Sydney time), else the oldest one we have."""
    # Convert in Spark: collected timestamps come back in the machine's local time zone.
    seen = F.to_date(F.from_utc_timestamp("first_seen", SYDNEY))
    versions = [(row.seen, row.feed_version) for row in
                read(spark, lake.table("silver", "feed_versions")).orderBy("first_seen", "feed_version")
                .select(seen.alias("seen"), "feed_version").collect()]  # oldest first, by full timestamp
    if not versions:
        raise ValueError("No timetable in Silver yet; run silver first")
    pairs = []
    for day in dates:
        usable = [v for seen, v in versions if seen <= day]
        pairs.append((day, usable[-1] if usable else versions[0][1]))
    return spark.createDataFrame(pairs, "start_date date, feed_version string")


# Observations ------------------------------------------------------------------------------

def service_day_origin(date_col):
    """'Noon minus 12h' in Sydney, as a UTC timestamp: GTFS times count from here."""
    noon = F.to_utc_timestamp(F.concat(F.date_format(date_col, "yyyy-MM-dd"), F.lit(" 12:00:00")), SYDNEY)
    return noon - F.expr("INTERVAL 12 HOURS")


def build_observations(spark, lake, dates):
    arrivals = inferred_arrivals(spark, lake).filter(F.col("start_date").isin(dates))
    trips = read(spark, lake.table("silver", "trips")).select("feed_version", "trip_id", "direction_id", "shape_id")
    times = read(spark, lake.table("silver", "stop_times")).select(
        "feed_version", "trip_id", "stop_sequence", "arrival_seconds")
    stops = (arrivals
             .join(version_by_date(spark, lake, dates), "start_date")
             .join(trips, ["feed_version", "trip_id"])  # drops ADDED trips the timetable lacks
             .join(times, ["feed_version", "trip_id", "stop_sequence"]))
    trip = Window.partitionBy("trip_id", "start_date").orderBy("stop_sequence")
    prev = lambda c: F.lag(c).over(trip)
    pairs = (stops
             .select("*", prev("stop_sequence").alias("from_seq"), prev("stop_id").alias("from_stop_id"),
                     prev("arrival_delay").alias("from_delay"), prev("arrival_time").alias("from_time"),
                     prev("arrival_seconds").alias("from_seconds"), prev("method").alias("from_method"))
             .filter(F.col("stop_sequence") == F.col("from_seq") + 1))  # a gap means a missing stop
    scheduled_from = F.timestamp_seconds(F.unix_timestamp(service_day_origin("start_date")) + F.col("from_seconds"))
    return pairs.select(
        "trip_id", "start_date", "feed_version", "route_id", "direction_id", "shape_id",
        F.col("from_seq").alias("from_stop_sequence"), "from_stop_id", F.col("stop_id").alias("to_stop_id"),
        scheduled_from.alias("scheduled_departure"),
        F.hour(F.from_utc_timestamp(scheduled_from, SYDNEY)).alias("hour"),
        F.when(F.dayofweek("start_date") == 1, "sunday").when(F.dayofweek("start_date") == 7, "saturday")
        .otherwise("weekday").alias("day_type"),
        F.col("from_delay").alias("delay_at_from"), F.col("arrival_delay").alias("delay_at_to"),
        (F.col("arrival_delay") - F.col("from_delay")).alias("delay_added"),
        (F.col("arrival_seconds") - F.col("from_seconds")).alias("scheduled_seconds"),
        (F.unix_timestamp("arrival_time") - F.unix_timestamp("from_time")).alias("actual_seconds"),
        # Arriving at the next stop before the previous one is impossible: keep the row for
        # inspection but leave it out of segment_delay.
        F.when(F.unix_timestamp("arrival_time") < F.unix_timestamp("from_time"), "implausible")
        .when((F.col("from_method") == "passed_report") & (F.col("method") == "passed_report"), "both_passed")
        .otherwise("predicted").alias("quality"),
    )


def changed_dates(spark, lake, since_version):
    """Service dates with arrivals inserted or updated after since_version (Change Data Feed)."""
    path = lake.table("silver", "trip_stop_arrivals")
    current = version(spark, path)
    if since_version is not None and since_version >= current:
        return [], current
    if since_version is None:  # first run: everything
        rows = read(spark, path).select("start_date").distinct().collect()
    else:
        rows = (spark.read.format("delta").option("readChangeFeed", "true")
                .option("startingVersion", since_version + 1).option("endingVersion", current).load(path)
                .filter(F.col("_change_type").isin("insert", "update_postimage"))
                .select("start_date").distinct().collect())
    return sorted(r.start_date for r in rows if r.start_date is not None), current


def write_observations(spark, lake, dates):
    path = lake.table("gold", "segment_observations")
    df = build_observations(spark, lake, dates)
    if exists(spark, path):
        listed = ", ".join(f"DATE'{d.isoformat()}'" for d in dates)
        df.write.format("delta").mode("overwrite").option("replaceWhere", f"start_date IN ({listed})").save(path)
    else:
        df.write.format("delta").partitionBy("start_date").save(path)


# Aggregates --------------------------------------------------------------------------------

def build_segment_delay(spark, lake):
    read(spark, lake.table("gold", "segment_observations")).createOrReplaceTempView("wtb_segment_observations")
    return spark.sql(f"""
        SELECT route_id, direction_id, from_stop_id, to_stop_id,
               coalesce(day_type, 'all') AS day_type,
               hour,  -- NULL = all hours
               count(*) AS samples,
               count(DISTINCT trip_id, start_date) AS trips,
               percentile_approx(delay_added, 0.5) AS median_delay_added,
               percentile_approx(delay_added, 0.9) AS p90_delay_added,
               avg(delay_added) AS mean_delay_added,
               percentile_approx(scheduled_seconds, 0.5) AS median_scheduled_seconds,
               percentile_approx(actual_seconds, 0.5) AS median_actual_seconds,
               avg(CAST(delay_added > {LATE_SECONDS} AS DOUBLE)) AS share_adding_over_60s,  -- double, not decimal
               sum(CASE WHEN quality = 'both_passed' THEN 1 ELSE 0 END) AS samples_both_passed,
               min(start_date) AS first_service_date,
               max(start_date) AS last_service_date
        FROM wtb_segment_observations
        WHERE quality != 'implausible'
        GROUP BY GROUPING SETS (
            (route_id, direction_id, from_stop_id, to_stop_id, day_type, hour),  -- day type at an hour
            (route_id, direction_id, from_stop_id, to_stop_id, day_type),        -- day type, all hours
            (route_id, direction_id, from_stop_id, to_stop_id, hour),            -- all days at an hour
            (route_id, direction_id, from_stop_id, to_stop_id)                   -- all days, all hours
        )""")


# Geometry ----------------------------------------------------------------------------------

def stretch_geometry(spark, lake, feed_version):
    """Road path per (route, direction, stretch), from the stretch's most common shape.

    The shape is cut between the two stops' shape_dist_traveled. Joining every shape
    point to every stretch of its shape would be points x stretches rows, so both sides
    are bucketed by distance (a range join): a point only meets stretches in its bucket.
    Without distances in the feed, the path is a straight line between the two stops.
    """
    pick = lambda name: read(spark, lake.table("silver", name)).filter(F.col("feed_version") == feed_version)
    trips = pick("trips").select("trip_id", "route_id", "direction_id", "shape_id")
    stops = pick("stops").select("stop_id", "stop_name", "stop_lat", "stop_lon")
    trip = Window.partitionBy("trip_id").orderBy("stop_sequence")
    times = pick("stop_times").select("trip_id", "stop_sequence", "stop_id", "shape_dist_traveled")
    legs = (times
            .select("*", F.lag("stop_id").over(trip).alias("from_stop_id"),
                    F.lag("shape_dist_traveled").over(trip).alias("from_dist"),
                    F.lag("stop_sequence").over(trip).alias("from_seq"))
            .filter(F.col("stop_sequence") == F.col("from_seq") + 1)
            .join(trips, "trip_id")
            .withColumnRenamed("stop_id", "to_stop_id")
            .withColumnRenamed("shape_dist_traveled", "to_dist")
            .groupBy(*STRETCH, "shape_id", "from_dist", "to_dist")
            .count())
    best = Window.partitionBy(*STRETCH).orderBy(F.desc("count"), "shape_id", "from_dist")
    legs = (legs.withColumn("_rank", F.row_number().over(best)).filter("_rank = 1").drop("_rank", "count")
            .withColumn("stretch_key", F.monotonically_increasing_id())
            .localCheckpoint(eager=True))

    has_dist = F.col("from_dist").isNotNull() & F.col("to_dist").isNotNull() & (F.col("to_dist") > F.col("from_dist"))
    bucket = lambda c: F.floor(F.col(c) / GEOMETRY_BIN_METRES).cast("long")
    spans = (legs.filter(has_dist)
             .select("stretch_key", "shape_id", "from_dist", "to_dist",
                     F.explode(F.sequence(bucket("from_dist"), bucket("to_dist"))).alias("bucket")))
    points = (pick("shapes")
              .select("shape_id", F.col("shape_dist_traveled").alias("dist"), "shape_pt_sequence",
                      F.col("shape_pt_lon").alias("lon"), F.col("shape_pt_lat").alias("lat"))
              .filter(F.col("dist").isNotNull())
              .withColumn("bucket", bucket("dist")))
    inner = (spans.join(points, ["shape_id", "bucket"])
             .filter(F.col("dist").between(F.col("from_dist"), F.col("to_dist")))
             .groupBy("stretch_key")
             .agg(F.array_sort(F.collect_list(F.struct("dist", "shape_pt_sequence", "lon", "lat"))).alias("pts")))

    s_from = stops.select(*[F.col(c).alias(f"from_{c}") for c in stops.columns])
    s_to = stops.select(*[F.col(c).alias(f"to_{c}") for c in stops.columns])
    ends = lambda side: F.array(F.col(f"{side}_stop_lon"), F.col(f"{side}_stop_lat"))
    middle = F.coalesce(F.transform("pts", lambda p: F.array(p["lon"], p["lat"])),
                        F.array().cast("array<array<double>>"))
    return (legs.join(inner, "stretch_key", "left")
            .join(s_from, "from_stop_id").join(s_to, "to_stop_id")
            .select(*STRETCH, "shape_id", F.lit(feed_version).alias("feed_version"),
                    F.col("from_stop_name"), F.col("to_stop_name"),
                    F.concat(F.array(ends("from")), middle, F.array(ends("to"))).alias("coordinates"),
                    F.when(has_dist, F.col("to_dist") - F.col("from_dist")).alias("length_m"),
                    F.when(has_dist & F.col("pts").isNotNull(), "shape").otherwise("straight_line")
                    .alias("geometry_source")))


def write_geometry(spark, lake):
    path = lake.table("gold", "segment_geometry")
    wanted = {r.feed_version for r in read(spark, lake.table("silver", "feed_versions")).collect()}
    done = {r.feed_version for r in read(spark, path).select("feed_version").distinct().collect()} \
        if exists(spark, path) else set()
    for feed_version in sorted(wanted - done):
        df = stretch_geometry(spark, lake, feed_version)
        if exists(spark, path):
            (df.write.format("delta").mode("overwrite")
             .option("replaceWhere", f"feed_version = '{feed_version}'").save(path))
        else:
            df.write.format("delta").partitionBy("feed_version").save(path)
    return len(wanted - done)


# Orchestration -----------------------------------------------------------------------------

def read_watermark(spark, lake):
    path = lake.table("gold", "_state")
    if not exists(spark, path):
        return None
    row = read(spark, path).filter("source = 'trip_stop_arrivals'").first()
    return row.version if row else None


def write_watermark(spark, lake, value):
    (spark.createDataFrame([("trip_stop_arrivals", value)], "source string, version long")
     .write.format("delta").mode("overwrite").save(lake.table("gold", "_state")))


def run(spark, lake: Lake):
    if not exists(spark, lake.table("silver", "trip_stop_arrivals")):
        return {"service_dates_rebuilt": 0, "geometry_versions": 0}
    geometry_versions = write_geometry(spark, lake)
    dates, current = changed_dates(spark, lake, read_watermark(spark, lake))
    if dates:
        write_observations(spark, lake, dates)
        build_segment_delay(spark, lake).write.format("delta").mode("overwrite") \
            .option("overwriteSchema", "true").save(lake.table("gold", "segment_delay"))
    write_watermark(spark, lake, current)  # last: a crash before this just redoes the dates
    return {"service_dates_rebuilt": len(dates), "geometry_versions": geometry_versions}


# Quick look --------------------------------------------------------------------------------

def colour(seconds):
    if seconds is None:
        return "#9e9e9e"
    if seconds <= 0:
        return "#2e7d32"
    if seconds <= 30:
        return "#f9a825"
    if seconds <= LATE_SECONDS:
        return "#ef6c00"
    return "#c62828"


def geojson(spark, lake, route, day_type="all", hour=None):
    """FeatureCollection of one route's stretches coloured by median delay added
    (geojson.io reads the stroke properties)."""
    routes = read(spark, lake.table("silver", "routes"))
    ids = [r.route_id for r in routes.filter((F.col("route_id") == route) | (F.col("route_short_name") == route))
           .select("route_id").distinct().collect()]
    if not ids:
        raise ValueError(f"No route matches {route!r}")
    delay = read(spark, lake.table("gold", "segment_delay")).filter(
        F.col("route_id").isin(ids) & (F.col("day_type") == day_type)
        & (F.col("hour").isNull() if hour is None else F.col("hour") == hour))
    newest = Window.partitionBy(*STRETCH).orderBy(F.desc("feed_version"))
    shapes = (read(spark, lake.table("gold", "segment_geometry")).filter(F.col("route_id").isin(ids))
              .withColumn("_n", F.row_number().over(newest)).filter("_n = 1").drop("_n"))
    features = []
    for r in delay.join(shapes, STRETCH).collect():
        features.append({
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [list(c) for c in r.coordinates]},
            "properties": {
                "route_id": r.route_id, "direction_id": r.direction_id,
                "from": r.from_stop_name, "to": r.to_stop_name,
                "median_delay_added_s": r.median_delay_added, "p90_delay_added_s": r.p90_delay_added,
                "samples": r.samples, "samples_both_passed": r.samples_both_passed,
                "stroke": colour(r.median_delay_added), "stroke-width": 5,
            },
        })
    return {"type": "FeatureCollection", "features": features}
