"""Silver realtime: decode GTFS-realtime payloads into rows and infer stop arrivals.

stop_time_updates  one row per (snapshot, trip, stop): what the feed said at that moment.
trip_stop_arrivals one row per (trip, service date, stop): the inferred actual arrival,
                   i.e. the newest report made once the bus had passed the stop
                   (reported time <= feed time). Updated incrementally with MERGE.
vehicle_positions  one row per (snapshot, vehicle).

Identical payloads (same SHA-256) are decoded once. Decoding uses a plain Python UDF
returning an array of structs, which also runs on Databricks serverless (no RDDs).
"""

from pyspark.sql import Window, functions as F
from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, IntegerType, LongType,
                               StringType, StructField, StructType)

from wtb.lake import Lake, enable_change_feed, exists, merge_insert_new, read

TRIP_UPDATE_ROW = StructType([
    StructField("entity_id", StringType()),
    StructField("is_deleted", BooleanType()),
    StructField("trip_id", StringType()),
    StructField("route_id", StringType()),
    StructField("start_date", StringType()),
    StructField("start_time", StringType()),
    StructField("trip_schedule_relationship", StringType()),
    StructField("vehicle_id", StringType()),
    StructField("stop_sequence", IntegerType()),
    StructField("stop_id", StringType()),
    StructField("stop_schedule_relationship", StringType()),
    StructField("arrival_delay", IntegerType()),
    StructField("arrival_time", LongType()),
    StructField("departure_delay", IntegerType()),
    StructField("departure_time", LongType()),
])
VEHICLE_ROW = StructType([
    StructField("entity_id", StringType()),
    StructField("trip_id", StringType()),
    StructField("route_id", StringType()),
    StructField("start_date", StringType()),
    StructField("vehicle_id", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("bearing", DoubleType()),
    StructField("speed", DoubleType()),
    StructField("position_timestamp", LongType()),
    StructField("current_stop_sequence", IntegerType()),
    StructField("stop_id", StringType()),
    StructField("congestion_level", StringType()),
    StructField("occupancy_status", StringType()),
])


def _opt(message, field):
    """Protobuf optional field, or None when absent (keeps 'no delay' distinct from 0)."""
    return getattr(message, field) if message.HasField(field) else None


def decode_trip_updates(content):
    from google.transit import gtfs_realtime_pb2 as rt

    feed = rt.FeedMessage()
    feed.ParseFromString(bytes(content))
    trip_rel = rt.TripDescriptor.ScheduleRelationship.Name
    stop_rel = rt.TripUpdate.StopTimeUpdate.ScheduleRelationship.Name
    rows = []
    for entity in feed.entity:
        if not entity.HasField("trip_update") and not entity.is_deleted:
            continue
        update = entity.trip_update
        trip = update.trip
        base = (entity.id, entity.is_deleted, _opt(trip, "trip_id"), _opt(trip, "route_id"),
                _opt(trip, "start_date"), _opt(trip, "start_time"),
                trip_rel(trip.schedule_relationship) if trip.HasField("schedule_relationship") else None,
                _opt(update.vehicle, "id") if update.HasField("vehicle") else None)
        if not update.stop_time_update:  # e.g. a cancelled trip: keep it as one row
            rows.append(base + (None,) * 7)
        for stu in update.stop_time_update:
            arrival = stu.arrival if stu.HasField("arrival") else None
            departure = stu.departure if stu.HasField("departure") else None
            rows.append(base + (
                _opt(stu, "stop_sequence"), _opt(stu, "stop_id"),
                stop_rel(stu.schedule_relationship) if stu.HasField("schedule_relationship") else None,
                _opt(arrival, "delay") if arrival else None, _opt(arrival, "time") if arrival else None,
                _opt(departure, "delay") if departure else None, _opt(departure, "time") if departure else None,
            ))
    return rows


def decode_vehicle_positions(content):
    from google.transit import gtfs_realtime_pb2 as rt

    feed = rt.FeedMessage()
    feed.ParseFromString(bytes(content))
    rows = []
    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue
        v = entity.vehicle
        trip = v.trip if v.HasField("trip") else None
        position = v.position if v.HasField("position") else None
        enum_name = lambda enum, msg, field: enum.Name(getattr(msg, field)) if msg.HasField(field) else None
        rows.append((
            entity.id,
            _opt(trip, "trip_id") if trip else None, _opt(trip, "route_id") if trip else None,
            _opt(trip, "start_date") if trip else None,
            _opt(v.vehicle, "id") if v.HasField("vehicle") else None,
            position.latitude if position else None, position.longitude if position else None,
            _opt(position, "bearing") if position else None, _opt(position, "speed") if position else None,
            _opt(v, "timestamp"), _opt(v, "current_stop_sequence"), _opt(v, "stop_id"),
            enum_name(rt.VehiclePosition.CongestionLevel, v, "congestion_level"),
            enum_name(rt.VehiclePosition.OccupancyStatus, v, "occupancy_status"),
        ))
    return rows


def unprocessed(spark, lake, kind):
    """Bronze payloads whose content has not been decoded yet, one per distinct SHA-256."""
    payloads = lake.table("bronze", f"{kind}_payloads")
    if not exists(spark, payloads):
        return None
    df = read(spark, payloads)
    log = lake.table("silver", f"_processed_{kind}")
    if exists(spark, log):
        df = df.join(read(spark, log).select("sha256"), "sha256", "left_anti")
    first = Window.partitionBy("sha256").orderBy("feed_timestamp", "snapshot_id")
    return df.withColumn("_n", F.row_number().over(first)).filter("_n = 1").drop("_n")


def mark_processed(spark, lake, kind, batch):
    merge_insert_new(spark, lake.table("silver", f"_processed_{kind}"),
                     batch.select("sha256", "snapshot_id", F.current_timestamp().alias("processed_at")),
                     ["sha256"])


def explode_decoded(batch, decoder, schema):
    decode = F.udf(decoder, ArrayType(schema), useArrow=False)  # no pandas/pyarrow needed
    return (batch.select("snapshot_id", "sha256", "feed_timestamp",
                         F.explode(decode("content")).alias("r"))
            .select("snapshot_id", "sha256", "feed_timestamp", "r.*"))


def append(df, path, partition_by):
    df.write.format("delta").mode("append").partitionBy(*partition_by).save(path)


ARRIVAL_KEYS = ("trip_id", "start_date", "stop_sequence")
REPORT_WINDOW_DAYS = 2  # a trip-stop's reports all fall within this many days of each other


def arrival_reports(updates):
    """Stop-level reports that can describe an arrival (no skipped stops, no trip-only rows)."""
    return (updates
            .filter(F.col("stop_sequence").isNotNull() & F.col("trip_id").isNotNull())
            .filter(F.coalesce(F.col("stop_schedule_relationship"), F.lit("SCHEDULED")) != "SKIPPED"))


def recount_reports(spark, lake, batch, updates):
    """Total reports per touched key, counted from stop_time_updates itself.

    Counting from the table (which never holds a payload twice) instead of adding the
    batch's count to the stored one makes a retried chunk give the same answer.
    """
    low, high = updates.agg(F.min("feed_date"), F.max("feed_date")).first()
    stored = (read(spark, lake.table("silver", "stop_time_updates"))
              .filter(F.col("feed_date").between(F.date_sub(F.lit(low), REPORT_WINDOW_DAYS),
                                                 F.date_add(F.lit(high), REPORT_WINDOW_DAYS))))
    counts = arrival_reports(stored).groupBy(*ARRIVAL_KEYS).agg(F.count("*").alias("report_count"))
    b, c = batch.alias("b"), counts.alias("c")
    match = [F.col("b.trip_id") == F.col("c.trip_id"), F.col("b.start_date").eqNullSafe(F.col("c.start_date")),
             F.col("b.stop_sequence") == F.col("c.stop_sequence")]
    return b.drop("report_count").join(c, match, "left").select("b.*", F.col("c.report_count"))


def update_arrivals(spark, lake, updates):
    """Fold a batch of stop_time_updates into trip_stop_arrivals.

    Per (trip, service date, stop sequence): count every report, keep the newest report
    of any kind (last_report_*), and the newest one made after the bus had passed
    (observed_*: reported time <= feed time). See inferred_arrivals for how they combine.
    Every field is either recounted from stop_time_updates or picked as the newest by
    feed time, so applying the same chunk twice (a retry after a crash) changes nothing.
    Expects this chunk's rows to be in stop_time_updates already.
    """
    from delta.tables import DeltaTable

    event_time = F.coalesce("arrival_time", "departure_time")
    rows = (arrival_reports(updates)
            .withColumn("event_time", event_time)
            .withColumn("delay", F.coalesce("arrival_delay", "departure_delay"))
            .withColumn("passed", F.col("event_time") <= F.unix_timestamp("feed_timestamp")))
    report = F.struct("feed_timestamp", "event_time", "delay", "snapshot_id")
    passed = F.when(F.col("passed"), report)
    batch = (rows.groupBy(*ARRIVAL_KEYS)
             .agg(F.first("route_id", ignorenulls=True).alias("route_id"),
                  F.first("stop_id", ignorenulls=True).alias("stop_id"),
                  F.lit(None).cast("long").alias("report_count"),  # filled by recount_reports
                  F.min("feed_timestamp").alias("first_reported"),
                  F.max("feed_timestamp").alias("last_reported"),
                  F.max(report).alias("r"),  # struct max = newest feed_timestamp first
                  F.max(passed).alias("p"))
             .select("trip_id", "start_date", "stop_sequence", "route_id", "stop_id",
                     "report_count", "first_reported", "last_reported",
                     F.timestamp_seconds("r.event_time").alias("last_report_time"),
                     F.col("r.delay").alias("last_report_delay"),
                     F.col("p.feed_timestamp").alias("observed_in_feed_at"),
                     F.timestamp_seconds("p.event_time").alias("observed_time"),
                     F.col("p.delay").alias("observed_delay"),
                     F.col("p.snapshot_id").alias("observed_snapshot_id")))
    batch = recount_reports(spark, lake, batch, updates)
    path = lake.table("silver", "trip_stop_arrivals")
    if not exists(spark, path):
        # Change Data Feed lets Gold rebuild only the service dates whose arrivals changed.
        batch.write.format("delta").option("delta.enableChangeDataFeed", "true").save(path)
        return
    enable_change_feed(spark, path)  # tables created before Gold existed
    newer = "s.observed_in_feed_at IS NOT NULL AND (t.observed_in_feed_at IS NULL OR s.observed_in_feed_at > t.observed_in_feed_at)"
    keep = lambda col: f"CASE WHEN {newer} THEN s.{col} ELSE t.{col} END"
    latest = lambda col: f"CASE WHEN s.last_reported > t.last_reported THEN s.{col} ELSE t.{col} END"
    (DeltaTable.forPath(spark, path).alias("t")
     .merge(batch.alias("s"), "t.trip_id = s.trip_id AND t.start_date <=> s.start_date AND t.stop_sequence = s.stop_sequence")
     .whenMatchedUpdate(set={
         "report_count": "s.report_count",
         "first_reported": "least(t.first_reported, s.first_reported)",
         "last_reported": "greatest(t.last_reported, s.last_reported)",
         **{c: latest(c) for c in ("last_report_time", "last_report_delay")},
         "route_id": "coalesce(t.route_id, s.route_id)",
         "stop_id": "coalesce(t.stop_id, s.stop_id)",
         **{c: keep(c) for c in ("observed_in_feed_at", "observed_time", "observed_delay", "observed_snapshot_id")},
     })
     .whenNotMatchedInsertAll()
     .execute())


def inferred_arrivals(spark, lake):
    """Best estimate of when each bus reached each stop, for stops it has finished.

    TfNSW drops a stop from the feed once the bus passes it, so a report made after
    passing is rare (caught only if a poll lands in that brief window). Methods:
      passed_report    newest report made at or after the reported arrival time
      last_prediction  otherwise, the last prediction before the stop disappeared from
                       the feed while the trip was still reported (so it was passed)
    Stops still ahead of the bus, or trips that left the feed entirely, are excluded.
    """
    arrivals = read(spark, lake.table("silver", "trip_stop_arrivals"))
    trip = Window.partitionBy("trip_id", "start_date")
    dropped = F.col("last_reported") < F.max("last_reported").over(trip)
    return (arrivals
            .withColumn("method", F.when(F.col("observed_time").isNotNull(), "passed_report")
                        .when(dropped, "last_prediction"))
            .filter(F.col("method").isNotNull())
            .withColumn("arrival_time", F.coalesce("observed_time", "last_report_time"))
            .withColumn("arrival_delay", F.when(F.col("method") == "passed_report", F.col("observed_delay"))
                        .otherwise(F.col("last_report_delay")))
            .select("trip_id", "start_date", "route_id", "stop_sequence", "stop_id",
                    "arrival_time", "arrival_delay", "method", "report_count"))


def decode_trip_update_batch(spark, lake, batch):
    updates = (explode_decoded(batch, decode_trip_updates, TRIP_UPDATE_ROW)
               .withColumn("start_date", F.to_date("start_date", "yyyyMMdd"))
               .withColumn("feed_date", F.to_date("feed_timestamp"))
               .localCheckpoint(eager=True))
    replace_append(spark, updates, lake.table("silver", "stop_time_updates"), batch)
    update_arrivals(spark, lake, updates)


def decode_vehicle_batch(spark, lake, batch):
    positions = (explode_decoded(batch, decode_vehicle_positions, VEHICLE_ROW)
                 .withColumn("start_date", F.to_date("start_date", "yyyyMMdd"))
                 .withColumn("position_time", F.timestamp_seconds("position_timestamp"))
                 .withColumn("feed_date", F.to_date("feed_timestamp")))
    replace_append(spark, positions, lake.table("silver", "vehicle_positions"), batch)


def replace_append(spark, df, path, batch):
    """Append, first removing rows a crashed earlier run may have left for these payloads."""
    from delta.tables import DeltaTable

    if exists(spark, path):
        shas = [r.sha256 for r in batch.select("sha256").collect()]
        DeltaTable.forPath(spark, path).delete(F.col("sha256").isin(shas))
    append(df, path, ["feed_date"])


def process(spark, lake, kind, handle, chunk_size):
    """Decode unprocessed payloads in chunks so memory stays bounded (a day is ~4 GB)."""
    pending = unprocessed(spark, lake, kind)
    if pending is None:
        return 0
    shas = [r.sha256 for r in pending.select("sha256", "feed_timestamp").orderBy("feed_timestamp").collect()]
    for i in range(0, len(shas), chunk_size):
        batch = pending.filter(F.col("sha256").isin(shas[i:i + chunk_size])).localCheckpoint(eager=True)
        handle(spark, lake, batch)
        mark_processed(spark, lake, kind, batch)  # last: marks the chunk complete
    return len(shas)


def run(spark, lake: Lake, chunk_size=120):
    return {
        "trip_update_payloads": process(spark, lake, "realtime", decode_trip_update_batch, chunk_size),
        "vehicle_position_payloads": process(spark, lake, "vehiclepos", decode_vehicle_batch, chunk_size),
    }
