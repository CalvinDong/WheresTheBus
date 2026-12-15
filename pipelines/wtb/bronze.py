"""Bronze: register completed snapshots from the raw landing folders as Delta tables.

Only folders with metadata.json are complete (ingestion writes it last). Each run
adds snapshots it has not seen before, so re-running never duplicates rows.
"""

from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from wtb.lake import Lake, exists, merge_insert_new, read

# Explicit schema: metadata differs by kind (static has archive_members, realtime has
# entity_count/feed_timestamp) and inference would vary with whatever files exist.
METADATA_SCHEMA = StructType([
    StructField("schema_version", LongType()),
    StructField("snapshot_id", StringType()),
    StructField("source", StringType()),
    StructField("kind", StringType()),
    StructField("source_url", StringType()),
    StructField("requested_at_utc", StringType()),
    StructField("completed_at_utc", StringType()),
    StructField("payload_file", StringType()),
    StructField("sha256", StringType()),
    StructField("size_bytes", LongType()),
    StructField("entity_count", LongType()),
    StructField("feed_timestamp", LongType()),
])
PROTOBUF_KINDS = ("realtime", "vehiclepos")


def read_metadata(spark, landing_roots):
    """One row per completed snapshot under the landing folders (e.g. data/bronze)."""
    metadata_path = F.col("_metadata.file_path")
    folder = F.regexp_replace(metadata_path, "/metadata\\.json$", "")
    return (
        spark.read.schema(METADATA_SCHEMA)
        .option("multiLine", "true")
        # Treat date=/hour= folders as plain folders: event time comes from the payload.
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "metadata.json")
        .json([str(root) for root in landing_roots])
        .select(
            "snapshot_id", "kind", "source", "source_url", "sha256", "size_bytes", "entity_count",
            F.to_timestamp("requested_at_utc").alias("requested_at"),
            F.to_timestamp("completed_at_utc").alias("completed_at"),
            F.timestamp_seconds("feed_timestamp").alias("feed_timestamp"),
            F.concat(folder, F.lit("/"), F.col("payload_file")).alias("payload_path"),
            metadata_path.alias("metadata_path"),
            F.current_timestamp().alias("registered_at"),
        )
    )


def register_snapshots(spark, landing_roots, lake: Lake):
    """Insert snapshots not yet in bronze.snapshots; returns how many were added."""
    snapshots = read_metadata(spark, landing_roots)
    return merge_insert_new(spark, lake.table("bronze", "snapshots"), snapshots, ["snapshot_id"]).count()


def load_payloads(spark, lake: Lake, kind):
    """Load payloads for every registered snapshot of this kind that has none yet.

    Driven by the snapshots table rather than by what this run registered, so a run
    that crashed after registering snapshots still gets their payloads loaded next time.
    """
    target = lake.table("bronze", f"{kind}_payloads")
    wanted = read(spark, lake.table("bronze", "snapshots")).filter(F.col("kind") == kind)
    if exists(spark, target):
        wanted = wanted.join(read(spark, target).select("snapshot_id"), "snapshot_id", "left_anti")
    wanted = wanted.select("snapshot_id", "sha256", "feed_timestamp", "payload_path").localCheckpoint(eager=True)
    paths = [row.payload_path for row in wanted.select("payload_path").collect()]
    if not paths:
        return 0
    payloads = (
        spark.read.format("binaryFile").option("recursiveFileLookup", "true").load(paths)
        .select(F.col("path").alias("payload_path"), "content")
        .join(wanted, "payload_path")
        .drop("payload_path")
    )
    return merge_insert_new(spark, target, payloads, ["snapshot_id"]).count()


def run(spark, landing_roots, lake: Lake):
    """Register new snapshots, then load any missing protobuf payloads. Returns counts added."""
    added = {"snapshots": register_snapshots(spark, landing_roots, lake)}
    if not exists(spark, lake.table("bronze", "snapshots")):
        return {**added, **{f"{kind}_payloads": 0 for kind in PROTOBUF_KINDS}}
    for kind in PROTOBUF_KINDS:
        added[f"{kind}_payloads"] = load_payloads(spark, lake, kind)
    return added
