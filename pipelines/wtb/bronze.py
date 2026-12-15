"""Bronze: register completed snapshots from the raw landing folders as Delta tables.

Only folders with metadata.json are complete (ingestion writes it last). Each run
adds snapshots it has not seen before, so re-running never duplicates rows.
"""

from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from wtb.lake import Lake, merge_insert_new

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


def run(spark, landing_roots, lake: Lake):
    """Register new snapshots and load new protobuf payloads. Returns counts added."""
    snapshots = read_metadata(spark, landing_roots)
    new = merge_insert_new(spark, lake.table("bronze", "snapshots"), snapshots, ["snapshot_id"])
    added = {"snapshots": new.count()}
    for kind in PROTOBUF_KINDS:
        wanted = new.filter(F.col("kind") == kind)
        paths = [row.payload_path for row in wanted.select("payload_path").collect()]
        if not paths:
            added[f"{kind}_payloads"] = 0
            continue
        payloads = (
            spark.read.format("binaryFile").option("recursiveFileLookup", "true").load(paths)
            .select(F.col("path").alias("payload_path"), "content")
            .join(wanted.select("snapshot_id", "sha256", "feed_timestamp", "payload_path"), "payload_path")
            .drop("payload_path")
        )
        merge_insert_new(spark, lake.table("bronze", f"{kind}_payloads"), payloads, ["snapshot_id"])
        added[f"{kind}_payloads"] = len(paths)
    return added
