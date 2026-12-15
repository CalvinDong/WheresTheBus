"""Where tables live and the Delta write patterns shared by every layer."""

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Lake:
    """Path-based Delta tables: <root>/<layer>/<name>. On Databricks these become catalog tables."""

    root: Path

    def table(self, layer, name):
        return str(Path(self.root).resolve() / layer / name)

    def staging(self, *parts):
        return Path(self.root).resolve().joinpath("_staging", *parts)


def exists(spark, path):
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, path)


def read(spark, path):
    return spark.read.format("delta").load(path)


def merge_insert_new(spark, path, source, keys, partition_by=None):
    """Insert source rows whose keys are not in the table yet; return exactly those rows.

    The returned DataFrame is materialised before writing, so it still holds the new
    rows afterwards (a lazy anti-join would re-run against the updated table).
    """
    from delta.tables import DeltaTable

    if exists(spark, path):
        current = read(spark, path).select(*keys)
        new = source.dropDuplicates(keys).join(current, keys, "left_anti").localCheckpoint(eager=True)
        condition = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
        (DeltaTable.forPath(spark, path).alias("t")
         .merge(new.alias("s"), condition)
         .whenNotMatchedInsertAll()
         .execute())
        return new
    new = source.dropDuplicates(keys).localCheckpoint(eager=True)
    writer = new.write.format("delta")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)
    return new


def enable_change_feed(spark, path):
    """Turn on Delta Change Data Feed so readers can ask 'what changed since version N'.

    Only commits when the property is missing, so calling it every run is cheap.
    """
    from delta.tables import DeltaTable

    properties = DeltaTable.forPath(spark, path).detail().first().properties
    if properties.get("delta.enableChangeDataFeed") != "true":
        spark.sql(f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")


def version(spark, path):
    from delta.tables import DeltaTable

    return DeltaTable.forPath(spark, path).history(1).first().version
