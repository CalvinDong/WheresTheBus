"""Spark session with Delta Lake: local on a laptop, reused as-is on Databricks."""

import os
from pathlib import Path
import sys

HOMEBREW_JAVA17 = Path("/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home")


def get_spark(app_name="wheresthebus"):
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:  # Databricks (or a test) already created one
        return active
    # Spark 4 needs Java 17+. Use Homebrew's keg-only JDK unless JAVA_HOME is set.
    if "JAVA_HOME" not in os.environ and HOMEBREW_JAVA17.exists():
        os.environ["JAVA_HOME"] = str(HOMEBREW_JAVA17)
    # Python workers (UDFs) must use the driver's interpreter, not whatever python3 is on PATH.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    # ...and must be able to import this package, which UDFs are pickled by reference to.
    package_root = str(Path(__file__).resolve().parents[1])
    paths = [p for p in os.environ.get("PYTHONPATH", "").split(os.pathsep) if p]
    if package_root not in paths:
        os.environ["PYTHONPATH"] = os.pathsep.join([package_root, *paths])
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("WTB_SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("WTB_SHUFFLE_PARTITIONS", "8"))
        .config("spark.driver.memory", os.environ.get("WTB_DRIVER_MEMORY", "4g"))
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
