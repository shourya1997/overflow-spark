"""Spark session factory. Every non-default setting has a reason next to it."""

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def get_spark(app="orderflow", cores=4, memory="6g", extra=None):
    builder = (
        SparkSession.builder.appName(app)
        .master(f"local[{cores}]")
        .config("spark.driver.memory", memory)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        # Event dates must not depend on the laptop or cluster time zone.
        .config("spark.sql.session.timeZone", "UTC")
        # The default of 200 is far too many for a few cores. AQE coalesces below this.
        .config("spark.sql.shuffle.partitions", str(cores * 4))
        # Delta log snapshots default to 50 partitions, which dominates small runs.
        .config("spark.databricks.delta.snapshotPartitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    for key, value in (extra or {}).items():
        builder = builder.config(key, value)
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
