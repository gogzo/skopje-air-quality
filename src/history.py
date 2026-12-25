"""SCD Type 2: turn daily snapshots of the sensor list into a history with valid_from / valid_to."""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

TRACKED = ["position", "status", "description", "type"]


def build_history(snapshots):
    """One row per version of a sensor. A new version starts when a tracked column changes."""

    by_sensor = Window.partitionBy("sensorId").orderBy("snapshot_date")

    # 1. Keep only the days where something changed (the first day always counts)
    changes = (
        snapshots.withColumn("snapshot_date", F.to_date("snapshot_date"))
        .withColumn("fingerprint", F.to_json(F.struct(*TRACKED)))
        .withColumn("previous", F.lag("fingerprint").over(by_sensor))
        .filter(F.col("previous").isNull() | (F.col("previous") != F.col("fingerprint")))
    )

    # 2. A version ends on the day the next one starts
    return (
        changes.withColumn("valid_to", F.lead("snapshot_date").over(by_sensor))
        .select(
            F.col("sensorId").alias("sensor_id"),
            *TRACKED,
            F.col("snapshot_date").alias("valid_from"),
            "valid_to",
            F.col("valid_to").isNull().alias("is_current"),
        )
    )
