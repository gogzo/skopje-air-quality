"""Cleaning rules for silver. Used by 02_silver_readings_incremental and by the tests."""

from pyspark.sql import functions as F
from pyspark.sql.window import Window


def clean(batch):
    """Take raw bronze rows and return two DataFrames: good rows and quarantined rows."""

    # Dedup within the batch: newest fetch wins
    newest_first = (
        Window.partitionBy("sensorId", "measure_type", "stamp")
        .orderBy(F.to_timestamp("fetched_at").desc())
    )
    deduped = (
        batch.withColumn("rn", F.row_number().over(newest_first))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    # Cast to real types
    typed = deduped.select(
        F.col("sensorId").alias("sensor_id"),
        "measure_type",
        F.expr("try_cast(stamp AS TIMESTAMP)").alias("measured_at"),
        F.expr("try_cast(value AS DOUBLE)").alias("value"),
        F.expr("try_cast(split(position, ',')[0] AS DOUBLE)").alias("lat"),
        F.expr("try_cast(split(position, ',')[1] AS DOUBLE)").alias("lon"),
        F.col("value").alias("value_raw"),
        F.col("stamp").alias("stamp_raw"),
        F.expr("try_cast(fetched_at AS TIMESTAMP)").alias("fetched_at"),
        "source_file",
    )

    # Quarantine rules
    is_pm = F.col("measure_type").isin("pm10", "pm25")
    checked = typed.withColumn(
        "quarantine_reason",
        F.when(F.col("value").isNull(), "value_not_numeric")
         .when(F.col("measured_at").isNull(), "bad_timestamp")
         .when(F.col("measured_at") > F.current_timestamp() + F.expr("INTERVAL 10 MINUTES"), "timestamp_in_future")
         .when(is_pm & (F.col("value") < 0), "negative_pm")
         .when(~F.col("lat").between(41.85, 42.15) | ~F.col("lon").between(21.20, 21.70), "outside_skopje"),
    )

    good = (
        checked.filter(F.col("quarantine_reason").isNull())
        .drop("quarantine_reason")
        .withColumn("flag_zero_pm", is_pm & (F.col("value") == 0))
        .withColumn("silver_updated_at", F.current_timestamp())
    )
    bad = (
        checked.filter(F.col("quarantine_reason").isNotNull())
        .withColumn("quarantined_at", F.current_timestamp())
    )
    return good, bad
