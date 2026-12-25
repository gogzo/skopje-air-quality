# Databricks notebook source
from history import build_history

snapshots = spark.read.json("/Volumes/airquality/raw/sensors")

sensor_history = build_history(snapshots)
sensor_history.write.mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("airquality.silver.sensor_history")

display(sensor_history.orderBy("sensor_id", "valid_from"))
