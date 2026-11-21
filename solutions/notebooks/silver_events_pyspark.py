# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: one correct row per earthquake (PySpark reference solution)
# MAGIC Reads one day of bronze files and MERGEs them into `quake.silver_events`.
# MAGIC Replace `<your_catalog>` and `<storage-account>` below.

# COMMAND ----------

from pyspark.sql import functions as F, Window

dbutils.widgets.text("run_date", "")
run_date = dbutils.widgets.get("run_date")  # e.g. 2026-11-20, passed by Airflow
CATALOG = "<your_catalog>"
LAKE = "abfss://lake@<storage-account>.dfs.core.windows.net"

# COMMAND ----------

raw = spark.read.option("multiLine", "true").json(
    f"{LAKE}/bronze/earthquakes/date={run_date}/"
)

events = (
    raw.select(F.explode("features").alias("f"))
    .select(
        F.col("f.id").alias("event_id"),
        F.expr("timestamp_millis(f.properties.time)").alias("event_time"),
        F.expr("timestamp_millis(f.properties.updated)").alias("updated_at"),
        F.col("f.properties.mag").cast("double").alias("magnitude"),
        F.col("f.properties.magType").alias("mag_type"),
        F.col("f.properties.place").alias("place"),
        F.col("f.geometry.coordinates")[1].alias("latitude"),
        F.col("f.geometry.coordinates")[0].alias("longitude"),
        F.col("f.geometry.coordinates")[2].alias("depth_km"),
        F.col("f.properties.status").alias("status"),
        F.col("f.properties.tsunami").cast("int").alias("tsunami"),
        F.col("f.properties.type").alias("event_type"),
        F.col("f.properties.url").alias("url"),
        F.current_timestamp().alias("_loaded_at"),
    )
)

# the same event can appear in several hourly files -> keep its newest version
w = Window.partitionBy("event_id").orderBy(F.col("updated_at").desc())
latest = events.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
latest.createOrReplaceTempView("updates")

# COMMAND ----------

# older versions must never overwrite newer ones -> safe to rerun in any order
spark.sql(f"""
  MERGE INTO {CATALOG}.quake.silver_events AS t
  USING updates AS s
  ON t.event_id = s.event_id
  WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *
""")
