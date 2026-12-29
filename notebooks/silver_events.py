# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: one correct row per earthquake
# MAGIC Reads one day of bronze files and merges them into `quake.silver_events`.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

# The job (and later Airflow) passes the day to process, e.g. 2026-12-25
dbutils.widgets.text("run_date", "")
run_date = dbutils.widgets.get("run_date")
if not run_date:
    raise ValueError("run_date is empty. Use a date like 2026-12-25")

CATALOG = "dbw_quake_lab"
LAKE = "abfss://lake@stquakehalyna.dfs.core.windows.net"

# COMMAND ----------

# Each file is one JSON document with a list of events called "features"
raw = spark.read.option("multiLine", "true").json(
    f"{LAKE}/bronze/earthquakes/date={run_date}/"
)

# explode: one row per earthquake instead of one row per file
events = raw.select(F.explode("features").alias("f")).select(
    F.col("f.id").alias("event_id"),
    # USGS stores time in milliseconds
    F.expr("timestamp_millis(f.properties.time)").alias("event_time"),
    F.expr("timestamp_millis(f.properties.updated)").alias("updated_at"),
    F.col("f.properties.mag").cast("double").alias("magnitude"),
    F.col("f.properties.magType").alias("mag_type"),
    F.col("f.properties.place").alias("place"),
    # coordinates are in the order: longitude, latitude, depth
    F.col("f.geometry.coordinates")[1].cast("double").alias("latitude"),
    F.col("f.geometry.coordinates")[0].cast("double").alias("longitude"),
    F.col("f.geometry.coordinates")[2].cast("double").alias("depth_km"),
    F.col("f.properties.status").alias("status"),
    F.col("f.properties.tsunami").cast("int").alias("tsunami"),
    F.col("f.properties.type").alias("event_type"),
    F.col("f.properties.url").alias("url"),
    F.current_timestamp().alias("_loaded_at"),
)

# COMMAND ----------

# Data quality check: stop before bad rows reach the silver table
bad_rows = events.filter(
    F.col("event_id").isNull()
    | F.col("latitude").isNull()
    | ~F.col("latitude").between(-90, 90)
).count()
if bad_rows > 0:
    raise ValueError(f"{bad_rows} rows have no event_id or a wrong latitude")

# COMMAND ----------

# One event can be in several hourly files, so keep only its newest version
newest_first = Window.partitionBy("event_id").orderBy(F.col("updated_at").desc())
latest = (
    events.withColumn("rn", F.row_number().over(newest_first))
    .filter("rn = 1")
    .drop("rn")
)
latest.createOrReplaceTempView("updates")

# COMMAND ----------

# Update only when the new version is newer, so old days are safe to rerun
result = spark.sql(f"""
  MERGE INTO {CATALOG}.quake.silver_events AS t
  USING updates AS s
  ON t.event_id = s.event_id
  WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *
""")
display(result)
