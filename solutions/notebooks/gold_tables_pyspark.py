# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: reporting tables (PySpark reference solution)
# MAGIC Full rebuild from silver on every run. Replace `<your_catalog>`.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "<your_catalog>"
silver = spark.table(f"{CATALOG}.quake.silver_events").filter(
    F.col("event_type") == "earthquake"
)

# COMMAND ----------

# region = text after the last comma in "place", e.g. "12 km SSW of Volcano, Hawaii" -> "Hawaii"
reg = F.trim(F.regexp_extract("place", r"([^,]+)$", 1))
region = F.when(reg.isNull() | (reg == ""), F.lit("Unknown")).otherwise(reg)

daily = silver.groupBy(
    F.to_date("event_time").alias("event_date"), region.alias("region")
).agg(
    F.count("*").alias("quakes"),
    F.sum(F.when(F.col("magnitude") >= 4, 1).otherwise(0)).alias("quakes_m4_plus"),
    F.max("magnitude").alias("max_magnitude"),
    F.round(F.avg("depth_km"), 1).alias("avg_depth_km"),
)

(daily.write.mode("overwrite").option("overwriteSchema", "true")
      .saveAsTable(f"{CATALOG}.quake.gold_daily_region"))

# COMMAND ----------

significant = (
    silver.filter(F.col("magnitude") >= 5)
    .select("event_id", "event_time", "magnitude", "place", "depth_km", "status", "tsunami", "url")
    .orderBy(F.col("event_time").desc())
)

(significant.write.mode("overwrite").option("overwriteSchema", "true")
            .saveAsTable(f"{CATALOG}.quake.gold_significant"))
