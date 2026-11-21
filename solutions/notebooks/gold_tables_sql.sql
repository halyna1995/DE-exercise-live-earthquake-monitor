-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold: reporting tables (SQL reference solution)
-- MAGIC Full rebuild from silver on every run. Replace `<your_catalog>`.

-- COMMAND ----------

USE CATALOG <your_catalog>;

-- COMMAND ----------

-- region = text after the last comma in "place", e.g. "12 km SSW of Volcano, Hawaii" -> "Hawaii"
CREATE OR REPLACE TABLE quake.gold_daily_region AS
SELECT
  DATE(event_time)                                                              AS event_date,
  COALESCE(NULLIF(TRIM(regexp_extract(place, '([^,]+)$', 1)), ''), 'Unknown')   AS region,
  COUNT(*)                                                                      AS quakes,
  SUM(CASE WHEN magnitude >= 4 THEN 1 ELSE 0 END)                               AS quakes_m4_plus,
  MAX(magnitude)                                                                AS max_magnitude,
  ROUND(AVG(depth_km), 1)                                                       AS avg_depth_km
FROM quake.silver_events
WHERE event_type = 'earthquake'
GROUP BY ALL;

-- COMMAND ----------

CREATE OR REPLACE TABLE quake.gold_significant AS
SELECT event_id, event_time, magnitude, place, depth_km, status, tsunami, url
FROM quake.silver_events
WHERE event_type = 'earthquake' AND magnitude >= 5
ORDER BY event_time DESC;
