-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Silver: one correct row per earthquake (SQL reference solution)
-- MAGIC Reads one day of bronze files and MERGEs them into `quake.silver_events`.
-- MAGIC Replace `<your_catalog>` and `<storage-account>` below.
-- MAGIC The job parameter `run_date` is available as the parameter marker `:run_date`
-- MAGIC (needs a recent Databricks Runtime; older runtimes use `${run_date}` instead).

-- COMMAND ----------

USE CATALOG <your_catalog>;

-- COMMAND ----------

MERGE INTO quake.silver_events AS t
USING (
  WITH raw AS (
    SELECT explode(features) AS f
    FROM read_files(
      concat('abfss://lake@<storage-account>.dfs.core.windows.net/bronze/earthquakes/date=', :run_date, '/'),
      format => 'json',
      multiLine => true
    )
  ),
  events AS (
    SELECT
      f.id                                    AS event_id,
      timestamp_millis(f.properties.time)     AS event_time,
      timestamp_millis(f.properties.updated)  AS updated_at,
      CAST(f.properties.mag AS DOUBLE)        AS magnitude,
      f.properties.magType                    AS mag_type,
      f.properties.place                      AS place,
      f.geometry.coordinates[1]               AS latitude,
      f.geometry.coordinates[0]               AS longitude,
      f.geometry.coordinates[2]               AS depth_km,
      f.properties.status                     AS status,
      CAST(f.properties.tsunami AS INT)       AS tsunami,
      f.properties.type                       AS event_type,
      f.properties.url                        AS url,
      current_timestamp()                     AS _loaded_at
    FROM raw
  )
  -- the same event can appear in several hourly files -> keep its newest version
  SELECT * FROM events
  QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY updated_at DESC) = 1
) AS s
ON t.event_id = s.event_id
-- older versions must never overwrite newer ones -> safe to rerun in any order
WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
