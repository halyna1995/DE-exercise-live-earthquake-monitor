-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Silver: one correct row per earthquake (SQL)
-- MAGIC Reads one day of bronze files and merges them into `quake.silver_events`.
-- MAGIC The job (and later Airflow) passes the day as `run_date`, e.g. 2026-12-25.

-- COMMAND ----------

USE CATALOG dbw_quake_lab;

-- COMMAND ----------

-- Data quality check: stop before bad rows reach the silver table
WITH events AS (
  -- explode: one row per earthquake instead of one row per file
  SELECT explode(features) AS f
  FROM read_files(
    concat('abfss://lake@stquakehalyna.dfs.core.windows.net/bronze/earthquakes/date=', :run_date, '/'),
    format => 'json',
    multiLine => true
  )
)
SELECT
  CASE
    WHEN count(*) > 0 THEN raise_error(concat(count(*), ' rows have no event_id or a wrong latitude'))
    ELSE 'Data quality OK'
  END AS check_result
FROM events
WHERE f.id IS NULL
   OR f.geometry.coordinates[1] IS NULL
   OR f.geometry.coordinates[1] NOT BETWEEN -90 AND 90;

-- COMMAND ----------

MERGE INTO quake.silver_events AS t
USING (
  WITH raw AS (
    SELECT explode(features) AS f
    FROM read_files(
      concat('abfss://lake@stquakehalyna.dfs.core.windows.net/bronze/earthquakes/date=', :run_date, '/'),
      format => 'json',
      multiLine => true
    )
  ),
  events AS (
    SELECT
      f.id                                       AS event_id,
      -- USGS stores time in milliseconds
      timestamp_millis(f.properties.time)        AS event_time,
      timestamp_millis(f.properties.updated)     AS updated_at,
      CAST(f.properties.mag AS DOUBLE)           AS magnitude,
      f.properties.magType                       AS mag_type,
      f.properties.place                         AS place,
      -- coordinates are in the order: longitude, latitude, depth
      CAST(f.geometry.coordinates[1] AS DOUBLE)  AS latitude,
      CAST(f.geometry.coordinates[0] AS DOUBLE)  AS longitude,
      CAST(f.geometry.coordinates[2] AS DOUBLE)  AS depth_km,
      f.properties.status                        AS status,
      CAST(f.properties.tsunami AS INT)          AS tsunami,
      f.properties.type                          AS event_type,
      f.properties.url                           AS url,
      current_timestamp()                        AS _loaded_at
    FROM raw
  )
  -- one event can be in several hourly files, so keep only its newest version
  SELECT *
  FROM events
  QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY updated_at DESC) = 1
) AS s
ON t.event_id = s.event_id
-- update only when the new version is newer, so old days are safe to rerun
WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
