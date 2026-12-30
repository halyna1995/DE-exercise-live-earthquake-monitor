-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold: tables for reports (SQL)
-- MAGIC Builds two report tables from `quake.silver_events`, and a small table that cleans region names.
-- MAGIC All tables are rebuilt completely on every run, so a rerun never makes duplicates.

-- COMMAND ----------

USE CATALOG dbw_quake_lab;

-- COMMAND ----------

-- Mapping table: messy region name -> clean region name
-- Each raw_region must be here only once, otherwise the join would count quakes twice
CREATE OR REPLACE TABLE quake.region_mapping AS
SELECT * FROM VALUES
  ('CA',                            'California'),
  ('MX',                            'Mexico'),
  ('south of the Fiji Islands',     'Fiji'),
  ('Fiji region',                   'Fiji'),
  ('South Sandwich Islands region', 'South Sandwich Islands')
AS mapping(raw_region, clean_region);

-- COMMAND ----------

-- One row per day and region
CREATE OR REPLACE TABLE quake.gold_daily_region AS
WITH earthquakes AS (
  SELECT
    DATE(event_time) AS event_date,
    -- region = text after the last comma: "12 km SSW of Volcano, Hawaii" -> "Hawaii"
    -- a place without a comma stays as it is; an empty place becomes "Unknown"
    COALESCE(NULLIF(TRIM(element_at(split(place, ','), -1)), ''), 'Unknown') AS raw_region,
    magnitude,
    depth_km
  FROM quake.silver_events
  WHERE event_type = 'earthquake'
),
cleaned AS (
  SELECT
    e.event_date,
    -- use the clean name if there is one, otherwise keep the original name
    COALESCE(m.clean_region, e.raw_region) AS region,
    e.magnitude,
    e.depth_km
  FROM earthquakes AS e
  LEFT JOIN quake.region_mapping AS m
    ON e.raw_region = m.raw_region
)
SELECT
  event_date,
  region,
  COUNT(*)                                         AS quakes,
  SUM(CASE WHEN magnitude >= 4 THEN 1 ELSE 0 END)  AS quakes_m4_plus,
  MAX(magnitude)                                   AS max_magnitude,
  ROUND(AVG(depth_km), 1)                          AS avg_depth_km
FROM cleaned
GROUP BY event_date, region;

-- COMMAND ----------

-- All strong earthquakes (magnitude 5 or more), newest first
CREATE OR REPLACE TABLE quake.gold_significant AS
SELECT event_id, event_time, magnitude, place, depth_km, status, tsunami, url
FROM quake.silver_events
WHERE event_type = 'earthquake'
  AND magnitude >= 5
ORDER BY event_time DESC;
