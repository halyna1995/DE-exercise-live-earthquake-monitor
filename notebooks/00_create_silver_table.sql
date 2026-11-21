-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Step 5.1: create the silver table (run once)
-- MAGIC Replace `<your_catalog>` with your catalog name.

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS <your_catalog>.quake.silver_events (
  event_id    STRING NOT NULL,
  event_time  TIMESTAMP,
  updated_at  TIMESTAMP,
  magnitude   DOUBLE,
  mag_type    STRING,
  place       STRING,
  latitude    DOUBLE,
  longitude   DOUBLE,
  depth_km    DOUBLE,
  status      STRING,
  tsunami     INT,
  event_type  STRING,
  url         STRING,
  _loaded_at  TIMESTAMP
);
