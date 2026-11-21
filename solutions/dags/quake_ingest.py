"""Reference solution for Step 4: hourly ingest of USGS earthquake updates into ADLS (bronze).

Try writing your own version first. Use this file to compare, or if you get stuck.
"""
import json
from datetime import timedelta

import pendulum
import requests
from airflow.sdk import dag, task
from airflow.providers.microsoft.azure.hooks.wasb import WasbHook
from airflow.timetables.interval import CronDataIntervalTimetable

USGS_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
FMT = "%Y-%m-%dT%H:%M:%S"  # USGS assumes UTC


@dag(
    dag_id="quake_ingest",
    # Airflow 3: a plain "@hourly" gives zero-length intervals; we need real hour windows
    schedule=CronDataIntervalTimetable("@hourly", timezone="UTC"),
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=3,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["quake"],
)
def quake_ingest():

    @task
    def fetch_and_land(data_interval_start=None, data_interval_end=None) -> dict:
        params = {
            "format": "geojson",
            "updatedafter": data_interval_start.strftime(FMT),
            # without starttime the API only looks back 30 days
            "starttime": data_interval_start.subtract(days=30).strftime(FMT),
            "orderby": "time-asc",
            "limit": 20000,
        }
        resp = requests.get(USGS_URL, params=params, timeout=60)
        resp.raise_for_status()
        payload = resp.json()

        if len(payload["features"]) >= 20000:
            raise ValueError("Hit the API limit; split the window")

        # keep only updates inside this window -> same window, same content
        end_ms = int(data_interval_end.timestamp() * 1000)
        payload["features"] = [
            f for f in payload["features"] if f["properties"]["updated"] < end_ms
        ]

        blob = (
            f"bronze/earthquakes/date={data_interval_start:%Y-%m-%d}/"
            f"hour={data_interval_start:%H}.json"
        )
        WasbHook(wasb_conn_id="adls_quake").load_string(
            json.dumps(payload), container_name="lake", blob_name=blob, overwrite=True
        )
        return {"blob": blob, "count": len(payload["features"])}

    fetch_and_land()


quake_ingest()
