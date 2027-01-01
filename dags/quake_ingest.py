"""Hourly ingest of USGS earthquake updates into Azure Data Lake (bronze layer)."""

# --- Imports ---
import json  # turn Python data into JSON text
import logging  # log messages to the Airflow UI
from datetime import timedelta  # a length of time

import pendulum  # dates with time zones
import requests  # send HTTP requests to the API
from airflow.providers.microsoft.azure.hooks.wasb import (
    WasbHook,  # connect to Azure Storage
)
from airflow.sdk import Variable, dag, task  # settings, DAG and tasks
from airflow.timetables.interval import (
    CronDataIntervalTimetable,  # schedule with real time windows
)
from include.alerts import alert_on_failure, send_message  # our own functions

# --- Constants ---
USGS_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"  # API address
FMT = "%Y-%m-%dT%H:%M:%S"  # date format for the API; USGS assumes UTC
ALERT_MAGNITUDE = 6  # send an alert for this magnitude or more
logger = logging.getLogger(__name__)


# --- DAG settings ---
@dag(
    dag_id="quake_ingest",  # name shown in the Airflow UI
    # run every hour with a real one-hour window
    # (in Airflow 3, a plain "@hourly" gives a window of zero length)
    schedule=CronDataIntervalTimetable("@hourly", timezone="UTC"),
    start_date=pendulum.datetime(
        2026, 11, 1, tz="UTC"
    ),  # first date the schedule can use
    catchup=False,  # do not run all missed hours automatically
    max_active_runs=3,  # at most 3 runs at the same time
    # after an error, try 3 more times and wait 5 minutes between tries
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
        # send a message when a task fails after all retries
        "on_failure_callback": alert_on_failure,
    },
    tags=["quake"],  # label to find the DAG in the UI
)
def quake_ingest():  # everything inside belongs to this DAG
    """Fetch the events updated in one hour and save them as one JSON file."""

    @task  # make this function an Airflow task
    # Airflow fills in the start and end of the hour; the task returns a dict
    def fetch_and_land(data_interval_start=None, data_interval_end=None) -> dict:

        # --- 1. Get the data from the API ---
        params = {
            "format": "geojson",  # response format
            # events updated after the window start
            "updatedafter": data_interval_start.strftime(FMT),
            # earthquakes from 30 days before the window start;
            # without this, the API counts 30 days back from now
            "starttime": data_interval_start.subtract(days=30).strftime(FMT),
            # no earthquakes after the window end; without this, a backfill of
            # an old hour also downloads all newer events and hits the limit
            "endtime": data_interval_end.strftime(FMT),
            "orderby": "time-asc",  # oldest events first
            "limit": 20000,  # maximum number of events the API returns
        }
        # send the request, wait max 60 seconds
        resp = requests.get(USGS_URL, params=params, timeout=60)
        resp.raise_for_status()  # stop with an error if the API failed (e.g. 404 or 500)
        payload = resp.json()  # turn the JSON response into a Python dict

        # --- 2. Check and filter the data ---
        # if we reach the limit, some events may be missing, so fail
        if len(payload["features"]) >= 20000:
            raise ValueError("Hit the API limit; split the window")

        # window end in milliseconds, because USGS stores time in milliseconds
        end_ms = int(data_interval_end.timestamp() * 1000)
        # keep only events updated before the window end;
        # the API has no "updated before" filter
        payload["features"] = [
            f for f in payload["features"] if f["properties"]["updated"] < end_ms
        ]

        # --- 3. Save the data in Azure ---
        # file path from the window start, e.g.
        # bronze/earthquakes/date=2026-12-25/hour=10.json
        blob = (
            f"bronze/earthquakes/date={data_interval_start:%Y-%m-%d}/"
            f"hour={data_interval_start:%H}.json"
        )
        # the Azure key comes from the Airflow connection, not from the code;
        # overwrite=True: a rerun replaces the file, so there are no duplicates
        WasbHook(wasb_conn_id="adls_quake").load_string(
            json.dumps(payload), container_name="lake", blob_name=blob, overwrite=True
        )

        # --- 4. Find the big earthquakes ---
        # "or 0": some events have no magnitude (None)
        big = [
            {
                "id": f["id"],
                "mag": f["properties"]["mag"],
                "place": f["properties"]["place"],
                "url": f["properties"]["url"],
            }
            for f in payload["features"]
            if (f["properties"]["mag"] or 0) >= ALERT_MAGNITUDE
        ]

        # Airflow saves this result (XCom), so other tasks can use it
        return {"blob": blob, "count": len(payload["features"]), "big": big}

    @task
    def warn_if_empty(result: dict) -> None:
        """Log a warning when an hour has no events."""
        if result["count"] == 0:
            logger.warning("No events in %s. Is something broken?", result["blob"])

    # short_circuit: when this returns False, Airflow skips the next task (notify)
    @task.short_circuit
    def any_big(result: dict) -> bool:
        """Return True when there is at least one big earthquake."""
        return len(result["big"]) > 0

    # only one notify task at a time, so two runs cannot change the ID list together
    @task(max_active_tis_per_dag=1)
    def notify(result: dict) -> None:
        """Send one message with the big earthquakes that are new for us."""
        # USGS often updates the same earthquake, so we remember the IDs we sent
        sent_ids = Variable.get("alerted_quake_ids", default=[], deserialize_json=True)
        new = [q for q in result["big"] if q["id"] not in sent_ids]
        if not new:
            logger.info("We already sent an alert for these earthquakes")
            return

        lines = [f"M{q['mag']} - {q['place']} - {q['url']}" for q in new]
        send_message("Big earthquake(s):\n" + "\n".join(lines))

        # save the IDs after sending: if sending fails, the retry sends it again
        Variable.set(
            "alerted_quake_ids",
            sent_ids + [q["id"] for q in new],
            serialize_json=True,
        )

    # --- Order of the tasks ---
    result = fetch_and_land()
    warn_if_empty(result)
    any_big(result) >> notify(result)


quake_ingest()  # create the DAG so Airflow can find it
