"""Daily DAG: wait for all hourly files, then start the Databricks job (silver, gold)."""

# --- Imports ---
import logging  # log messages to the Airflow UI
from datetime import timedelta  # a length of time

import pendulum  # dates with time zones
from airflow.providers.databricks.operators.databricks import (
    DatabricksRunNowOperator,  # start an existing Databricks job
)
from airflow.providers.microsoft.azure.hooks.wasb import (
    WasbHook,  # connect to Azure Storage
)
from airflow.sdk import dag, task  # turn functions into a DAG and tasks
from airflow.timetables.interval import (
    CronDataIntervalTimetable,  # schedule with real time windows
)
from include.alerts import alert_on_failure  # our own functions

# --- Constants ---
JOB_ID = 640959012036778
HOURS_PER_DAY = 24  # the ingest DAG writes one file per hour
logger = logging.getLogger(__name__)


# --- DAG settings ---
@dag(
    dag_id="quake_transform",  # name shown in the Airflow UI
    # run every day at 00:00 UTC; the run covers the day before
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,  # do not run all missed days automatically
    max_active_runs=1,  # only one day at a time
    # after an error, try 2 more times and wait 5 minutes between tries
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        # send a message when a task fails after all retries
        "on_failure_callback": alert_on_failure,
    },
    tags=["quake"],  # label to find the DAG in the UI
)
def quake_transform():
    """Start the Databricks job when all 24 bronze files of the day exist."""

    # a sensor is a task that waits: False = check again later, True = continue
    # check every 10 minutes and give up after 4 hours;
    # "reschedule" frees the worker between two checks
    @task.sensor(poke_interval=600, timeout=4 * 3600, mode="reschedule")
    def all_hours_landed(data_interval_start=None) -> bool:
        """Return True when the day has 24 hourly files."""
        prefix = f"bronze/earthquakes/date={data_interval_start:%Y-%m-%d}/"
        files = WasbHook(wasb_conn_id="adls_quake").get_blobs_list(
            "lake", prefix=prefix
        )
        logger.info("%s of %s files found in %s", len(files), HOURS_PER_DAY, prefix)
        return len(files) >= HOURS_PER_DAY

    # start the job and wait until it is finished
    run_job = DatabricksRunNowOperator(
        task_id="run_databricks_job",
        databricks_conn_id="databricks_default",  # URL and token come from Airflow
        job_id=JOB_ID,
        # Airflow replaces {{ ... }} with the day of this run, e.g. 2026-12-25
        job_parameters={"run_date": "{{ data_interval_start | ds }}"},
        # False: after "Clear" in Airflow, really start the job again;
        # the default (True) skips the job when it already succeeded for this run
        durable=False,
    )

    all_hours_landed() >> run_job  # first wait, then start the job


quake_transform()  # create the DAG so Airflow can find it
