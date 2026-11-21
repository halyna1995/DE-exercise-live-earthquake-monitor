"""Reference solution for Step 7.1: daily DAG that triggers the Databricks job.

Try writing your own version first. Use this file to compare, or if you get stuck.
"""
import pendulum
from airflow.sdk import dag, task
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.microsoft.azure.hooks.wasb import WasbHook
from airflow.timetables.interval import CronDataIntervalTimetable

JOB_ID = 123456789  # your quake_transform job ID from Step 5.3


@dag(
    dag_id="quake_transform",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),  # runs after each day
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["quake"],
)
def quake_transform():

    # wait until the ingest DAG has written all 24 files of the day
    @task.sensor(poke_interval=600, timeout=4 * 3600, mode="reschedule")
    def all_hours_landed(data_interval_start=None) -> bool:
        prefix = f"bronze/earthquakes/date={data_interval_start:%Y-%m-%d}/"
        blobs = WasbHook(wasb_conn_id="adls_quake").get_blobs_list("lake", prefix=prefix)
        print(f"{len(blobs)}/24 files found")
        return len(blobs) >= 24

    run_job = DatabricksRunNowOperator(
        task_id="run_databricks_job",
        databricks_conn_id="databricks_default",
        job_id=JOB_ID,
        job_parameters={"run_date": "{{ data_interval_start | ds }}"},
    )

    all_hours_landed() >> run_job


quake_transform()
