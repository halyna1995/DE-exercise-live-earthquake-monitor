# Notes

Your answers, design choices and test results go here. How to run the project goes in `README.md`.

## Step 3: the USGS API

(Answers are in `exploration/01_usgs_api.ipynb`.)

## Step 4: ingest DAG

- Why `CronDataIntervalTimetable("@hourly")` instead of `schedule="@hourly"`?

In Airflow 3, "@hourly" gives a window where start and end are the same. My filter would remove almost all events, so the files would be empty. The DAG would still be green, so I would not notice it. CronDataIntervalTimetable gives a real one-hour window.

## Step 5: silver

- PySpark or SQL, and why?
I chose SQL because I know it best, so I can explain and maintain it. I also ran the PySpark version for 29 December after the SQL version. It found nothing to add or update.
- How do you handle null magnitudes and non-earthquake events?
I keep events without a magnitude and events that are not earthquakes in silver, so no data is lost. The gold tables use only earthquakes.

## Step 7: orchestration

- What happens if one hourly ingest run fails permanently? How would you notice and fix it?
One file is missing, so the sensor finds only 23 of 24 files. It waits 4 hours and then fails, and the Databricks job does not start. I would notice it because both DAGs send an alert when a task fails. To fix it, I read the log, solve the problem and rerun the failed hour. Then I rerun quake_transform for that day.

## Step 8: tests

| Test                           | Result |
| ------------------------------ | ------ |
| A: rerun gives the same result | Passed. I cleared the run for 30 December. Before and after: n = 998, mag_sum = 2171.3, last_update = 2026-12-31 23:59:37 UTC. In my first try, Airflow skipped the Databricks job because it had already succeeded, so I set `durable=False` and repeated the test. |
| B: out-of-order processing     | Passed. I ran the Databricks job for 29 December after 30 and 31 December were already loaded. MERGE metrics: 0 rows updated, 0 rows inserted. MERGE only updates a row when the new version has a later `updated_at`, so old files cannot overwrite newer data. |
| C: backfill a week             |        |
| D: reconcile with the source   |        |

- A quake on 10 Nov with its last update on 19 Nov: which bronze file, and what does that mean for backfills?

## Design choices

## What I would change for production
