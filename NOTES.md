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
| C: backfill a week             | Passed. I loaded 10-17 November: 192 hourly runs and 8 daily runs, all successful, 24 files per day. Silver has 213, 198, 238, 197, 136, 178, 190 and 135 events for these days. Before the backfill I added `endtime` to the API request, because an old hour returned more than 20,000 events. During the backfill my computer restarted, and the Airflow retries finished the work. |
| D: reconcile with the source   | Explained. For 10-17 November silver has 1485 events and USGS has 2552. The other 1067 events were updated after 17 November, so they are in later files that I did not load. 1485 + 1067 = 2552, and each day also matches exactly.        |

- A quake on 10 Nov with its last update on 19 Nov: which bronze file, and what does that mean for backfills?
It is in the file for the hour of its last update, in date=2026-11-19. So a backfill of 10-17 November does not find it. To get all events of an old day, the backfill must run from that day until today.

## Design choices

- **One file per hour in bronze.** The file name comes from the hour, not from the time of the run. A rerun replaces the same file, so there are no duplicates.
- **Raw data stays in bronze.** If I find a mistake in my SQL, I can build silver again without calling the API.
- **MERGE in silver.** USGS often updates an earthquake. MERGE on `event_id` keeps one row per earthquake and only accepts a newer `updated_at`.
- **Gold is rebuilt on every run.** The tables are small, so a full rebuild is simple and safe.
- **A mapping table for regions.** It changes names like `CA` to `California`. I can add a new name without changing the main query.
- **The daily DAG waits for 24 files.** Databricks starts only when the day is complete.
- **Alerts remember the IDs.** I save the IDs in an Airflow Variable, so each big earthquake gives one alert.
- **No storage keys in Databricks.** Databricks reads the lake with a managed identity. Airflow uses connections, and the file with the secrets is not in Git.

## What I would change for production

- **Run Airflow in the cloud.** Now it runs on my laptop. When the laptop sleeps, hours are missing and I need a backfill.
- **Keep secrets in Azure Key ** and use an identity with only the rights it needs, not a storage key and a personal token.
- **Load late updates for old days.** A backfill must run until today to get all updates (see test D).
- **Handle deleted earthquakes.** USGS sometimes deletes an event, but my silver table keeps it.
- **Send alerts to a team channel.** Now they go to the Airflow log when there is no Slack webhook.
- **Add more tests and CI.** Now there is only one automatic test, which checks that the DAGs import.
- **Separate test and production.** I would use two environments and create the Azure resources with code, for example Terraform.
- **Watch the costs.** In my project the NAT gateway costs money every hour, also when nothing runs.
