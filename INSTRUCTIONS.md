# Live Earthquake Monitor: Data Engineering Exercise


## Goal and what you'll build

You'll build a pipeline that collects every earthquake worldwide from the free [USGS Earthquake API](https://earthquake.usgs.gov/fdsnws/event/1/docs.html), keeps an up-to-date table of them in Databricks, and alerts on any quake of magnitude 6+.

This is an interesting exercise given **USGS revises earthquakes after the first report.** Magnitude, location and status (`automatic` → `reviewed`) change after publication. Your pipeline must handle that.

**What are the tools?**

Since you mentioned you want to practice more Airflow / Azure / Databricks we will practice on those 3 things.

| Tool | Role in this project |
| --- | --- |
| Apache Airflow (local, Astro CLI) | Schedules and orchestrates everything: hourly ingest, daily transform, alerts, retries |
| Azure Data Lake Storage Gen2 | Stores the raw API responses (bronze layer) |
| Azure Databricks | Cleans, de-duplicates and upserts data into Delta tables (silver), builds reporting tables (gold) |

![Pipeline architecture](docs/architecture.png)

Airflow runs on your laptop and schedules everything; all data lives in Azure. Silver turns revisions into one row per quake.

**Skills you will practise**

- Incremental loading with a time window (only fetch what changed)
- Idempotency: a rerun gives the same end result
- Upserts with Delta Lake `MERGE`
- Medallion architecture (bronze → silver → gold), see also [here](https://hub.hackyourfuture.nl/Ingestion-DLT-medallion-39ea6d86f76744dabada5675f2ea90e7#74749ad724c14e9da190454321f25265) for an explanation
- Airflow templating, backfills, retries, connections and alerting
- Securing access between Azure services (managed identity, Unity Catalog)

## How to work

- **Commit as you go.** Once you have your repo (Step 2.1), commit and push at every checkpoint with a clear message, e.g. `Step 4: hourly ingest DAG`. Always run `git status` first: no `.env`, `airflow_settings.yaml` or `.venv` in the list.
- In Step 5 you can connect the same repo in Databricks (*Workspace → Create → Git folder*) to version your notebooks in `notebooks/`.
- **If you have any doubts or you are stuck, reach out to me.** Don't stay stuck for long, a quick question saves a lot of time.

## Before you start

Re-read the Airflow, Databricks and Azure chapters of the course!

Then sign up for the Azure free account with your own email adress and plan for the project to run longer than the 30-day credit.

**On your laptop (you likely already have all of these!)**

- Docker Desktop, with at least 4 GB of memory assigned to it (8 GB is better). The Astro CLI runs Airflow in containers.
- The [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli) (macOS: `brew install astro`; Windows: `winget install -e --id Astronomer.Astro`)
- VS Code (or another editor), Git, and a GitHub account

**Your Azure free account: what is free, and for how long**

| Period | What you get | What it means for this project |
| --- | --- | --- |
| Days 1–30 | $200 credit for most services, including Databricks | Nothing is charged to your card. When the credit runs out or day 30 passes, everything stops unless you upgrade. |
| Months 1–12 (after upgrading to pay-as-you-go) | Monthly free amounts of selected services, including some Blob storage, plus "always free" services | Storage stays (nearly) free. **Databricks is not a free service:** every cluster minute is billed. |
| After month 12 | Normal pay-as-you-go prices | A few GB of storage costs cents a month. |

1. Sign up at [azure.microsoft.com/free](https://azure.microsoft.com/en-us/pricing/purchase-options/azure-account). You need a phone number and a credit card for verification (a small temporary hold may appear).
2. Write down the date your 30 days end, and set a calendar reminder 5 days before.
3. Before that date, **upgrade to pay-as-you-go** (*Subscriptions* → your subscription → *Upgrade*). If you don't, the subscription is disabled: you can't run or create anything, and your data is eventually deleted.
4. Upgrading removes the free account's spending limit. After that, the alerts below only warn you; they **don't** stop anything.

**Billing alerts (do these on day one, before creating any resource)**

1. **Budget:** *Cost Management → Budgets → + Add*, scope = your subscription. Monthly amount: €20 (or whatever you are comfortable with, but this should be enough). Alerts: *Actual* at 50%, 80% and 100%, and *Forecasted* at 100%. Email: your own address.
2. **Anomaly alert:** *Cost Management → Cost alerts → + Add → Anomaly alert*, email to yourself. Catches sudden jumps, like a cluster that never shuts down.
3. **Weekly check (5 minutes):** *Cost Management → Cost analysis*, grouped by *Resource*. During the first 12 months, also look at the *Free services* page.
4. Make sure Azure emails don't land in your spam folder.

**Cost rules for the whole project**

1. Put **everything** in one resource group, so cleanup is a single delete.
2. Every Databricks cluster: single node, smallest VM that works, auto-terminate after 10 minutes.
3. Only Airflow (free, on your laptop) runs hourly. Databricks runs **once a day**, not every hour.
4. Pause your DAGs, and stop Airflow (`astro dev stop`), when you're not working on the project.
5. Try to reach Step 5 within the first 30 days, so your first Databricks runs are covered by the credit.
6. Taking a break of more than a week? Stop Airflow. Databricks only runs when Airflow triggers it, so only a few cents of storage remain.

Following these rules, the Databricks part should cost a few euros a month after the credit is gone. But check your alerts above! And please let me know if you are in doubt about this or confused, unfortunately Azure doesn't offer a very generous free tier (nor do any of the other clouds).

## Step 1: Azure setup

Create a resource group, a data lake, and a Databricks workspace that can read that lake through a managed identity (no keys inside Databricks).

**1.1 Resource group**

- Portal → *Resource groups* → *+ Create*. Name: `rg-quake-lab`. Region: *West Europe*. Use this region for everything below.

**1.2 Storage account (ADLS Gen2)**

1. *Storage accounts* → *+ Create*, in `rg-quake-lab`.
2. Name: e.g. `stquakelab`
3. Performance *Standard*, redundancy *LRS*.
4. Tab *Advanced*: tick **Enable hierarchical namespace**. This makes it ADLS Gen2.
5. *Review + create*.
6. Open the account → *Data storage → Containers* → *+ Container* named `lake`.

**1.3 Databricks workspace**

1. *Azure Databricks* → *+ Create*, in `rg-quake-lab`, name `dbw-quake-lab`.
2. Pricing tier: *Premium* (or *Trial* if you never used the 14-day trial; it waives Databricks fees but you still pay for VMs).
3. *Review + create*, then *Launch workspace*.

**1.4 Let Databricks read the lake (Unity Catalog)**

1. Portal → search *Access Connector for Azure Databricks* → *+ Create* in `rg-quake-lab`, name `ac-quake-lab`. Copy its **Resource ID** from the *Properties* page.
2. Storage account → *Access control (IAM)* → *Add role assignment* → **Storage Blob Data Contributor** → *Managed identity* → select `ac-quake-lab`.
3. In Databricks → *Catalog* → *External data* → *Credentials* → *Create credential*: type *Azure Managed Identity*, paste the Resource ID. Name: `cred_quake_lake`.
4. *External locations* → *Create location*: URL `abfss://lake@<storage-account>.dfs.core.windows.net/`, credential `cred_quake_lake`. Name: `loc_quake_lake`. Click **Test connection**.
5. In a SQL editor or notebook:

```sql
-- your workspace has a default catalog; check its name in Catalog Explorer
USE CATALOG <your_catalog>;
CREATE SCHEMA IF NOT EXISTS quake;
```

**1.5 Access for Airflow**

- Storage account → *Security + networking → Access keys* → copy the **connection string** (key1).
- Databricks → your user icon → *Settings → Developer → Access tokens* → *Generate new token* (lifetime 90 days; set a reminder to renew it). Copy it.
- Store both in a password manager. Never put them in Git.

**Checkpoint 1:** *Test connection* on the external location succeeds, and the schema `quake` is visible in Catalog Explorer.

## Step 2: Airflow on your laptop with the Astro CLI

Start from the starter repo. It contains the Astro project, the starter notebook, helper files and the reference solutions.

**2.1 Get the starter repo**

1. Open the starter repo on GitHub: `<starter-repo-url>`. Click *Use this template* → *Create a new repository*, in your own account, named `quake-pipeline`. Private or public is your choice; either way, no secrets.
2. Clone it:

```bash
git clone https://github.com/<your-username>/quake-pipeline.git
cd quake-pipeline
```

3. Share the repo link with me (if it's private, add me under *Settings → Collaborators*).

What's in it:

```
quake-pipeline/
  dags/                          # your Airflow DAGs (empty to start)
  exploration/01_usgs_api.ipynb  # starter notebook (Step 3)
  notebooks/                     # your Databricks notebooks; contains the silver table DDL
  solutions/                     # reference solutions for Steps 4–7
  tests/                         # astro dev pytest checks that every DAG imports
  include/                       # helper code your DAGs import, e.g. API calls (optional)
  plugins/                       # custom Airflow plugins (not needed here)
  Dockerfile                     # Astro Runtime 3.3 = Airflow 3.3
  requirements.txt               # Python packages: Azure and Databricks providers
  packages.txt                   # OS (apt) packages for the image; empty here
  airflow_settings.yaml.example  # template for your connections
  INSTRUCTIONS.md                # this guide
  NOTES.md                       # your answers, design choices, test results
  README.md                      # replace with how to run your project
```

**2.2 Connections and variables**

```bash
cp airflow_settings.yaml.example airflow_settings.yaml
```

Fill in the storage connection string and the Databricks token from Step 1.5. `airflow_settings.yaml` is in `.gitignore`, so it never ends up on GitHub.

The Astro CLI loads this file into your local Airflow on start. You can also create connections in the UI (*Admin → Connections*), but then they're lost after `astro dev kill`.

**2.3 Start Airflow**

```bash
astro dev start
```

The Airflow UI opens at http://localhost:8080. Commands you'll use often:

| Command | What it does |
| --- | --- |
| `astro dev restart` | Rebuild after changing `requirements.txt`, `Dockerfile` or `airflow_settings.yaml` |
| `astro dev logs -s` | Show scheduler logs |
| `astro dev run <airflow command>` | Run an Airflow CLI command, e.g. `astro dev run dags list` |
| `astro dev pytest` | Run the tests in `tests/` (by default: every DAG imports without errors) |
| `astro dev stop` | Stop Airflow, keep its state |

**Checkpoint 2:** the Airflow UI is running, both connections appear under *Admin → Connections*, and `astro dev pytest` passes. The project is on GitHub.

## Step 3: Explore the USGS API

Spend about 30 minutes in a starter notebook to get a feel for the data. This step is not the core of the project, so keep it short. The API needs no account or key ([docs](https://earthquake.usgs.gov/fdsnws/event/1/docs.html)).

**3.1 Set up** (once)

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install jupyterlab requests pandas
jupyter lab
```

**3.2 Starter notebook**: exploration/`01_usgs_api.ipynb`

The starter notebook is already in the repo. Open it and run it in VS Code.

**3.3 Answer in a markdown cell at the end of the notebook**

- [ ] What is the unique ID of an event, and why is it important for this pipeline?
- [ ] How long after an earthquake does its last update typically arrive?
- [ ] Why does querying only by `starttime`/`endtime` miss revisions, and how does `updatedafter` fix that?
- [ ] Without `starttime`, the API only searches the last 30 days. What does that mean for your ingest DAG?

**Checkpoint 3:** the notebook runs top to bottom, the questions are answered, and it is pushed to GitHub (`git add exploration ``NOTES.md`` && git commit -m "Step 3: explore USGS API" && git push`).

## Step 4: Bronze: hourly ingest DAG

Every hour, Airflow fetches all events **updated** in that hour and stores the raw JSON in the lake, one file per hour.

**Design rules**

- The time window comes from Airflow (`data_interval_start` / `data_interval_end`), never from "now", so reruns and backfills work.
- The file path is derived from the window, and the write uses `overwrite=True`. A rerun replaces the file instead of adding one.
- The API has no "updated before" filter, so the task itself drops events updated after the window end.

Create `dags/quake_ingest.py`. Try to write it yourself first, using the design rules above and the spec below. A reference solution (`quake_ingest.py`) is in solutions/dags/ in the starter repo. If you use it, make sure you understand the code and otherwise rewrite it in a way that makes sense to you.

**What the DAG must do**

- DAG id `quake_ingest`, runs every hour with a real one-hour data interval (see the hint below), `start_date` 1 Nov 2026 UTC, `catchup=False`, 3 retries 5 minutes apart.
- One task, `fetch_and_land`, that:
  1. Calls the API with `format=geojson`, `updatedafter` = window start, `starttime` = window start minus 30 days, `limit=20000`.
  2. Fails if exactly 20,000 events come back (you hit the API limit).
  3. Keeps only events whose `properties.updated` is before the window end (milliseconds).
  4. Writes the JSON to container `lake` at `bronze/earthquakes/date=YYYY-MM-DD/hour=HH.json` (from the window start), overwriting any existing file.
  5. Returns the file path and the number of events. Step 7 builds on this return value.

**Hints**

- A task receives its window as parameters: `def fetch_and_land(data_interval_start=None, data_interval_end=None)`.
- Writing to the lake: `WasbHook(wasb_conn_id="adls_quake").load_string(text, container_name="lake", blob_name=path, overwrite=True)`.
- Schedule: `schedule=CronDataIntervalTimetable("@hourly", timezone="UTC")`, imported from `airflow.timetables.interval`.

**Question for NOTES.md:** why does this DAG use `CronDataIntervalTimetable("@hourly")` instead of `schedule="@hourly"`? What would go wrong in Airflow 3 with the plain string, and why wouldn't you notice straight away? Hint: compare `data_interval_start` and `data_interval_end` of a run in the UI.

**Run it**

1. Save the file. Within a minute, `quake_ingest` appears in the UI.
2. Unpause it. With `catchup=False`, Airflow runs the most recent full hour straight away.
3. Open the task log and check the returned `count`.
4. In the portal, open container `lake` and find `bronze/earthquakes/date=…/hour=….json`.

Please add a task that logs a warning when an hour has 0 events. That almost never happens, so it usually means something broke.

**Checkpoint 4:** at least 3 hourly files exist in the lake. Clearing and rerunning one run (*Clear task*) still leaves exactly one file for that hour.

## Step 5: Silver: one correct row per earthquake

A Databricks notebook reads one day of bronze files, flattens the JSON, and `MERGE`s it into a Delta table, so each earthquake appears once, in its latest version.

**5.1 Create the table** (run once: notebooks/00_create_silver_table.sql)

```sql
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
```

Run it in the SQL editor or a SQL notebook. In a Python notebook, start the cell with `%sql`.

**5.2 Notebook `silver_events`: PySpark or SQL, your choice**

Write it yourself, in the language you prefer. Reference solutions for both are in solutions/notebooks/: `silver_events_pyspark.py` and `silver_events_sql.sql`. Import them with *Workspace → Import*, or copy them to `notebooks/` of your repo. Mixing languages is fine too, e.g. PySpark for silver and SQL for gold. Explain your choice in NOTES.md.

What the notebook must do:

1. Take a parameter `run_date` (e.g. `2026-11-20`), passed in by the job and later by Airflow.
2. Read all JSON files in `bronze/earthquakes/date=<run_date>/`.
3. Flatten them into one row per earthquake, with the columns of the table above. Convert `time` and `updated` from milliseconds to timestamps. Take latitude, longitude and depth from `geometry.coordinates` (order: lon, lat, depth).
4. Keep only the newest version of each `event_id` within this batch.
5. `MERGE` into `silver_events`: insert new events, and update existing ones **only if** the incoming version is newer.

| Building block | PySpark | SQL |
| --- | --- | --- |
| Read the parameter | `dbutils.widgets.get("run_date")` | `:run_date` |
| Read the files | `spark.read.option("multiLine", "true").json(path)` | `read_files(path, format => 'json', multiLine => true)` |
| One row per event | `F.explode("features")` | `explode(features)` |
| Milliseconds → timestamp | `F.expr("timestamp_millis(...)")` | `timestamp_millis(...)` |
| Newest version per ID | `Window` + `F.row_number()` | `QUALIFY ROW_NUMBER() OVER (...) = 1` |
| Upsert | `spark.sql("MERGE INTO ...")` | `MERGE INTO ... USING (...)` |

Why `s.updated_at > t.updated_at`? If you reprocess an old day, older versions must **never** overwrite newer ones. That one condition makes the notebook safe to rerun in any order.

**5.3 Make it a Databricks job**

1. *Workflows → Jobs → Create job*, name `quake_transform`.
2. Task `silver`: type *Notebook*, path to `silver_events`.
3. Compute: a new **job cluster**, *Single node*, smallest available VM (e.g. 4 cores). Serverless jobs compute is fine too, if available.
4. *Job parameters*: add `run_date` with a default like `2026-11-20`.
5. Note the **Job ID** from the job's page. Airflow needs it in Step 7.

**To-do**

- [ ] Some events have `magnitude` null or `event_type` other than `earthquake` (e.g. `quarry blast`). Decide what to do and document why.
- [ ] Add a simple data-quality check that fails the notebook if any `event_id` is null or `latitude` is outside −90..90.

**Checkpoint 5:** run the job manually for one day. Run it **again** for the same day. The row count in `silver_events` must be the same after both runs.

## Step 6: Gold: tables people can use

Build two reporting tables from silver. At this size (tens of thousands of rows), a full rebuild each run is simplest and idempotent by design.

**6.1 Notebook `gold_tables`: PySpark or SQL, your choice**

Again, write it yourself in the language you prefer. Reference solutions in solutions/notebooks/: `gold_tables_sql.sql` and `gold_tables_pyspark.py`.

Build two tables from `silver_events`, using only rows with `event_type = 'earthquake'`:

- `gold_daily_region`: per event date and region, the number of quakes, the number with magnitude 4 or more, the maximum magnitude, and the average depth (1 decimal). Region = the text after the last comma in `place` ("12 km SSW of Volcano, Hawaii" → "Hawaii"), or "Unknown" if there is none.
- `gold_significant`: all quakes of magnitude 5 or more, newest first, with `event_id`, `event_time`, `magnitude`, `place`, `depth_km`, `status`, `tsunami` and `url`.

Rebuild both tables completely on every run: `CREATE OR REPLACE TABLE ... AS SELECT` in SQL, or `.write.mode("overwrite").saveAsTable(...)` in PySpark.

**6.2 Add it to the job**

- In job `quake_transform`, add task `gold` (notebook `gold_tables`) that **depends on** `silver`. Use the same job cluster.

**To-do**

- [ ] Look at the regions you get. You'll find messy values (`CA` vs `California`, ocean ridges without a comma). Clean up the 5 most common problems with a mapping table.
- [ ] Build one small dashboard in Databricks (*Dashboards → Create*): quakes per day, and a map of `gold_significant`.

**Checkpoint 6:** the job runs `silver` → `gold` in order, and `gold_daily_region` has rows for every day you loaded.

## Step 7: Orchestrate end-to-end and add alerts

Add two things: a daily DAG that triggers the Databricks job once all 24 hourly files exist, and an alert in the ingest DAG for quakes of magnitude 6 or more.

**7.1 Daily transform DAG**: `dags/quake_transform.py`

Write this DAG yourself first. A reference solution (`quake_transform.py`) is in solutions/dags/.

What the DAG must do:

- DAG id `quake_transform`, runs once a day at 00:00 UTC with a real one-day data interval (same timetable trick as in Step 4), `catchup=False`, at most 1 active run.
- Task 1, a **sensor**: wait until all 24 hourly files of the day exist in `bronze/earthquakes/date=YYYY-MM-DD/`. Check every 10 minutes, give up after 4 hours.
- Task 2: trigger your Databricks job from Step 5.3, passing the day as job parameter `run_date`.
- Task 2 runs only after task 1 succeeds.

**Hints**

- Schedule: `CronDataIntervalTimetable("0 0 * * *", timezone="UTC")`. The run at midnight covers the day before.
- Sensor: decorate a function that returns `True`/`False` with `@task.sensor(poke_interval=600, timeout=4 * 3600, mode="reschedule")`. `mode="reschedule"` frees the worker slot between checks, so a waiting sensor costs nothing.
- Listing files: `WasbHook(wasb_conn_id="adls_quake").get_blobs_list("lake", prefix=...)`.
- Triggering the job: `DatabricksRunNowOperator(task_id=..., databricks_conn_id="databricks_default", job_id=<your job ID>, job_parameters={"run_date": "{{ data_interval_start | ds }}"})`. The `{{ ... }}` part is a Jinja template that Airflow fills in for each run.

**Question for NOTES.md:** what happens if one hourly ingest run fails permanently? How would you notice, and how would you fix it?

**7.2 Alert on big quakes**: changes to `quake_ingest.py`

Extend your ingest DAG yourself first. A reference solution (`quake_ingest_with_alerts.py`, the Step 4 DAG with the alert added) is in solutions/dags/.

What to add:

1. `fetch_and_land` also returns the quakes of magnitude 6 or more in this window (ID, magnitude, place, URL).
2. A task that **skips** everything after it when that list is empty.
3. A `notify` task that sends one message listing those quakes to a Slack webhook, or prints it to the log when no webhook is configured.

**Hints**

- Skipping: a function decorated with `@task.short_circuit` that returns `False` skips all downstream tasks.
- Return values move between tasks automatically (XCom): `result = fetch_and_land()`, then `any_big(result) >> notify(result)`.
- Reading the webhook URL: `Variable.get("alert_webhook_url", default=None)`, with `from airflow.sdk import Variable`.
- Sending to Slack: `requests.post(url, json={"text": msg}, timeout=30)`.
- Slack webhook setup: [api.slack.com/apps](https://api.slack.com/apps) → *Create New App* → *From scratch* → *Incoming Webhooks* → turn on → *Add New Webhook to Workspace* → pick a channel → copy the URL into `alert_webhook_url` in `airflow_settings.yaml`. A free Slack workspace of your own works fine.

**To-do**

- [ ] The alert fires **again** every time USGS revises the same quake. Fix it so each event ID alerts only once. Hint: remember which IDs you already alerted on.
- [ ] Add an `on_failure_callback` to both DAGs that sends a message when a task fails after all retries.

**Checkpoint 7:** both DAGs run unattended for 24 hours. `quake_transform` waits, then triggers the Databricks job, which succeeds. To test the alert without waiting for a real M6, temporarily lower the threshold to 4.

## Step 8: idempotency, backfill, reconciliation

A pipeline is only done when you can show it gives correct results after reruns, backfills and out-of-order processing. Record the results of each test in NOTES.md.

The test queries below are SQL, whichever language you chose for your notebooks. Run them in the SQL editor, or in a Python notebook cell starting with `%sql`.

**Test A: Rerun gives the same result**

1. Note a fingerprint of silver:

```sql
SELECT COUNT(*) AS n, ROUND(SUM(magnitude), 2) AS mag_sum, MAX(updated_at) AS last_update
FROM <your_catalog>.quake.silver_events;
```

2. In Airflow, *Clear* one day of `quake_transform` (and optionally its 24 ingest runs). Let them run again.
3. Run the fingerprint query again. `n` must be identical. The other values may only change if USGS published newer updates in the meantime.

**Test B: Out-of-order processing**

1. Trigger the Databricks job manually with `run_date` = an **older** day you already processed.
2. Run `DESCRIBE HISTORY <your_catalog>.quake.silver_events;` and look at the last `MERGE`'s `operationMetrics`: `numTargetRowsUpdated` should be 0. Explain why.

**Test C: Backfill a week**

```bash
astro dev run backfill create --dag-id quake_ingest \
  --from-date 2026-11-10 --to-date 2026-11-17
```

(Airflow 3 also has *Backfill* in the UI under the DAG's *Trigger* button. Airflow 2 uses `airflow dags backfill`.) Then backfill `quake_transform` for the same dates.

Question for NOTES.md: an earthquake on 10 Nov whose **last** update was on 19 Nov shows up in which bronze file? What does that mean for how far a backfill must run?

**Test D: Reconcile with the source**

Compare your daily counts with the USGS `count` endpoint:

```sql
SELECT DATE(event_time) AS d, COUNT(*) AS my_count
FROM <your_catalog>.quake.silver_events
GROUP BY 1 ORDER BY 1 DESC;
```

```
https://earthquake.usgs.gov/fdsnws/event/1/count?starttime=2026-11-15&endtime=2026-11-16
```

Differences of a few events are normal: events that were deleted, or updated after your last run. Investigate any day that is off by more than 1%.

**Checkpoint 8:** all four tests are documented in NOTES.md with their actual numbers.

## Definition of done, stretch goals and cleanup

**Definition of done**

- [ ] Two DAGs (`quake_ingest`, `quake_transform`) run unattended for 3 days without manual fixes
- [ ] Bronze has exactly one file per hour; silver has exactly one row per `event_id`
- [ ] Tests A–D documented in NOTES.md with real numbers
- [ ] Alerts fire once per big quake, not once per revision
- [ ] All code in your own GitHub repo, with at least one commit per step; no secrets in Git (`.env`, airflow_settings.yaml, tokens and keys stay out of the repo)
- [ ] README.md explains how to run the project: prerequisites, setup, connections, starting Airflow and the Databricks job. Answers, design choices and what you'd change for production go in NOTES.md
- [ ] A 10-minute demo: show the DAGs, the lake, the tables and one alert

**Cleanup**

1. Pause both DAGs, then `astro dev stop`.
2. In Azure, delete resource group `rg-quake-lab`. This removes everything in it, including the Databricks managed resource group.
3. Revoke the Databricks access token.
4. A day later, check *Cost Management* to confirm nothing is still running.

