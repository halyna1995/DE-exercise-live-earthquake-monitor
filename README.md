# Live Earthquake Monitor

This project collects earthquake data from the [USGS API](https://earthquake.usgs.gov/fdsnws/event/1/) every hour and turns it into clean tables for reports. It also sends an alert for earthquakes of magnitude 6 or more.

I built it as a data engineering exercise with Airflow, Azure and Databricks.

![Pipeline architecture](docs/architecture.png)

## How it works

| Layer | Where | What |
| --- | --- | --- |
| Bronze | Azure Data Lake | Raw JSON, one file per hour |
| Silver | Databricks table `silver_events` | One row per earthquake, always the newest version |
| Gold | Databricks tables `gold_daily_region` and `gold_significant` | Numbers per day and region, and all earthquakes of magnitude 5 or more |

Two Airflow DAGs run the pipeline:

- **`quake_ingest`** runs every hour. It saves one file in bronze and sends an alert for a big earthquake.
- **`quake_transform`** runs every day at 00:00 UTC. It waits for the 24 files of the day before, and then starts the Databricks job.

## What you need

- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli)
- An Azure subscription with a storage account (ADLS Gen2) and a Databricks workspace

## Setup

### 1. Azure

Follow Step 1 in [INSTRUCTIONS.md](INSTRUCTIONS.md). You need:

- a storage account with hierarchical namespace and a container named `lake`
- a Databricks workspace that can read the container (access connector and external location)
- a schema named `quake` in your Databricks catalog

### 2. Databricks

1. Change the names in the notebooks to your own: the catalog `dbw_quake_lab` and, in `silver_events.sql`, the storage account `stquakehalyna`.
2. Import these files from `notebooks/` into your Databricks workspace: `00_create_silver_table.sql`, `silver_events.sql` and `gold_tables.sql`.
3. Run `00_create_silver_table` once.
4. Create a job named `quake_transform`:
   - task `silver` runs the notebook `silver_events`
   - task `gold` runs the notebook `gold_tables` and depends on `silver`
   - job parameter `run_date`, for example `2026-12-25`
   - no schedule, because Airflow starts the job
5. Copy the Job ID to `JOB_ID` in `dags/quake_transform.py`.

`silver_events.py` is the same silver step in PySpark. I used it to compare the results. The job uses the SQL version.

### 3. Airflow connections

Copy the example file:

```bash
cp airflow_settings.yaml.example airflow_settings.yaml
```

Fill in your own values:

| Name | What to fill in |
| --- | --- |
| `adls_quake` | Connection string of the storage account |
| `databricks_default` | Workspace URL and access token |
| `alert_webhook_url` | Slack webhook URL. Leave it empty to write alerts to the log |

**Never commit `airflow_settings.yaml`.** It contains secrets and is in `.gitignore`.

## Run the project

Start Airflow:

```bash
astro dev start
```

Open the address that the command shows, and turn on both DAGs. The computer must stay on, because Airflow runs on it.

Load missing hours, for example for 30 December:

```bash
astro dev run backfill create --dag-id quake_ingest --from-date 2026-12-30T00:00:00 --to-date 2026-12-30T23:00:00 --max-active-runs 3
```

Then process the same day in Databricks:

```bash
astro dev run backfill create --dag-id quake_transform --from-date 2026-12-30 --to-date 2026-12-30 --max-active-runs 1
```

Run the test:

```bash
astro dev pytest
```

Stop Airflow:

```bash
astro dev stop
```

## Common problems

| Problem | What to do |
| --- | --- |
| `all_hours_landed` keeps waiting | The day has fewer than 24 files. Run a backfill of `quake_ingest` for that day |
| A task is `up_for_retry` | Wait. Airflow tries again after 5 minutes |
| A task failed | Read its log, fix the problem and click *Clear*. A rerun does not make duplicates |
| The backfill command fails with code 1 | Check if another backfill of the same DAG is still running |

## Project files

| Path | What it is |
| --- | --- |
| `dags/` | The two Airflow DAGs |
| `include/alerts.py` | Functions that send alerts |
| `notebooks/` | Databricks notebooks for silver and gold |
| `exploration/` | My first look at the USGS API |
| `tests/` | Checks that the DAGs import without errors |
| `NOTES.md` | My answers, test results and design choices |
| `INSTRUCTIONS.md` | The exercise |
| `solutions/` | Reference solutions from the exercise, not my code |

## Clean up

Delete the Azure resource group when you are done, because some resources cost money even when nothing runs. Also revoke the Databricks token.
