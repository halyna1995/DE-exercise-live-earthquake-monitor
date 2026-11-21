# Live Earthquake Monitor: starter repo

Starter project for the data engineering exercise with Airflow (Astro CLI), Azure and Databricks.

**Start here: [INSTRUCTIONS.md](INSTRUCTIONS.md).**

## Getting started

1. Click *Use this template* > *Create a new repository* to make your own copy in your GitHub account.
2. Clone your copy and follow [INSTRUCTIONS.md](INSTRUCTIONS.md) from the top.

## What's in here

| Path | What it is |
| --- | --- |
| `INSTRUCTIONS.md` | The step-by-step exercise |
| `NOTES.md` | Template for your answers, design choices and test results |
| `dags/` | Your Airflow DAGs (empty to start) |
| `exploration/01_usgs_api.ipynb` | Starter notebook for Step 3 |
| `notebooks/` | Your Databricks notebooks; contains the silver table DDL |
| `solutions/` | Reference solutions. Try it yourself first. |
| `tests/` | `astro dev pytest` checks that every DAG imports |
| `include/` | Helper code your DAGs import, e.g. API calls (optional, empty to start) |
| `plugins/` | Custom Airflow plugins (not needed for this exercise) |
| `airflow_settings.yaml.example` | Template for your local connections. Copy to `airflow_settings.yaml` (never commit it) |
| `Dockerfile` | Astro Runtime 3.3 (Airflow 3.3) |
| `requirements.txt` | Python packages: the Azure and Databricks providers |
| `packages.txt` | OS (apt) packages for the image; empty, not needed here |

> When you're done, replace this README with instructions on how to run **your** project (see the definition of done in `INSTRUCTIONS.md`).
