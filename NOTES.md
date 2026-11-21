# Notes

Your answers, design choices and test results go here. How to run the project goes in `README.md`.

## Step 3: the USGS API

(Answers are in `exploration/01_usgs_api.ipynb`.)

## Step 4: ingest DAG

- Why `CronDataIntervalTimetable("@hourly")` instead of `schedule="@hourly"`?

## Step 5: silver

- PySpark or SQL, and why?
- How do you handle null magnitudes and non-earthquake events?

## Step 7: orchestration

- What happens if one hourly ingest run fails permanently? How would you notice and fix it?

## Step 8: tests

| Test | Result |
| --- | --- |
| A: rerun gives the same result | |
| B: out-of-order processing | |
| C: backfill a week | |
| D: reconcile with the source | |

- A quake on 10 Nov with its last update on 19 Nov: which bronze file, and what does that mean for backfills?

## Design choices

## What I would change for production
