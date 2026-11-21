# Reference solutions

Try writing your own version first. Use these to compare, or when you get stuck.

| File | Step |
| --- | --- |
| `dags/quake_ingest.py` | 4: hourly ingest DAG |
| `dags/quake_transform.py` | 7.1: daily transform DAG |
| `dags/quake_ingest_with_alerts.py` | 7.2: ingest DAG with alert (replaces `quake_ingest.py`) |
| `notebooks/silver_events_pyspark.py` / `silver_events_sql.sql` | 5.2: silver, PySpark or SQL |
| `notebooks/gold_tables_pyspark.py` / `gold_tables_sql.sql` | 6.1: gold, PySpark or SQL |

Notes:

- Airflow only loads DAGs from `dags/`. To use a reference DAG, copy it there.
- `quake_ingest.py` and `quake_ingest_with_alerts.py` use the same DAG id. Keep only one of them in `dags/`.
- The notebooks are in Databricks source format: import them with *Workspace > Import*.
- Replace the placeholders (`<your_catalog>`, `<storage-account>`, `JOB_ID`) with your own values.
