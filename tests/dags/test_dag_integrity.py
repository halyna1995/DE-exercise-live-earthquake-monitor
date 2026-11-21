"""Checks that every DAG in dags/ imports without errors. Run with: astro dev pytest"""
import os

try:  # Airflow 3.1+
    from airflow.dag_processing.dagbag import DagBag
except ImportError:  # older versions
    from airflow.models import DagBag

DAGS_FOLDER = os.path.join(os.path.dirname(__file__), "..", "..", "dags")


def test_no_import_errors():
    dag_bag = DagBag(dag_folder=DAGS_FOLDER, include_examples=False)
    assert not dag_bag.import_errors, dag_bag.import_errors
