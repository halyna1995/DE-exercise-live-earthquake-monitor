"""Alert functions that both DAGs use."""

import logging  # log messages to the Airflow UI

import requests  # send HTTP requests to Slack
from airflow.sdk import Variable  # settings saved in Airflow

logger = logging.getLogger(__name__)


def send_message(text: str) -> None:
    """Send a message to Slack, or write it to the log when there is no webhook."""
    url = Variable.get("alert_webhook_url", default=None)
    if not url:
        logger.warning("ALERT (no Slack webhook): %s", text)
        return

    # The webhook URL is a secret, and the normal error text of requests shows it.
    # So we raise our own error without the URL.
    try:
        ok = requests.post(url, json={"text": text}, timeout=30).ok
    except requests.RequestException:
        ok = False
    if not ok:
        raise RuntimeError("Could not send the message to Slack")


def alert_on_failure(context: dict) -> None:
    """Airflow calls this function when a task failed after all retries."""
    ti = context["task_instance"]
    send_message(
        f"Task failed: {ti.dag_id}.{ti.task_id}, run {ti.run_id}. "
        "Open the task log in Airflow to see the error."
    )
