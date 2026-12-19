"""Alerts when a task fails for the last time (its retries are used up). Every DAG gets this through
build_default_args(): one ERROR log line, plus an optional webhook.

The webhook is the Airflow connection named by the Variable `databridge_alert_webhook_conn_id` (default
`databridge_alert_webhook`). Its host is the full URL (https://...), its password, if any, is sent as a Bearer token.
No connection, no webhook: the log line is always written. The alert never carries row data or secrets: DAG, task,
run, try number, batch ID and a short error text with long digit runs removed.

    AIRFLOW_CONN_DATABRIDGE_ALERT_WEBHOOK={"conn_type": "http", "host": "https://alerts.example/hook", "password": ""}
"""

from __future__ import annotations

import json
import logging
import re
from typing import Any, Callable

log = logging.getLogger("databridge.alerts")

ALERT_DEFAULTS: dict[str, Any] = {
    "databridge_alert_webhook_conn_id": "databridge_alert_webhook",
    "databridge_alert_timeout_seconds": 5,
}
_DIGITS = re.compile(r"\d{6,}")


def _get(key: str, default: Any) -> Any:
    try:
        from airflow.sdk import Variable

        return Variable.get(key, default=default)
    except Exception:  # noqa: BLE001
        return default


def alert_payload(context: dict) -> dict:
    ti = context.get("task_instance") or context.get("ti")
    run = context.get("dag_run")
    err = context.get("exception")
    conf = (getattr(run, "conf", None) or {}) if run else {}
    return {
        "event": "task_failed",
        "dag_id": getattr(ti, "dag_id", None),
        "task_id": getattr(ti, "task_id", None),
        "map_index": getattr(ti, "map_index", None),
        "run_id": getattr(run, "run_id", None) or getattr(ti, "run_id", None),
        "try_number": getattr(ti, "try_number", None),
        "batch_id": conf.get("batch_id"),
        "error": _DIGITS.sub("[redacted]", f"{type(err).__name__}: {err}" if err else "failed")[:300],
    }


def send_webhook(payload: dict, get: Callable[[str, Any], Any] = _get, post=None) -> bool:
    conn_id = str(get("databridge_alert_webhook_conn_id", ALERT_DEFAULTS["databridge_alert_webhook_conn_id"]))
    try:
        from airflow.sdk import BaseHook

        conn = BaseHook.get_connection(conn_id)
    except Exception:  # noqa: BLE001 - not configured: log only
        return False
    url = conn.host if (conn.host or "").startswith(("http://", "https://")) else f"{conn.schema or 'https'}://{conn.host}"
    headers = {"Content-Type": "application/json"}
    if conn.password:
        headers["Authorization"] = f"Bearer {conn.password}"
    timeout = float(get("databridge_alert_timeout_seconds", ALERT_DEFAULTS["databridge_alert_timeout_seconds"]))
    if post is None:
        import requests

        post = requests.post
    try:
        response = post(url, data=json.dumps(payload), headers=headers, timeout=timeout)
        return 200 <= response.status_code < 300
    except Exception as e:  # noqa: BLE001 - an alert must never fail the task's own failure handling
        log.warning("alert webhook failed: %s", type(e).__name__)
        return False


def task_failure_alert(context: dict) -> None:
    """on_failure_callback for tasks: called once, when the last try has failed."""
    payload = alert_payload(context)
    log.error("DATABRIDGE ALERT task failed for the last time: %s", json.dumps(payload))
    send_webhook(payload)
