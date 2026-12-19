"""Pieces shared by cct_load and cct_retry: the batch ID from conf, job-run reporting and one send task per connector.

One send task per connector type (connectors.available()), each in the Airflow pool named after its type, so the
pool caps parallel sends to that destination. Only the task for the batch's destination type gets any work; the
others expand over an empty list and are skipped. A new destination type is a new connector package: its send task
and pool appear without a DAG change (create the pool in airflow-init, <TYPE>_POOL_SLOTS).
"""

from __future__ import annotations

import logging

from airflow.exceptions import AirflowFailException
from airflow.sdk import get_current_context, task

from common.defaults import queue_setting

log = logging.getLogger(__name__)


def connector_types() -> list[str]:
    import connectors

    return connectors.available()


def batch_id(dag_id: str) -> str:
    ctx = get_current_context()
    value = (ctx["dag_run"].conf or {}).get("batch_id") or ctx["params"].get("batch_id")
    if not value:
        raise AirflowFailException(f"{dag_id} needs conf {{batch_id}}.")
    return str(value)


def job_run(state: str, **fields) -> None:
    """Keeps the backend's job_run row in step. Best effort: never fails a task."""
    try:
        from databridge_tasks.backend_client import from_airflow

        from_airflow().update_job_run(get_current_context()["dag_run"].run_id, state=state, **fields)
    except Exception as e:  # noqa: BLE001
        log.warning("could not update job run: %s", type(e).__name__)


def on_failure(context) -> None:
    try:
        from databridge_tasks.backend_client import from_airflow

        ti, err = context.get("task_instance"), context.get("exception")
        from_airflow().update_job_run(context["dag_run"].run_id, state="FAILED",
                                      last_error=f"{getattr(ti, 'task_id', '?')}: {err if err else 'failed'}"[:500])
    except Exception as e:  # noqa: BLE001
        log.warning("could not report the failure: %s", type(e).__name__)


def parts_task(connector_type: str):
    """parts_<type>: the delivery parts for this connector type (empty unless it is the batch's type)."""

    @task(task_id=f"parts_{connector_type}")
    def parts(routed: dict) -> list:
        if "parts_by_type" in routed:  # cct_send_retry: deliveries of several destinations
            return routed["parts_by_type"].get(connector_type, [])
        return routed["parts"] if routed["connector_type"] == connector_type else []

    return parts


def send_tasks(routed) -> list:
    """For each connector type: parts_<type> -> send_<type>[part ...]. Returns the send tasks."""
    return [send_task(t).expand(part=parts_task(t)(routed)) for t in connector_types()]


def send_task(connector_type: str):
    """send_<type>: one mapped instance per part (a list of delivery IDs), in pool <type>."""

    @task(task_id=f"send_{connector_type}", pool=connector_type, queue=queue_setting("databridge_send_queue"))
    def send(part: list[str]) -> dict:
        from databridge_tasks.load import LoadRefused, context_from_airflow, send_part

        try:
            ctx = get_current_context()
            # cct_load / cct_retry carry the batch in conf; cct_send_retry sends deliveries of several batches.
            bid = (ctx["dag_run"].conf or {}).get("batch_id") or (ctx.get("params") or {}).get("batch_id") or None
            from common.defaults import with_peak_memory

            return with_peak_memory(send_part(context_from_airflow(), bid, part))
        except LoadRefused as e:
            raise AirflowFailException(str(e)) from None

    return send
