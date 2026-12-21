"""cct_send_retry: every few minutes, send again the deliveries that failed before they reached the destination.

The backend picks them (DELIVERY_FAILED after pre-send failures with the retries used up, or never attempted because
the send step ended), at most databridge_send_retry_max_rounds times each, and never a CONFIRMATION_PENDING delivery
or a configuration fault. They go through the same send_<type> tasks as cct_load, in the destination's pool, then each
affected batch is reconciled (a PARTIALLY_LOADED batch becomes RECONCILED once everything is loaded).

    queue -> parts_<type> -> send_<type>[part ...] (pool <type>) -> reconcile

Schedule: Airflow Variable databridge_send_retry_schedule (default every 5 minutes).
"""

from __future__ import annotations

import logging

import pendulum
from airflow.sdk import dag, task

from common.defaults import build_default_args, load_setting, ops_setting, schedule_setting
from common.load_tasks import send_tasks

log = logging.getLogger(__name__)


@dag(
    dag_id="cct_send_retry",
    description="Send again the deliveries that failed before they reached the destination.",
    schedule=schedule_setting("databridge_send_retry_schedule"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,  # a send DAG: a new installation sends nothing until a person unpauses it
    default_args=build_default_args(),
    tags=["databridge", "cct", "load", "operations"],
)
def cct_send_retry():
    @task
    def queue() -> dict:
        from databridge_tasks.backend_client import from_airflow
        from databridge_tasks.operations import queue_retries

        return queue_retries(from_airflow(), max_rounds=ops_setting("databridge_send_retry_max_rounds"),
                             limit=ops_setting("databridge_send_retry_limit"),
                             max_parts=load_setting("databridge_send_max_parts"))

    @task(trigger_rule="all_done")
    def reconcile(queued: dict) -> dict:
        from databridge_tasks.load import context_from_airflow
        from databridge_tasks.operations import reconcile_retried

        return reconcile_retried(context_from_airflow(), queued["deliveries"])

    queued = queue()
    sends = send_tasks(queued)
    end = reconcile(queued)
    for s in sends:
        s >> end


cct_send_retry()
