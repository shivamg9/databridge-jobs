"""cct_trigger_reconciler: every few minutes, ask databridge-be to start cct_load for approved batches whose trigger
never got through (Airflow was down at approval time, or the backend stopped between the approval and the trigger).

The backend decides which batches are due and starts each with run_id cct_load__<batch_id>, so a batch is never
loaded twice however often this runs. Schedule: Airflow Variable databridge_trigger_reconciler_schedule
(default every 5 minutes).
"""

from __future__ import annotations

import logging

import pendulum
from airflow.sdk import dag, task

from common.defaults import build_default_args, schedule_setting

log = logging.getLogger(__name__)


@dag(
    dag_id="cct_trigger_reconciler",
    description="Start cct_load again for approved batches whose trigger did not reach Airflow.",
    schedule=schedule_setting("databridge_trigger_reconciler_schedule"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,  # a send DAG: a new installation sends nothing until a person unpauses it
    default_args=build_default_args(retries=0),  # the next scheduled run is the retry
    tags=["databridge", "cct", "load"],
)
def cct_trigger_reconciler():
    @task
    def reconcile() -> dict:
        from databridge_tasks.backend_client import from_airflow

        out = from_airflow().reconcile_load_triggers()
        log.info("checked %s approved batches: %s started, %s still failing",
                 out["checked"], len(out["started"]), len(out["failed"]))
        return out

    reconcile()


cct_trigger_reconciler()
