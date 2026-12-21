"""cct_load: send an approved batch to its destination and reconcile it.

Started only by databridge-be, after approval, through the Airflow REST API with conf={"batch_id": ...} and run_id
cct_load__<batch_id>; Airflow refuses a second run with the same ID, so a repeated trigger never loads a batch twice.
This DAG never decides whether a batch may be sent. See databridge_tasks/load.py for each step.

    verify -> pack -> parts_<type> -> send_<type>[part 0..n-1] (pool <type>) -> reconcile (runs when every send has ended)

The destination comes from the batch's destination row (its connector_type picks connectors/<type>). pack stores
the deliveries once and moves the batch to LOADING; each send part sends its deliveries in order; reconcile closes
whatever is still open (an attempt left mid-send becomes Confirmation pending, never resent automatically), saves
the report and moves the batch to RECONCILED or PARTIALLY_LOADED.
"""

from __future__ import annotations

import logging

from airflow.exceptions import AirflowFailException
from airflow.sdk import Param, dag, task

from common.defaults import build_default_args, load_setting, with_peak_memory
from common.load_tasks import batch_id, connector_types, job_run, on_failure, send_tasks

log = logging.getLogger(__name__)
DAG_ID = "cct_load"


@dag(
    dag_id=DAG_ID,
    description="Send an approved batch to its destination and reconcile it (started by databridge-be after approval).",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,  # a send DAG: a new installation sends nothing until a person unpauses it
    max_active_runs=load_setting("databridge_load_max_active_runs"),
    default_args=build_default_args(),
    on_failure_callback=on_failure,
    params={"batch_id": Param("", type="string", description="Set by databridge-be in conf")},
    tags=["databridge", "cct", "load"],
)
def cct_load():
    @task
    def verify() -> dict:
        from databridge_tasks.backend_client import from_airflow
        from databridge_tasks.load import LoadRefused
        from databridge_tasks.load import verify as check

        job_run("RUNNING")
        try:
            result = check(from_airflow(), batch_id(DAG_ID))
        except LoadRefused as e:
            raise AirflowFailException(str(e)) from None
        log.info("batch %s approved, %s households, hash matches", result["batch_id"], result["households"])
        return result

    @task
    def pack(checked: dict) -> dict:
        from databridge_tasks.load import LoadRefused, context_from_airflow
        from databridge_tasks.load import pack as do_pack

        try:
            packed = do_pack(context_from_airflow(), checked["batch_id"], load_setting("databridge_send_max_parts"),
                             load_setting("databridge_pack_page_households"))
        except LoadRefused as e:
            raise AirflowFailException(str(e)) from None
        if packed["connector_type"] not in connector_types():
            raise AirflowFailException(f"No connector for destination type {packed['connector_type']!r}. Nothing was sent.")
        return with_peak_memory({"connector_type": packed["connector_type"], "parts": packed["parts"], "counts": packed["counts"]})

    @task(trigger_rule="all_done")
    def reconcile() -> dict:
        from databridge_tasks.load import LoadRefused, context_from_airflow
        from databridge_tasks.load import reconcile as do_reconcile

        try:
            report = do_reconcile(context_from_airflow(), batch_id(DAG_ID))
        except LoadRefused as e:
            raise AirflowFailException(str(e)) from None
        job_run("SUCCESS")
        return with_peak_memory(report)

    packed = pack(verify())
    sends = send_tasks(packed)
    end = reconcile()
    for s in sends:
        s >> end
    packed >> end


cct_load()
