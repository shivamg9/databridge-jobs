"""cct_retry: what follows a person's decision on one delivery, started by databridge-be only.

  "Send again manually"  run_id cct_retry__<delivery_id>__<n>        the delivery is RESEND_REQUESTED: send it once
                                                                     more (pre-send failures retried with backoff)
  "Mark as received"     run_id cct_retry__<delivery_id>__received   the delivery is ACCEPTED: write loaded.record

conf = {batch_id, delivery_id}. Both end with reconcile, which refreshes the report and moves a PARTIALLY_LOADED
batch to RECONCILED once everything is loaded. The run sends only this delivery and only if a person asked for it:
a delivery in any other state is left as it is.

    route (verify) -> parts_<type> -> send_<type>[0..1] (pool <type>) -> reconcile (runs when the send has ended)
"""

from __future__ import annotations

import logging

from airflow.exceptions import AirflowFailException
from airflow.sdk import Param, dag, get_current_context, task

from common.defaults import build_default_args, load_setting
from common.load_tasks import batch_id, job_run, on_failure, send_tasks

log = logging.getLogger(__name__)
DAG_ID = "cct_retry"
AFTER_LOADING = ("LOADING", "ACKNOWLEDGED", "PARTIALLY_LOADED", "RECONCILED")


def _delivery_id() -> str:
    ctx = get_current_context()
    value = (ctx["dag_run"].conf or {}).get("delivery_id") or ctx["params"].get("delivery_id")
    if not value:
        raise AirflowFailException("cct_retry needs conf {batch_id, delivery_id}.")
    return str(value)


@dag(
    dag_id=DAG_ID,
    description="Send one delivery again, or record one as received, after a person's decision (started by databridge-be).",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,  # a send DAG: a new installation sends nothing until a person unpauses it
    max_active_runs=load_setting("databridge_retry_max_active_runs"),
    default_args=build_default_args(),
    on_failure_callback=on_failure,
    params={"batch_id": Param("", type="string"), "delivery_id": Param("", type="string")},
    tags=["databridge", "cct", "load"],
)
def cct_retry():
    @task
    def route() -> dict:
        from databridge_tasks.backend_client import from_airflow
        from databridge_tasks.load import LoadRefused, verify

        job_run("RUNNING")
        backend, bid, did = from_airflow(), batch_id(DAG_ID), _delivery_id()
        try:
            verify(backend, bid, AFTER_LOADING)
        except LoadRefused as e:
            raise AirflowFailException(str(e)) from None
        delivery = backend.get_delivery(did)
        if delivery["batch"] != bid:
            raise AirflowFailException("The delivery does not belong to this batch. Nothing was sent.")
        batch = backend.get_batch(bid)
        ctype = (batch.get("destination") or {}).get("connector_type")
        send = delivery["status"] == "RESEND_REQUESTED"
        log.info("delivery %s is %s: %s", did, delivery["status"], "sending it again" if send else "nothing to send")
        return {"connector_type": ctype, "parts": [[did]] if send else []}

    @task(trigger_rule="all_done")
    def reconcile() -> dict:
        from databridge_tasks.load import LoadRefused, context_from_airflow
        from databridge_tasks.load import reconcile as do_reconcile

        try:
            report = do_reconcile(context_from_airflow(), batch_id(DAG_ID), close=[_delivery_id()])
        except LoadRefused as e:
            raise AirflowFailException(str(e)) from None
        job_run("SUCCESS")
        return report

    routed = route()
    sends = send_tasks(routed)
    end = reconcile()
    for s in sends:
        s >> end
    routed >> end


cct_retry()
