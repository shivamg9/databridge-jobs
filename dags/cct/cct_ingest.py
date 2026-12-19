"""cct_ingest: land and check one uploaded file, ending at Pending approval (or Stopped).

Started only by databridge-be through the Airflow REST API, with conf={"batch_id": ...} and run_id
cct_ingest__<batch_id>, so a batch never has two runs. Every task is safe to repeat; land and check save a checkpoint
per chunk and continue from it on retry. See databridge_tasks/ingest.py for what each task does.

    land -> plan -> check[part 0..n-1] -> finish -> cleanup

The number of check parts is the backend setting transform_parallelism, read at run time (dynamic task mapping).
"""

from __future__ import annotations

import logging

from airflow.sdk import Param, dag, get_current_context, task

from common.defaults import build_default_args, ingest_setting, queue_setting, with_peak_memory

log = logging.getLogger(__name__)


def _batch_id() -> str:
    ctx = get_current_context()
    batch_id = (ctx["dag_run"].conf or {}).get("batch_id") or ctx["params"].get("batch_id")
    if not batch_id:
        raise ValueError("cct_ingest needs conf {batch_id}.")
    return str(batch_id)


def _context():
    from databridge_tasks.ingest import Limits, context_from_airflow

    return context_from_airflow(Limits(max_field_bytes=ingest_setting("databridge_ingest_max_field_bytes"),
                                       copy_chunk_bytes=ingest_setting("databridge_ingest_copy_chunk_bytes")))


def _job_run(state: str, **fields) -> None:
    """Keeps the backend's job_run row in step. Best effort: never fails a task."""
    try:
        from databridge_tasks.backend_client import from_airflow

        run_id = get_current_context()["dag_run"].run_id
        from_airflow().update_job_run(run_id, state=state, **fields)
    except Exception as e:  # noqa: BLE001
        log.warning("could not update job run: %s", type(e).__name__)


def _on_failure(context) -> None:
    try:
        from databridge_tasks.backend_client import from_airflow

        ti = context.get("task_instance")
        err = context.get("exception")
        backend = from_airflow()
        what = f"{getattr(ti, 'task_id', None) or 'a step'}: {type(err).__name__ if err else 'failed'}"
        backend.update_job_run(context["dag_run"].run_id, state="FAILED", last_error=what)
        # The run failed after its last retry: the batch is stopped with the reason (docs/architecture.md,
        # "Failure and resume"). Only while it is still being checked; any later status is left as it is.
        batch_id = (context["dag_run"].conf or {}).get("batch_id")
        if batch_id and backend.get_batch(batch_id)["status"] in ("RECEIVED", "LANDED"):
            backend.change_status(batch_id, "STOPPED", reason=f"The checks failed after every retry ({what}). "
                                                               "Upload the file again, or ask an administrator to look at the jobs engine.")
    except Exception as e:  # noqa: BLE001
        log.warning("could not report the failure: %s", type(e).__name__)


@dag(
    dag_id="cct_ingest",
    description="Land and check an uploaded file; ends at Pending approval or Stopped.",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=ingest_setting("databridge_ingest_max_active_runs"),
    default_args=build_default_args(),
    on_failure_callback=_on_failure,
    params={"batch_id": Param("", type="string", description="Set by databridge-be in conf")},
    tags=["databridge", "cct", "ingest"],
)
def cct_ingest():
    @task
    def land() -> dict:
        from databridge_tasks import ingest

        _job_run("RUNNING")
        return with_peak_memory(ingest.land(_context(), _batch_id()))

    @task
    def plan(landed: dict) -> list[dict]:
        from databridge_tasks import ingest

        return ingest.plan(_context(), _batch_id())

    @task(max_active_tis_per_dagrun=ingest_setting("databridge_transform_max_active_tis"),
          queue=queue_setting("databridge_transform_queue"))
    def check(part: dict) -> dict:
        from databridge_tasks import ingest

        return with_peak_memory(ingest.check_part(_context(), part["batch_id"], part))

    @task
    def finish(parts: list[dict]) -> dict:
        from databridge_tasks import ingest

        return with_peak_memory(ingest.finish(_context(), _batch_id()))

    @task(trigger_rule="none_failed")
    def cleanup(result: dict | None = None) -> dict:
        from databridge_tasks import ingest

        out = ingest.cleanup(_context(), _batch_id())
        _job_run("SUCCESS")
        return out

    parts = plan(land())
    cleanup(finish(check.expand(part=parts)))


cct_ingest()
