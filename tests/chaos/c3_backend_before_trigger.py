"""Chaos test 3: kill the backend after an approval is committed and before it asks Airflow for cct_load.

The gap is made wide on purpose: the backend is started with AIRFLOW_TRIGGER_DELAY_SECONDS (test only, default 0),
which pauses between the committed approval and the trigger. The backend is killed in that pause, then started
again normally. For the test the reconciler runs every minute (Airflow Variable
databridge_trigger_reconciler_schedule, put back afterwards).

Expected: cct_trigger_reconciler starts cct_load__<batch_id> exactly once (one Airflow run, one LOAD_TRIGGERED
audit entry), and the batch is loaded and reconciled.
"""

from __future__ import annotations

import os
import threading

from tests.chaos.common import (Airflow, Api, Clock, Stub, be, check_load, expect, prepare, record, status, upload,
                                unique_seed, wait_for, wait_stacks_healthy)
from tests.stack import jobs, sql

ROWS = 1_000
DELAY_SECONDS = 90
SCHEDULE_VAR = "databridge_trigger_reconciler_schedule"


def _airflow(*args: str) -> str:
    return jobs("exec", "-T", "airflow-scheduler", "airflow", *args)


def _backend_with_delay(seconds: int) -> None:
    old = os.environ.get("AIRFLOW_TRIGGER_DELAY_SECONDS")
    os.environ["AIRFLOW_TRIGGER_DELAY_SECONDS"] = str(seconds)
    try:
        be("up", "-d", "--no-deps", "backend")
    finally:
        if old is None:
            os.environ.pop("AIRFLOW_TRIGGER_DELAY_SECONDS", None)
        else:
            os.environ["AIRFLOW_TRIGGER_DELAY_SECONDS"] = old


def _db_status(batch_id: str) -> str:
    rows = sql(f"select status from control.batch where id='{batch_id}'")
    return rows[0][0] if rows else ""


def run(rows: int = ROWS) -> dict:
    api, airflow, stub = Api(), Airflow(), Stub()
    prepare(api, airflow, stub)
    clock = Clock()
    try:
        old_schedule = _airflow("variables", "get", SCHEDULE_VAR).strip().splitlines()[-1]
    except RuntimeError:
        old_schedule = None
    _airflow("variables", "set", SCHEDULE_VAR, "* * * * *")
    _airflow("dags", "reserialize")
    try:
        _backend_with_delay(DELAY_SECONDS)
        wait_stacks_healthy(api, airflow)
        clock.mark(f"backend started with a {DELAY_SECONDS}s pause between approval and trigger")
        batch_id = upload(api, rows, unique_seed(3))
        wait_for(lambda: status(api, batch_id) == "PENDING_APPROVAL", 600, "PENDING_APPROVAL")
        clock.mark(f"batch {batch_id[:8]} pending approval")

        errors = []
        t = threading.Thread(target=lambda: _approve(api, batch_id, errors), daemon=True)
        t.start()
        wait_for(lambda: _db_status(batch_id) == "APPROVED", 60, "approval committed")
        clock.mark("approval committed, trigger not sent yet")
        be("kill", "backend")
        clock.mark("KILLED backend")
        t.join(timeout=30)
        expect(not airflow.runs("cct_load", batch_id), "cct_load was started before the backend was killed")
        expect(_db_status(batch_id) == "APPROVED", "batch is not APPROVED after the kill")

        _backend_with_delay(0)
        clock.mark("backend started again (no pause)")
        wait_for(lambda: airflow.runs("cct_load", batch_id), 600, "cct_load started by the reconciler", every=3)
        recovery = clock.since("backend started again (no pause)")
        clock.mark("cct_load started")
        wait_for(lambda: status(api, batch_id) in ("RECONCILED", "PARTIALLY_LOADED", "STOPPED"), 900, "end of load", every=2)
        clock.mark(f"load ended: {status(api, batch_id)}")

        runs = airflow.runs("cct_load", batch_id)
        triggered = sql(f"select actor_label, count(*) from control.audit_log where action='LOAD_TRIGGERED' "
                        f"and target_id='{batch_id}' group by actor_label")
        expect(len(runs) == 1, f"{len(runs)} cct_load runs for the batch")
        expect(sum(int(n) for _, n in triggered) == 1, f"LOAD_TRIGGERED recorded {triggered}")
        load = check_load(api, stub, batch_id, rows)
        return record({
            "test": "3 backend killed between approval and trigger", "rows": rows, "batch_id": batch_id,
            "killed": "backend (SIGKILL)", "when": "approval committed, Airflow not yet asked",
            "recovery_seconds": recovery, "cct_load_runs": [r["dag_run_id"] for r in runs],
            "triggered_by": [a for a, _ in triggered],
            "load": load, "approve_call": errors[0] if errors else "answered", "result": "PASS", "marks": clock.marks,
        })
    finally:
        _backend_with_delay(0)  # no-op when already running without the pause
        if old_schedule:
            _airflow("variables", "set", SCHEDULE_VAR, old_schedule)
        else:
            _airflow("variables", "delete", SCHEDULE_VAR)
        _airflow("dags", "reserialize")


def _approve(api: Api, batch_id: str, errors: list) -> None:
    try:
        api.approve(batch_id)
    except Exception as e:  # noqa: BLE001 - the backend is killed while answering
        errors.append(f"{type(e).__name__} (backend killed while answering)")


if __name__ == "__main__":
    print(run())
