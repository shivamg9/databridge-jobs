"""Chaos test 4: restart only the Airflow scheduler, once while the checks run and once while messages are sent.

Expected: running tasks keep running on the worker (the new scheduler adopts them), queued tasks start, nothing is
retried or lost, and the batch finishes with counts balanced.
"""

from __future__ import annotations

from tests.chaos.common import (Airflow, Api, Clock, Stub, check_ingest, check_load, expect, prepare, record, status,
                                task_tries, transform_progress, unique_seed, upload, wait_for)
from tests.stack import jobs, wait_until

ROWS = 50_000


def _restart_scheduler(airflow: Airflow, clock: Clock, label: str) -> dict:
    jobs("restart", "airflow-scheduler")
    clock.mark(f"RESTARTED airflow-scheduler {label}")
    wait_until(airflow.healthy, 600, 1, "scheduler healthy")
    healthy = clock.since(f"RESTARTED airflow-scheduler {label}")
    clock.mark("scheduler healthy")
    return {"restarted": label, "healthy_seconds": healthy}


def run(rows: int = ROWS) -> dict:
    api, airflow, stub = Api(), Airflow(), Stub()
    prepare(api, airflow, stub)
    clock = Clock()
    restarts = []
    batch_id = upload(api, rows, unique_seed(4))
    clock.mark(f"uploaded {rows:,} rows, batch {batch_id[:8]}")

    wait_for(lambda: status(api, batch_id) == "LANDED" and transform_progress(batch_id) >= 1, 900, "checks running")
    checked = transform_progress(batch_id)
    r = _restart_scheduler(airflow, clock, f"mid-transform ({checked} chunks checked)")
    wait_for(lambda: transform_progress(batch_id) > checked or status(api, batch_id) != "LANDED", 900, "checks moving")
    r["recovery_seconds"] = clock.since(f"RESTARTED airflow-scheduler mid-transform ({checked} chunks checked)")
    restarts.append(r)
    wait_for(lambda: status(api, batch_id) in ("PENDING_APPROVAL", "STOPPED"), 1800, "end of the checks", every=2)
    clock.mark(f"checks ended: {status(api, batch_id)}")
    expect(status(api, batch_id) == "PENDING_APPROVAL", f"batch ended the checks {status(api, batch_id)}")
    ingest = check_ingest(batch_id, rows)

    api.approve(batch_id)
    clock.mark("approved")
    wait_for(lambda: stub.stats()["requests"] >= 5, 1800, "messages being sent")
    sent = stub.stats()["requests"]
    label = f"mid-send ({sent} messages received)"
    r = _restart_scheduler(airflow, clock, label)
    wait_for(lambda: stub.stats()["requests"] > sent or status(api, batch_id) != "LOADING", 900, "sends moving")
    r["recovery_seconds"] = clock.since(f"RESTARTED airflow-scheduler {label}")
    restarts.append(r)
    wait_for(lambda: status(api, batch_id) in ("RECONCILED", "PARTIALLY_LOADED", "STOPPED"), 3600, "end of load", every=2)
    clock.mark(f"load ended: {status(api, batch_id)}")
    load = check_load(api, stub, batch_id, rows)
    expect(load["status"] == "RECONCILED", f"load ended {load['status']}")

    tries = {**{f"ingest.{k}": v for k, v in task_tries(airflow, "cct_ingest", f"cct_ingest__{batch_id}").items()},
             **{f"load.{k}": v for k, v in task_tries(airflow, "cct_load", f"cct_load__{batch_id}").items()}}
    expect(max(tries.values()) == 1, f"a task was retried after a scheduler restart: {tries}")
    return record({
        "test": "4 scheduler restarted mid-transform and mid-send", "rows": rows, "batch_id": batch_id,
        "restarts": restarts, "ingest_counts": ingest, "load": load, "tries": tries, "result": "PASS",
        "marks": clock.marks,
    })


if __name__ == "__main__":
    print(run())
