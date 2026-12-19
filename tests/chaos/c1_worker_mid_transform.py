"""Chaos test 1: kill the Airflow worker in the middle of the checks of a 100,000-row file.

Expected: the scheduler sees the running check tasks stop heartbeating, fails those tries and retries them; each
retry continues from its batch_checkpoint (fewer rows checked than the part holds), and staging and rejects hold
every row exactly once.
"""

from __future__ import annotations

from tests.chaos.common import (Airflow, Api, Clock, Stub, check_ingest, expect, kill_jobs, prepare, record, start_jobs,
                                status, task_tries, transform_progress, unique_seed, upload, wait_for)

ROWS = 100_000


def run(rows: int = ROWS) -> dict:
    api, airflow, stub = Api(), Airflow(), Stub()
    prepare(api, airflow, stub)
    clock = Clock()
    batch_id = upload(api, rows, unique_seed(1))
    clock.mark(f"uploaded {rows:,} rows, batch {batch_id[:8]}")
    wait_for(lambda: status(api, batch_id) == "LANDED", 900, "LANDED")
    clock.mark("LANDED, checks running")
    # Mid-transform: at least one chunk checked, and checks still running.
    wait_for(lambda: transform_progress(batch_id) >= 2, 900, "two chunks checked")
    kill_jobs("airflow-worker")
    at_kill = transform_progress(batch_id)  # read after the kill: what was really done
    expect(status(api, batch_id) == "LANDED", "the checks finished before the worker could be killed")
    clock.mark(f"KILLED airflow-worker after {at_kill} chunks checked")
    start_jobs("airflow-worker")
    clock.mark("airflow-worker started again")
    wait_for(lambda: transform_progress(batch_id) > at_kill, 900, "checks moving again", every=2)
    resumed = clock.since("airflow-worker started again")
    clock.mark("checks moving again")
    wait_for(lambda: status(api, batch_id) in ("PENDING_APPROVAL", "STOPPED", "TRANSFORMED"), 1800, "end of the checks", every=2)
    wait_for(lambda: status(api, batch_id) != "TRANSFORMED", 300, "PENDING_APPROVAL")
    finished = clock.since("airflow-worker started again")
    clock.mark(f"checks ended: {status(api, batch_id)}")

    expect(status(api, batch_id) == "PENDING_APPROVAL", f"batch ended {status(api, batch_id)}, not PENDING_APPROVAL")
    counts = check_ingest(batch_id, rows)
    run_id = f"cct_ingest__{batch_id}"
    tries = task_tries(airflow, "cct_ingest", run_id)
    expect(tries.get("check", 1) >= 2, f"no check task was retried (tries {tries}); the kill missed the checks")
    # A retried part reports the rows it checked itself: fewer than its share means it continued from the checkpoint.
    continued = []
    for t in airflow.tasks("cct_ingest", run_id):
        if t["task_id"] == "check" and (t.get("try_number") or 1) >= 2:
            x = airflow.xcom("cct_ingest", run_id, "check", t.get("map_index", -1)) or {}
            continued.append({"part": x.get("part"), "chunks": x.get("chunks"), "rows_checked_after_retry": x.get("rows_checked")})
    chunk_rows = int({x["key"]: x["value"] for x in api.call("GET", "/settings/", "admin")[1]}["chunk_rows"])
    for c in continued:
        c["part_rows"] = min(rows, (c["chunks"] or 0) * chunk_rows)
    # A part killed before its first checkpoint starts over (correctly); at least one must have continued.
    expect(any((c["rows_checked_after_retry"] or 0) < c["part_rows"] for c in continued),
           f"no retried part continued from its checkpoint: {continued}")
    return record({
        "test": "1 worker killed mid-transform", "rows": rows, "batch_id": batch_id,
        "killed": "airflow-worker (SIGKILL)", "when": f"checks running, {at_kill} chunks checked",
        "recovery_seconds": resumed, "finish_seconds_after_restart": finished,
        "tries": tries, "retried_parts": continued, "counts": counts, "result": "PASS", "marks": clock.marks,
    })


if __name__ == "__main__":
    print(run())
