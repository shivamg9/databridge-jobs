"""Chaos test 2: `docker compose kill` everything (both databases, all of Airflow with Redis, the backend, MinIO)
three times in one batch: mid-land, mid-transform and mid-send, each followed by `docker compose up -d` and nothing
else.

Expected: the scheduler finds the unfinished tasks (heartbeat timeout, queued timeout, task retries), each retry
continues from its checkpoint, and the batch finishes. Counts balance, the NSIPA Registry stub saw no idempotency
key twice, and a send whose outcome is unknown is CONFIRMATION_PENDING.

The stub keeps running: it stands for the external registry.
"""

from __future__ import annotations

from tests.chaos.common import (Airflow, Api, Clock, Stub, check_ingest, check_load, checkpoints, expect,
                                kill_everything, prepare, record, start_everything, status, task_tries,
                                transform_progress, unique_seed, upload, wait_for, wait_stacks_healthy)

ROWS = 50_000
LATENCY_MS = 500  # a slower registry keeps the send window open long enough to kill inside it


DONE = 10**9  # progress once the stage is over


def _crash(api: Api, airflow: Airflow, clock: Clock, label: str, progress) -> dict:
    """Kills everything, starts everything, and times recovery until progress() passes its value at the kill."""
    at_kill = kill_everything(progress)
    expect(at_kill is not None and at_kill < DONE, f"the stage ended before the kill ({label})")
    clock.mark(f"KILLED everything {label} (progress {at_kill})")
    clock.mark(f"starting everything after the kill {label}")
    start_everything()
    up = clock.since(f"starting everything after the kill {label}")
    clock.mark("docker compose up -d returned (both projects)")
    wait_stacks_healthy(api, airflow, timeout=900)
    healthy = clock.since(f"starting everything after the kill {label}")
    clock.mark("services healthy")
    wait_for(lambda: progress() > at_kill, 1800, f"work moving again after the kill {label}", every=2)
    resumed = clock.since(f"starting everything after the kill {label}")
    clock.mark(f"work moving again ({label})")
    return {"killed": f"everything, {label}", "progress_at_kill": at_kill, "compose_up_seconds": up,
            "healthy_seconds": healthy, "recovery_seconds": resumed}


def run(rows: int = ROWS) -> dict:
    api, airflow, stub = Api(), Airflow(), Stub()
    prepare(api, airflow, stub, latency_ms=LATENCY_MS)
    clock = Clock()
    crashes = []
    batch_id = upload(api, rows, unique_seed(2))
    clock.mark(f"uploaded {rows:,} rows, batch {batch_id[:8]}")

    # 1. mid-land: a chunk landed, the file not finished.
    wait_for(lambda: checkpoints(batch_id).get("land", -1) >= 0, 600, "first chunk landed")
    crashes.append(_crash(api, airflow, clock, "mid-land",
                          lambda: DONE if status(api, batch_id) != "RECEIVED" else checkpoints(batch_id).get("land", -1)))

    # 2. mid-transform.
    wait_for(lambda: status(api, batch_id) == "LANDED" and transform_progress(batch_id) >= 1, 1200, "checks started")
    crashes.append(_crash(api, airflow, clock, "mid-transform",
                          lambda: DONE if status(api, batch_id) != "LANDED" else transform_progress(batch_id)))
    wait_for(lambda: status(api, batch_id) in ("PENDING_APPROVAL", "STOPPED"), 1800, "end of the checks", every=2)
    clock.mark(f"checks ended: {status(api, batch_id)}")
    expect(status(api, batch_id) == "PENDING_APPROVAL", f"batch ended the checks {status(api, batch_id)}")
    ingest = check_ingest(batch_id, rows)

    # 3. mid-send.
    api.approve(batch_id)
    clock.mark("approved")
    wait_for(lambda: stub.stats()["requests"] >= 5, 1800, "first messages received by the stub")
    crashes.append(_crash(api, airflow, clock, "mid-send",
                          lambda: DONE if status(api, batch_id) != "LOADING" else stub.stats()["requests"]))
    wait_for(lambda: status(api, batch_id) in ("RECONCILED", "PARTIALLY_LOADED", "STOPPED"), 3600, "end of the load", every=3)
    clock.mark(f"load ended: {status(api, batch_id)}")
    load = check_load(api, stub, batch_id, rows)

    tries = {**{f"ingest.{k}": v for k, v in task_tries(airflow, "cct_ingest", f"cct_ingest__{batch_id}").items()},
             **{f"load.{k}": v for k, v in task_tries(airflow, "cct_load", f"cct_load__{batch_id}").items()}}
    return record({
        "test": "2 everything killed mid-land, mid-transform, mid-send", "rows": rows, "batch_id": batch_id,
        "crashes": crashes, "ingest_counts": ingest, "load": load, "tries": tries,
        "stub_requests": stub.stats()["requests"], "result": "PASS", "marks": clock.marks,
    })


if __name__ == "__main__":
    print(run())
