"""Live check of cct_send_retry: deliveries that never reached the registry are sent again automatically.

The stub answers every request 503 before processing it (the request never reached the registry), so each delivery
uses its retries and ends DELIVERY_FAILED and the batch PARTIALLY_LOADED. The stub is then healed, and the next
scheduled cct_send_retry run (every 5 minutes by default) must send them again and reconcile the batch, with no
idempotency key processed twice.

    .venv/Scripts/python -m tests.chaos.ops_send_retry
"""

from __future__ import annotations

from tests.chaos.common import (Airflow, Api, Clock, Stub, check_load, expect, prepare, record, status, unique_seed,
                                upload, wait_for)
from tests.stack import sql

ROWS = 1_000


def run(rows: int = ROWS) -> dict:
    api, airflow, stub = Api(), Airflow(), Stub()
    prepare(api, airflow, stub, latency_ms=50)
    clock = Clock()
    batch_id = upload(api, rows, unique_seed(5))
    wait_for(lambda: status(api, batch_id) == "PENDING_APPROVAL", 600, "PENDING_APPROVAL")
    clock.mark(f"batch {batch_id[:8]} pending approval")
    stub.config(error_rate=1.0, error_status=503)
    api.approve(batch_id)
    clock.mark("approved, registry answering 503 to everything")
    wait_for(lambda: status(api, batch_id) in ("PARTIALLY_LOADED", "RECONCILED", "STOPPED"), 1200, "load ended", every=3)
    failed = [d for d in api.deliveries(batch_id) if d["status"] == "DELIVERY_FAILED"]
    expect(status(api, batch_id) == "PARTIALLY_LOADED" and failed, f"expected PARTIALLY_LOADED with failed deliveries, "
           f"got {status(api, batch_id)}")
    clock.mark(f"PARTIALLY_LOADED, {len(failed)} deliveries not sent")
    stub.config(error_rate=0)
    clock.mark("registry healed")
    wait_for(lambda: status(api, batch_id) == "RECONCILED", 1200, "RECONCILED by cct_send_retry", every=5)
    recovered = clock.since("registry healed")
    clock.mark("RECONCILED")
    load = check_load(api, stub, batch_id, rows)
    retried = int(sql(f"select count(*) from control.audit_log where action='NSR_AUTO_RETRY' and detail::text like '%{batch_id}%'")[0][0]
                  or 0)
    runs = [r["dag_run_id"] for r in airflow.runs("cct_send_retry") if r.get("state") == "success"][:3]
    return record({"test": "ops cct_send_retry", "rows": rows, "batch_id": batch_id, "failed_deliveries": len(failed),
                   "auto_retry_audit_entries": retried, "seconds_after_heal": recovered, "load": load,
                   "recent_runs": runs, "result": "PASS", "marks": clock.marks})


if __name__ == "__main__":
    print(run())
