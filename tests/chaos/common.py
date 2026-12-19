"""Shared steps of the crash tests: kill and start services, wait for a stage to be part done, and check that a
batch's counts balance afterwards. Each test returns a dict for docs/resilience-report.md; nothing here changes
the DataBridge data except through the public API (upload, approve) and the services' own recovery.

Recovery time is measured from the moment the killed services are asked to start again.
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime
from pathlib import Path

from tests.stack import (FINAL, GENERATED, JOBS_DIR, Airflow, Api, Stub, be, compose, jobs, make_csv, scalar, sql,
                         wait_stacks_healthy, wait_until)

RESULTS = GENERATED / "chaos" / "results.jsonl"


class ChaosFailed(AssertionError):
    pass


def expect(ok: bool, what: str) -> None:
    if not ok:
        raise ChaosFailed(what)


class Clock:
    """Seconds since the test started, and named marks."""

    def __init__(self):
        self.t0 = time.time()
        self.marks: dict[str, float] = {}

    def mark(self, name: str) -> float:
        self.marks[name] = round(time.time() - self.t0, 1)
        print(f"  {self.marks[name]:7.1f}s  {name}", flush=True)
        return self.marks[name]

    def since(self, name: str) -> float:
        return round(time.time() - self.t0 - self.marks[name], 1)


# ---- services --------------------------------------------------------------------------------------------------

AIRFLOW_SERVICES = ["airflow-postgres", "airflow-redis", "airflow-apiserver", "airflow-scheduler", "airflow-dag-processor",
                    "airflow-worker", "airflow-triggerer"]
BACKEND_SERVICES = ["postgres", "minio", "backend"]


def kill_jobs(*services: str) -> None:
    jobs("kill", *services)


def start_jobs(*services: str) -> None:
    jobs("up", "-d", "--no-deps", *services) if services else jobs("up", "-d")


def kill_everything(progress=None):
    """SIGKILL to all of Airflow (Redis and its database included), then to the DataBridge database, the backend and
    MinIO, a second or two later. In between, `progress()` is read (the work has stopped, the database still
    answers), so recovery is measured from what was really done. The NSIPA Registry stub is left running: it stands
    for the external registry, which does not crash with us. Returns progress() at the kill."""
    kill_jobs(*AIRFLOW_SERVICES)
    at_kill = progress() if progress else None
    be("kill", *BACKEND_SERVICES)
    return at_kill


def start_everything() -> None:
    """`docker compose up -d` in both projects: nothing else, no manual step."""
    be("up", "-d")
    jobs("up", "-d")


# ---- state --------------------------------------------------------------------------------------------------

def checkpoints(batch_id: str) -> dict[str, int]:
    return {step: int(n) for step, n in sql(f"select step, last_chunk_done from control.batch_checkpoint where batch_id='{batch_id}'")}


def transform_progress(batch_id: str) -> int:
    """Chunks checked so far, over every part."""
    return sum(n + 1 for step, n in checkpoints(batch_id).items() if step.startswith("transform-"))


def wait_for(check, timeout: float, what: str, every: float = 0.5):
    return wait_until(check, timeout, every, what)


def status(api: Api, batch_id: str) -> str:
    return api.batch(batch_id)["status"]


def ingest_counts(batch_id: str) -> dict:
    """Rows of the batch in every store, and duplicates (same row in a store twice, or in staging and rejects)."""
    q = lambda s: scalar(s)  # noqa: E731
    out = {
        "landed": q(f"select count(*) from landing.raw_row where batch_id='{batch_id}'"),
        "staged": q(f"select count(*) from staging.member where batch_id='{batch_id}'"),
        "rejected": q(f"select count(*) from rejects.row where batch_id='{batch_id}'"),
        "staged_distinct": q(f"select count(distinct row_no) from staging.member where batch_id='{batch_id}'"),
        "rejected_distinct": q(f"select count(distinct row_no) from rejects.row where batch_id='{batch_id}'"),
        "in_both": q(f"select count(*) from staging.member m join rejects.row r on r.batch_id=m.batch_id and r.row_no=m.row_no "
                     f"where m.batch_id='{batch_id}'"),
        "work_rows_left": q(f"select count(*) from staging.work_row where batch_id='{batch_id}'"),
    }
    out["duplicates"] = (out["staged"] - out["staged_distinct"]) + (out["rejected"] - out["rejected_distinct"]) + out["in_both"]
    return out


def check_ingest(batch_id: str, rows: int) -> dict:
    c = ingest_counts(batch_id)
    expect(c["landed"] == rows, f"landed {c['landed']} rows, the file has {rows}")
    expect(c["duplicates"] == 0, f"duplicate rows in staging or rejects: {c}")
    expect(c["staged"] + c["rejected"] == rows, f"staged {c['staged']} + rejected {c['rejected']} != {rows}")
    return c


def check_load(api: Api, stub: Stub, batch_id: str, rows: int) -> dict:
    """After the load: counts balance, no idempotency key reached the registry twice, nothing left SENDING, and every
    delivery whose outcome is unknown is CONFIRMATION_PENDING."""
    b = api.batch(batch_id)
    report = (b.get("stage_counts") or {}).get("reconcile") or {}
    deliveries = api.deliveries(batch_id)
    by_status: dict[str, int] = {}
    for d in deliveries:
        by_status[d["status"]] = by_status.get(d["status"], 0) + 1
    loaded = scalar(f"select count(*) from loaded.record where batch_id='{batch_id}'")
    loaded_distinct = scalar(f"select count(distinct row_no) from loaded.record where batch_id='{batch_id}'")
    dups = stub.duplicates()
    out = {"status": b["status"], "loaded": loaded, "received": report.get("received"), "balanced": report.get("balanced"),
           "deliveries": len(deliveries), "by_status": by_status, "stub_duplicate_keys": len(dups),
           "confirmation_pending": by_status.get("CONFIRMATION_PENDING", 0)}
    expect(b["status"] in FINAL, f"batch ended {b['status']}")
    expect(report.get("balanced") is True, f"counts do not balance: {report}")
    expect(loaded == loaded_distinct, f"a row was loaded twice ({loaded} rows, {loaded_distinct} distinct)")
    expect(not dups, f"the registry received an idempotency key twice: {dups[:3]}")
    expect(by_status.get("SENDING", 0) == 0, f"deliveries left SENDING: {by_status}")
    expect(set(by_status) <= {"ACCEPTED", "REJECTED", "CONFIRMATION_PENDING", "DELIVERY_FAILED"},
           f"deliveries not closed: {by_status}")
    expect(report.get("received") == rows, f"reconcile says {report.get('received')} received, the file has {rows}")
    # A message the registry processed can never be "not sent": it is accepted, refused, or (outcome unknown to us)
    # CONFIRMATION_PENDING, waiting for a person.
    reached = {e.get("message_id") for e in stub.received() if e.get("message_id")}
    wrong = [d["seq"] for d in deliveries if d["message_id"] in reached
             and d["status"] not in ("ACCEPTED", "REJECTED", "CONFIRMATION_PENDING")]
    expect(not wrong, f"messages that reached the registry are marked not sent: seq {wrong[:5]}")
    out["reached_registry"] = sum(1 for d in deliveries if d["message_id"] in reached)
    return out


def task_tries(airflow: Airflow, dag_id: str, run_id: str) -> dict:
    """Highest try per task (mapped tasks: over every index)."""
    out: dict[str, int] = {}
    for t in airflow.tasks(dag_id, run_id):
        out[t["task_id"]] = max(out.get(t["task_id"], 0), t.get("try_number") or 0)
    return out


def upload(api: Api, rows: int, seed: int) -> str:
    return api.upload(make_csv(rows, seed))


def unique_seed(test_no: int) -> int:
    """A different file every run (the repeat-file checksum stops a second upload of the same bytes)."""
    return int(time.time()) % 100000 * 10 + test_no


def record(result: dict) -> dict:
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    result = {"round": int(os.environ.get("CHAOS_ROUND", "0")), **result, "at": datetime.now().isoformat(timespec="seconds")}
    with RESULTS.open("a", encoding="utf-8") as f:
        f.write(json.dumps(result) + "\n")
    return result


def prepare(api: Api, airflow: Airflow, stub: Stub, latency_ms: int = 200) -> None:
    wait_stacks_healthy(api, airflow)
    stub.reset()
    stub.config(latency_ms=latency_ms, jitter_ms=0, error_rate=0, error_next=0, timeout_next=0, timeout_rate=0)
    settings = {s["key"]: s["value"] for s in api.call("GET", "/settings/", "admin")[1]}
    if int(settings["max_upload_rows"]) < 100_000:
        api.set_setting("max_upload_rows", 100_000)
    if int(settings["max_upload_mb"]) < 30:
        api.set_setting("max_upload_mb", 30)


__all__ = ["Airflow", "Api", "ChaosFailed", "Clock", "JOBS_DIR", "Path", "Stub", "be", "check_ingest", "check_load",
           "checkpoints", "compose", "expect", "kill_everything", "kill_jobs", "prepare", "record", "start_everything",
           "start_jobs", "status", "task_tries", "transform_progress", "unique_seed", "upload", "wait_for",
           "wait_stacks_healthy"]
