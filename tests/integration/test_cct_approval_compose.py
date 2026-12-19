"""Integration: approval and the cct_load trigger on the running compose stacks.

A 1,000-record file is uploaded by the Operator and checked by cct_ingest. A Platform Admin (another person) clicks
Approve twice at once, and the test checks that Airflow holds exactly one cct_load run for the batch, run ID
cct_load__<batch_id>, and that the retry button does not start a second one. Run with:

    DATABRIDGE_INTEGRATION=1 pytest tests/integration -s

Admin credentials: DATABRIDGE_ADMIN_EMAIL / DATABRIDGE_ADMIN_PASSWORD, else SEED_ADMIN_* from the backend's .env.
"""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path

import pytest

from .test_cct_ingest_compose import AIRFLOW, API, ROOT, TIMEOUT, _env_file, _http, run_base, settled, token, xlsx_bytes  # noqa: F401

pytestmark = pytest.mark.skipif(os.environ.get("DATABRIDGE_INTEGRATION") != "1", reason="set DATABRIDGE_INTEGRATION=1 with the stacks up")


@pytest.fixture(scope="module")
def admin_token():
    be = _env_file(Path(os.environ.get("DATABRIDGE_BE_ENV", ROOT.parent / "databridge-be" / ".env")))
    email = os.environ.get("DATABRIDGE_ADMIN_EMAIL") or be.get("SEED_ADMIN_EMAIL")
    password = os.environ.get("DATABRIDGE_ADMIN_PASSWORD") or be.get("SEED_ADMIN_PASSWORD")
    status, body = _http("POST", f"{API}/auth/login/", body={"email": email, "password": password})
    assert status == 200, "Admin login failed: start the stacks and seed the users"
    return json.loads(body)["access"]


def _airflow():
    jobs = _env_file(ROOT / ".env")
    status, body = _http("POST", f"{AIRFLOW}/auth/token", body={
        "username": jobs.get("_AIRFLOW_WWW_USER_USERNAME", "airflow"), "password": jobs.get("_AIRFLOW_WWW_USER_PASSWORD", "")})
    assert status in (200, 201)
    return json.loads(body)["access_token"]


def load_runs(af, batch_id) -> list[dict]:
    _, body = _http("GET", f"{AIRFLOW}/api/v2/dags/cct_load/dagRuns?limit=100&order_by=-start_date", af)
    return [r for r in json.loads(body)["dag_runs"] if batch_id in r["dag_run_id"]]


def test_second_person_approves_and_cct_load_starts_exactly_once(token, admin_token):
    from tests.tools.make_test_files import build

    d, _ = settled(token, "approval_1000.xlsx", xlsx_bytes(build(1000, 243, seed=14, serial_base=run_base() + 600)))
    assert d["status"] == "PENDING_APPROVAL"
    batch_id = d["id"]

    # The person who uploaded cannot decide (the Operator lacks the permission anyway).
    assert _http("POST", f"{API}/approvals/{batch_id}/", token, body={"decision": "APPROVE"})[0] == 403
    view = json.loads(_http("GET", f"{API}/approvals/{batch_id}/", admin_token)[1])
    assert view["can_decide"] is True and len(view["sample"]) > 0
    assert all(str(r["values"].get("nin", "*")).startswith("*") for r in view["sample"])

    results = []

    def click():
        status, body = _http("POST", f"{API}/approvals/{batch_id}/", admin_token, body={"decision": "APPROVE"})
        results.append((status, json.loads(body)))

    clicks = [threading.Thread(target=click) for _ in range(2)]
    for t in clicks:
        t.start()
    for t in clicks:
        t.join()
    assert sorted(s for s, _ in results) == [200, 409]
    ok = next(b for s, b in results if s == 200)
    assert ok["batch"]["status"] == "APPROVED" and ok["load_started"] is True

    # The retry button after a successful start does nothing.
    status, body = _http("POST", f"{API}/batches/{batch_id}/start-load/", token)
    assert status == 200 and "already started" in json.loads(body)["note"]

    af = _airflow()
    t0 = time.time()
    while time.time() - t0 < TIMEOUT:
        runs = load_runs(af, batch_id)
        if runs and runs[0]["state"] in ("success", "failed"):
            break
        time.sleep(3)
    assert [(r["dag_run_id"], r["state"]) for r in runs] == [(f"cct_load__{batch_id}", "success")]
    detail = json.loads(_http("GET", f"{API}/batches/{batch_id}/", token)[1])
    assert detail["load_run"]["state"] == "SUCCESS" and detail["can_start_load"] is False
