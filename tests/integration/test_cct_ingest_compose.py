"""Integration: cct_ingest end to end on the running compose stacks (databridge-be, databridge-jobs).

Files go in through the backend's public upload API (as the Operator), the backend starts cct_ingest through the
Airflow REST API, and the test follows the batch through the public batch API. Run with:

    DATABRIDGE_INTEGRATION=1 pytest tests/integration -s

Credentials: DATABRIDGE_OPERATOR_EMAIL / DATABRIDGE_OPERATOR_PASSWORD, else read from the backend's .env
(DATABRIDGE_BE_ENV, default ../databridge-be/.env: SEED_OPERATOR_*). Airflow UI credentials come from this repo's .env.
Generated files use a serial range of their own per run, so a rerun is not stopped as a repeat file.
"""

from __future__ import annotations

import io
import json
import os
import re
import time
import urllib.error
import urllib.request
import uuid
from base64 import b64encode
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("DATABRIDGE_INTEGRATION") != "1", reason="set DATABRIDGE_INTEGRATION=1 with the stacks up")

ROOT = Path(__file__).resolve().parents[2]
API = os.environ.get("DATABRIDGE_API_URL", "http://localhost:8000/api/v1")
AIRFLOW = os.environ.get("DATABRIDGE_AIRFLOW_URL", "http://localhost:8080")
TIMEOUT = float(os.environ.get("DATABRIDGE_INTEGRATION_TIMEOUT", "600"))
USER_FILE = ROOT / "tests" / "data" / "upload_dataset_1000_records.xlsx"
XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def _env_file(path: Path) -> dict:
    return dict(re.findall(r"^([A-Za-z_][A-Za-z0-9_]*)=(.*)$", path.read_text(), re.M)) if path.exists() else {}


def _http(method, url, token=None, body=None, raw=None, ctype=None, basic=None):
    data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
    req = urllib.request.Request(url, data=data, method=method)
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    if basic:
        req.add_header("Authorization", "Basic " + b64encode(basic.encode()).decode())
    if data is not None:
        req.add_header("Content-Type", ctype or "application/json")
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


@pytest.fixture(scope="module")
def token():
    be = _env_file(Path(os.environ.get("DATABRIDGE_BE_ENV", ROOT.parent / "databridge-be" / ".env")))
    email = os.environ.get("DATABRIDGE_OPERATOR_EMAIL") or be.get("SEED_OPERATOR_EMAIL")
    password = os.environ.get("DATABRIDGE_OPERATOR_PASSWORD") or be.get("SEED_OPERATOR_PASSWORD")
    status, body = _http("POST", f"{API}/auth/login/", body={"email": email, "password": password})
    assert status == 200, "Operator login failed: start the stacks and seed the users"
    return json.loads(body)["access"]


def upload(token, name: str, data: bytes) -> dict:
    b = uuid.uuid4().hex
    body = (f"--{b}\r\nContent-Disposition: form-data; name=\"source\"\r\n\r\nnassco-nsr\r\n"
            f"--{b}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{name}\"\r\nContent-Type: {XLSX}\r\n\r\n").encode()
    status, res = _http("POST", f"{API}/uploads/", token, raw=body + data + f"\r\n--{b}--\r\n".encode(), ctype=f"multipart/form-data; boundary={b}")
    assert status == 201, res[:300]
    return json.loads(res)


def follow(token, batch_id) -> tuple[dict, float]:
    t0 = time.time()
    while time.time() - t0 < TIMEOUT:
        status, body = _http("GET", f"{API}/batches/{batch_id}/", token)
        d = json.loads(body)
        if d["status"] in ("PENDING_APPROVAL", "STOPPED"):
            return d, time.time() - t0
        time.sleep(1)
    raise AssertionError(f"batch {batch_id} did not settle in {TIMEOUT}s")


def xlsx_bytes(rows) -> bytes:
    from tests.tools.make_test_files import columns, write_xlsx

    buf = io.BytesIO()
    write_xlsx(buf, columns(), rows)
    return buf.getvalue()


def run_base() -> int:
    """A serial range of this run's own (7 digits, never the fixed files' ranges)."""
    return 2000000 + (int(time.time()) % 7000) * 1000


def settled(token, name, data) -> tuple[dict, float]:
    t0 = time.time()
    res = upload(token, name, data)
    if res["batch"]["status"] == "STOPPED":
        return res["batch"], time.time() - t0
    d, _ = follow(token, res["batch"]["id"])
    return d, time.time() - t0


# ---- the done criteria ----------------------------------------------------------------------------------------------

def test_valid_file_reaches_pending_approval_and_the_same_file_again_is_stopped(token):
    from tests.tools.make_test_files import build

    data = xlsx_bytes(build(1000, 243, seed=11, serial_base=run_base()))
    d, took = settled(token, "valid_1000.xlsx", data)
    t = d["stage_counts"]["transform"]
    assert d["status"] == "PENDING_APPROVAL", d["stop_reason"]
    assert (t["valid_members"], t["valid_households"], t["held_households"]) == (1000, 243, 0)
    assert [s["state"] for s in d["timeline"]] == ["done", "done", "done", "current"]
    print(f"\n1,000 rows: upload to Pending approval in {took:.1f}s")

    again = upload(token, "same_file_renamed.xlsx", data)["batch"]
    assert again["status"] == "STOPPED" and f"as batch {d['id']}" in again["stop_reason"]


def test_planted_errors_hold_exactly_those_households(token):
    from openpyxl import load_workbook

    from tests.tools.make_test_files import build, planted

    base = run_base() + 500
    rows, plan = planted(build(1000, 243, seed=12, serial_base=base), serial_base=base)
    d, _ = settled(token, "planted_errors.xlsx", xlsx_bytes(rows))
    t = d["stage_counts"]["transform"]
    assert d["status"] == "PENDING_APPROVAL", d["stop_reason"]
    assert (t["households"], t["held_households"], t["valid_households"]) == (243, 3, 240)
    assert (t["failed_rows"], t["duplicate_rows"]) == (1, 1)
    rules = {r["rule"] for r in d["reject_reasons"]}
    assert {"FIELD_VALIDATION_FAILED", "DUPLICATE_IN_FILE", "NO_HEAD", "HOUSEHOLD_HELD"} <= rules

    status, body = _http("GET", f"{API}/batches/{d['id']}/rejects.xlsx", token)
    assert status == 200
    sheet = list(load_workbook(io.BytesIO(body), read_only=True).active.iter_rows(values_only=True))
    header, held = sheet[0], [dict(zip(sheet[0], r)) for r in sheet[1:]]
    assert header[-3:] == ("Row in file", "Outcome", "Reason")
    assert sorted({r["nsr_household_serial"] for r in held}) == plan["held_households"]
    reasons = {r["nsr_household_serial"]: " ".join(x["Reason"] for x in held if x["nsr_household_serial"] == r["nsr_household_serial"]) for r in held}
    assert "nin fails format rule" in reasons[plan["bad_nin"]]
    assert "Same NIN as row" in reasons[plan["duplicate"]]
    assert "No member is marked as household head" in reasons[plan["no_head"]]


@pytest.mark.skipif(not USER_FILE.exists(), reason=f"{USER_FILE.name} not in tests/data")
def test_users_dataset_1000_records(token):
    data = USER_FILE.read_bytes()
    res = upload(token, USER_FILE.name, data)["batch"]
    if res["status"] == "STOPPED" and "already uploaded" in res["stop_reason"]:
        # Uploaded by an earlier run: check that batch instead.
        earlier = re.search(r"as batch ([0-9a-f-]{36})", res["stop_reason"]).group(1)
        d, _ = follow(token, earlier)
    else:
        d, _ = follow(token, res["id"])
    t = d["stage_counts"]["transform"]
    assert d["status"] == "PENDING_APPROVAL", d["stop_reason"]
    assert (t["valid_members"], t["valid_households"], t["held_households"]) == (1000, 243, 0)


def test_repeating_the_dag_run_changes_nothing(token):
    """Clear every task of a finished run in Airflow: each task sees the batch has moved on and does nothing."""
    from tests.tools.make_test_files import build

    jobs = _env_file(ROOT / ".env")
    auth = (jobs.get("_AIRFLOW_WWW_USER_USERNAME", "airflow"), jobs.get("_AIRFLOW_WWW_USER_PASSWORD", ""))
    d, _ = settled(token, "rerun.xlsx", xlsx_bytes(build(40, 10, seed=13, serial_base=run_base() + 900)))
    assert d["status"] == "PENDING_APPROVAL"
    status, body = _http("POST", f"{AIRFLOW}/auth/token", body={"username": auth[0], "password": auth[1]})
    assert status in (200, 201)
    af = json.loads(body)["access_token"]
    run_id = f"cct_ingest__{d['id']}"
    status, _ = _http("POST", f"{AIRFLOW}/api/v2/dags/cct_ingest/clearTaskInstances", af,
                      body={"dry_run": False, "dag_run_id": run_id, "only_failed": False, "reset_dag_runs": True})
    assert status == 200
    t0 = time.time()
    while time.time() - t0 < TIMEOUT:
        time.sleep(3)
        s, b = _http("GET", f"{AIRFLOW}/api/v2/dags/cct_ingest/dagRuns/{run_id}", af)
        if json.loads(b).get("state") in ("success", "failed"):
            break
    assert json.loads(b)["state"] == "success"
    _, body = _http("GET", f"{API}/batches/{d['id']}/", token)
    after = json.loads(body)
    assert after["status"] == "PENDING_APPROVAL" and after["stage_counts"] == d["stage_counts"]
    # A second start through the backend is refused: the batch is no longer RECEIVED.
    assert _http("POST", f"{API}/batches/{d['id']}/start/", token)[0] == 409


def test_timings_1000_and_5000_rows(token):
    from tests.tools.make_test_files import build

    out = {}
    for rows, households, extra in ((1000, 243, 300), (5000, 1215, 700)):
        d, took = settled(token, f"timing_{rows}.xlsx", xlsx_bytes(build(rows, households, seed=rows, serial_base=run_base() + extra)))
        assert d["status"] == "PENDING_APPROVAL"
        out[rows] = took
    print("\n" + "  ".join(f"{k:,} rows: {v:.1f}s" for k, v in out.items()))
