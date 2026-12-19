"""Drives the running compose stacks (databridge-be, databridge-jobs) for the chaos tests and the benchmark.

Talks to the backend's public API as the seeded Operator and Platform Admin, to Airflow's REST API as the backend's
Airflow user (read only), to the NSIPA Registry stub's control API, to docker compose, and to the DataBridge
database through `docker compose exec postgres psql` (counts only). Credentials are read from databridge-be/.env
and never printed.

Locations (environment variables, with defaults for the sibling checkout):
  DATABRIDGE_BE_DIR      ../databridge-be
  DATABRIDGE_JOBS_DIR    this repo
  DATABRIDGE_API         http://localhost:8000/api/v1
  DATABRIDGE_AIRFLOW     http://localhost:8080
  DATABRIDGE_STUB        http://localhost:8090
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass, field
from pathlib import Path

JOBS_DIR = Path(os.environ.get("DATABRIDGE_JOBS_DIR", Path(__file__).resolve().parents[1]))
BE_DIR = Path(os.environ.get("DATABRIDGE_BE_DIR", JOBS_DIR.parent / "databridge-be"))
FE_DIR = Path(os.environ.get("DATABRIDGE_FE_DIR", JOBS_DIR.parent / "databridge-fe"))
API = os.environ.get("DATABRIDGE_API", "http://localhost:8000/api/v1")
AIRFLOW = os.environ.get("DATABRIDGE_AIRFLOW", "http://localhost:8080")
STUB = os.environ.get("DATABRIDGE_STUB", "http://localhost:8090")
GENERATED = JOBS_DIR / "tests" / "data" / "generated"

FINAL = {"RECONCILED", "PARTIALLY_LOADED", "STOPPED", "REJECTED"}


def _env() -> dict:
    return dict(re.findall(r"^([A-Z_]+)=(.*)$", (BE_DIR / ".env").read_text(encoding="utf-8"), re.M))


# ---- HTTP -----------------------------------------------------------------------------------------------------

def http(method: str, url: str, token: str | None = None, body=None, raw: bytes | None = None, ctype: str | None = None,
         timeout: float = 120) -> tuple[int, bytes]:
    data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
    req = urllib.request.Request(url, data=data, method=method)
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    if data is not None:
        req.add_header("Content-Type", ctype or "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def wait_until(check, timeout: float, every: float = 2.0, what: str = "condition"):
    """Calls check() until it returns something truthy (connection errors count as not yet)."""
    t0 = time.time()
    last_error = None
    while time.time() - t0 < timeout:
        try:
            value = check()
            if value:
                return value
        except (OSError, urllib.error.URLError, ValueError, KeyError) as e:  # a service still starting
            last_error = e
        time.sleep(every)
    raise TimeoutError(f"{what} not reached in {timeout:.0f}s (last error: {type(last_error).__name__ if last_error else 'none'})")


class Api:
    """The backend's public API."""

    def __init__(self):
        self.env = _env()
        self._tokens: dict[str, tuple[str, float]] = {}

    def token(self, who: str) -> str:
        tok, at = self._tokens.get(who, ("", 0.0))
        if tok and time.time() - at < 240:
            return tok
        email, password = self.env[f"SEED_{who.upper()}_EMAIL"], self.env[f"SEED_{who.upper()}_PASSWORD"]
        s, b = http("POST", f"{API}/auth/login/", body={"email": email, "password": password}, timeout=30)
        if s != 200:
            raise RuntimeError(f"login as {who} failed: {s}")
        tok = json.loads(b)["access"]
        self._tokens[who] = (tok, time.time())
        return tok

    def call(self, method: str, path: str, who: str = "operator", body=None, **kw):
        s, b = http(method, f"{API}{path}", self.token(who), body=body, **kw)
        if s == 401:  # token rotated or the backend restarted with a new key: log in again once
            self._tokens.pop(who, None)
            s, b = http(method, f"{API}{path}", self.token(who), body=body, **kw)
        return s, (json.loads(b) if b and b[:1] in (b"{", b"[") else b)

    def healthy(self) -> bool:
        return http("GET", f"{API}/health/", timeout=5)[0] == 200

    def set_setting(self, key: str, value) -> None:
        s, b = self.call("PATCH", f"/settings/{key}/", "admin", body={"value": value, "reason": "benchmark and chaos tests"})
        if s != 200:
            raise RuntimeError(f"setting {key}: {s} {b}")

    def upload(self, path: Path, source: str = "nassco-nsr") -> str:
        boundary = uuid.uuid4().hex
        ctype = "text/csv" if path.suffix == ".csv" else "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        head = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"source\"\r\n\r\n{source}\r\n"
                f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{path.name}\"\r\n"
                f"Content-Type: {ctype}\r\n\r\n").encode()
        body = head + path.read_bytes() + f"\r\n--{boundary}--\r\n".encode()
        s, b = self.call("POST", "/uploads/", raw=body, ctype=f"multipart/form-data; boundary={boundary}", timeout=1800)
        if s != 201:
            raise RuntimeError(f"upload {path.name}: {s} {str(b)[:300]}")
        return b["batch"]["id"]

    def batch(self, batch_id: str) -> dict:
        s, b = self.call("GET", f"/batches/{batch_id}/")
        if s != 200:
            raise RuntimeError(f"batch {batch_id}: {s}")
        return b

    def approve(self, batch_id: str) -> dict:
        s, b = self.call("POST", f"/approvals/{batch_id}/", "admin", body={"decision": "APPROVE"})
        if s != 200:
            raise RuntimeError(f"approve {batch_id}: {s} {b}")
        return b

    def deliveries(self, batch_id: str) -> list[dict]:
        out, page = [], 1
        while True:
            s, b = self.call("GET", f"/deliveries/?batch={batch_id}&page={page}&page_size=100")
            out += b["results"]
            if page >= int(b.get("pages") or 1):
                return out
            page += 1

    def wait_status(self, batch_id: str, statuses: set[str], timeout: float, on_change=None) -> dict:
        last = None

        def check():
            nonlocal last
            b = self.batch(batch_id)
            if b["status"] != last:
                last = b["status"]
                if on_change:
                    on_change(b)
            return b if b["status"] in statuses else None

        return wait_until(check, timeout, 1.0, f"batch {batch_id[:8]} in {sorted(statuses)}")


class Airflow:
    """Airflow REST API v2, read only, as the backend's Airflow user."""

    def __init__(self):
        env = _env()
        self._user, self._password = env["AIRFLOW_USERNAME"], env["AIRFLOW_PASSWORD"]
        self._token, self._at = "", 0.0

    def _tok(self) -> str:
        if not self._token or time.time() - self._at > 600:
            s, b = http("POST", f"{AIRFLOW}/auth/token", body={"username": self._user, "password": self._password}, timeout=15)
            if s not in (200, 201):
                raise RuntimeError(f"airflow token: {s}")
            self._token, self._at = json.loads(b)["access_token"], time.time()
        return self._token

    def get(self, path: str):
        s, b = http("GET", f"{AIRFLOW}/api/v2{path}", self._tok(), timeout=30)
        if s == 401:
            self._token = ""
            s, b = http("GET", f"{AIRFLOW}/api/v2{path}", self._tok(), timeout=30)
        if s != 200:
            raise RuntimeError(f"airflow GET {path}: {s}")
        return json.loads(b)

    def healthy(self) -> bool:
        s, b = http("GET", f"{AIRFLOW}/api/v2/monitor/health", timeout=5)
        return s == 200 and json.loads(b)["scheduler"]["status"] == "healthy"

    def run(self, dag_id: str, run_id: str) -> dict | None:
        try:
            return self.get(f"/dags/{dag_id}/dagRuns/{run_id}")
        except RuntimeError:
            return None

    def runs(self, dag_id: str, contains: str = "") -> list[dict]:
        runs = self.get(f"/dags/{dag_id}/dagRuns?limit=100&order_by=-start_date")["dag_runs"]
        return [r for r in runs if contains in r["dag_run_id"]]

    def tasks(self, dag_id: str, run_id: str) -> list[dict]:
        return self.get(f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances?limit=1000")["task_instances"]

    def xcom(self, dag_id: str, run_id: str, task_id: str, map_index: int = -1):
        try:
            v = self.get(f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/xcomEntries/return_value"
                         f"?map_index={map_index}&deserialize=true&stringify=false")
            return v.get("value")
        except RuntimeError:
            return None


class Stub:
    def config(self, **changes) -> dict:
        s, b = http("POST", f"{STUB}/_stub/config", body=changes, timeout=10)
        return json.loads(b)

    def reset(self) -> None:
        http("POST", f"{STUB}/_stub/reset", body={}, timeout=10)

    def stats(self) -> dict:
        return json.loads(http("GET", f"{STUB}/_stub/stats", timeout=10)[1])

    def duplicates(self) -> list:
        return json.loads(http("GET", f"{STUB}/_stub/duplicates", timeout=10)[1])

    def received(self) -> list:
        return json.loads(http("GET", f"{STUB}/_stub/received", timeout=30)[1])


# ---- docker ---------------------------------------------------------------------------------------------------

def compose(project_dir: Path, *args: str, timeout: float = 900, check: bool = True, profile: str | None = None) -> str:
    cmd = ["docker", "compose"] + (["--profile", profile] if profile else []) + list(args)
    p = subprocess.run(cmd, cwd=project_dir, capture_output=True, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise RuntimeError(f"docker compose {' '.join(args)} in {project_dir.name}: {p.stderr[-800:]}")
    return p.stdout


def jobs(*args: str, **kw) -> str:
    return compose(JOBS_DIR, *args, profile="stub", **kw)


def be(*args: str, **kw) -> str:
    return compose(BE_DIR, *args, **kw)


def sql(query: str) -> list[list[str]]:
    """Rows of a read-only query on the DataBridge database (as its owner, inside the postgres container)."""
    out = be("exec", "-T", "postgres", "sh", "-c", f'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tA -F "|" -c "{query}"')
    return [line.split("|") for line in out.strip().splitlines() if line]


def scalar(query: str) -> int:
    rows = sql(query)
    return int(rows[0][0]) if rows and rows[0][0] else 0


def wait_stacks_healthy(api: Api, airflow: Airflow, timeout: float = 600) -> float:
    t0 = time.time()
    wait_until(api.healthy, timeout, 2, "backend health")
    wait_until(airflow.healthy, timeout, 2, "airflow scheduler health")
    wait_until(lambda: Stub().stats() is not None, timeout, 2, "stub")
    return time.time() - t0


@dataclass
class MemorySampler:
    """Peak memory of containers (docker stats), sampled in the background."""

    services: dict  # container name -> label
    every: float = 1.0
    peaks: dict = field(default_factory=dict)
    _stop: threading.Event = field(default_factory=threading.Event)

    def _sample(self):
        names = list(self.services)
        while not self._stop.is_set():
            p = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.MemUsage}}", *names],
                               capture_output=True, text=True, timeout=60)
            for line in p.stdout.splitlines():
                name, _, usage = line.partition("|")
                mb = _to_mb(usage.split("/")[0].strip())
                label = self.services.get(name, name)
                self.peaks[label] = max(self.peaks.get(label, 0.0), mb)
            self._stop.wait(self.every)

    def __enter__(self):
        self._thread = threading.Thread(target=self._sample, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join(timeout=90)


def _to_mb(text: str) -> float:
    m = re.match(r"([\d.]+)\s*([KMGT]?i?B)", text)
    if not m:
        return 0.0
    n, unit = float(m.group(1)), m.group(2)
    return n * {"B": 1 / 1048576, "KiB": 1 / 1024, "KB": 1 / 1000, "MiB": 1, "MB": 1, "GiB": 1024, "GB": 1000, "TiB": 1048576}[unit]


def container(project: str, service: str, index: int = 1) -> str:
    return f"{project}-{service}-{index}"


# ---- test files -------------------------------------------------------------------------------------------------

def make_csv(rows: int, seed: int) -> Path:
    """A synthetic file like the provided one: complete households (about 4.1 people), unique NINs. Cached by size+seed."""
    from tests.tools.make_test_files import columns, iter_rows, write_csv

    GENERATED.mkdir(parents=True, exist_ok=True)
    path = GENERATED / f"bench_{rows}_{seed}.csv"
    if not path.exists():
        households = max(1, round(rows * 243 / 1000))
        tmp = path.with_suffix(".tmp")
        write_csv(tmp, columns(), iter_rows(rows, households, seed, serial_base=1_000_000 + (seed % 30) * 250_000))
        tmp.replace(path)
    return path
