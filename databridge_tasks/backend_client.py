"""Client for the databridge-be internal API (/internal/v1/).

- Authenticates with the service token (never logged, never in repr or errors).
- Every request has a connect and a read timeout.
- Retries only on 5xx answers, with exponential backoff. A 4xx is the backend's decision and is raised at
  once (409: the status change is not allowed). Connection errors are raised too; the Airflow task retry
  handles them, and every internal write is safe to repeat.

The DAG-side factory `from_airflow()` reads the base URL and token from the Airflow connection
`databridge_backend` and the tuning values from Airflow Variables, each with a documented default.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any, Callable

import requests

log = logging.getLogger(__name__)

CONNECTION_ID = "databridge_backend"

# Airflow Variable -> default. Documented in README.md.
CLIENT_DEFAULTS: dict[str, float] = {
    "databridge_backend_connect_timeout_seconds": 5,
    "databridge_backend_read_timeout_seconds": 30,
    "databridge_backend_retries": 3,
    "databridge_backend_backoff_seconds": 1,
    "databridge_backend_max_backoff_seconds": 30,
}


class BackendError(Exception):
    def __init__(self, status: int, code: str, detail: str, method: str, path: str):
        super().__init__(f"{method} {path} -> {status} {code}: {detail}")
        self.status, self.code, self.detail = status, code, detail


class StatusNotAllowed(BackendError):
    """409: the batch transition table does not allow this change."""


class NotFound(BackendError):
    pass


@dataclass(frozen=True)
class ClientConfig:
    connect_timeout: float = CLIENT_DEFAULTS["databridge_backend_connect_timeout_seconds"]
    read_timeout: float = CLIENT_DEFAULTS["databridge_backend_read_timeout_seconds"]
    retries: int = int(CLIENT_DEFAULTS["databridge_backend_retries"])
    backoff_seconds: float = CLIENT_DEFAULTS["databridge_backend_backoff_seconds"]
    max_backoff_seconds: float = CLIENT_DEFAULTS["databridge_backend_max_backoff_seconds"]

    @classmethod
    def from_values(cls, get: Callable[[str, Any], Any]) -> "ClientConfig":
        v = {k: get(k, d) for k, d in CLIENT_DEFAULTS.items()}
        return cls(
            connect_timeout=float(v["databridge_backend_connect_timeout_seconds"]),
            read_timeout=float(v["databridge_backend_read_timeout_seconds"]),
            retries=int(v["databridge_backend_retries"]),
            backoff_seconds=float(v["databridge_backend_backoff_seconds"]),
            max_backoff_seconds=float(v["databridge_backend_max_backoff_seconds"]),
        )


class BackendClient:
    def __init__(self, base_url: str, token: str, config: ClientConfig | None = None, *,
                 session: requests.Session | None = None, sleep: Callable[[float], None] = time.sleep):
        if not base_url or not token:
            raise ValueError("The backend URL and service token are required.")
        self.base_url = base_url.rstrip("/")
        self._token = token
        self.config = config or ClientConfig()
        self._session = session or requests.Session()
        self._sleep = sleep

    def __repr__(self) -> str:
        return f"BackendClient(base_url={self.base_url!r})"

    # --- transport -------------------------------------------------------------------------------------
    def _backoff(self, attempt: int) -> float:
        return min(self.config.backoff_seconds * (2 ** attempt), self.config.max_backoff_seconds)

    def _request(self, method: str, path: str, body: dict | None = None) -> Any:
        url = f"{self.base_url}/{path.lstrip('/')}"
        headers = {"Authorization": f"Bearer {self._token}", "Accept": "application/json"}
        attempt = 0
        while True:
            response = self._session.request(method, url, json=body, headers=headers,
                                             timeout=(self.config.connect_timeout, self.config.read_timeout))
            if response.status_code >= 500 and attempt < self.config.retries:
                wait = self._backoff(attempt)
                log.warning("backend %s %s -> %s; retry %d/%d in %.1fs", method, path, response.status_code,
                            attempt + 1, self.config.retries, wait)
                self._sleep(wait)
                attempt += 1
                continue
            if response.status_code >= 400:
                self._raise(response, method, path)
            log.info("backend %s %s -> %s", method, path, response.status_code)
            if response.status_code == 204 or not response.content:
                return None
            return response.json()

    @staticmethod
    def _raise(response: requests.Response, method: str, path: str) -> None:
        try:
            data = response.json()
        except ValueError:
            data = {}
        code = str(data.get("code") or "error") if isinstance(data, dict) else "error"
        detail = str(data.get("detail") or response.reason) if isinstance(data, dict) else response.reason
        cls = {409: StatusNotAllowed, 404: NotFound}.get(response.status_code, BackendError)
        raise cls(response.status_code, code, detail, method, path)

    # --- calls -------------------------------------------------------------------------------------------
    def list_destinations(self) -> list[dict]:
        return self._request("GET", "destinations/")

    def get_settings(self) -> dict:
        return self._request("GET", "settings/")

    def get_mapping(self, source_code: str) -> dict:
        return self._request("GET", f"sources/{source_code}/mapping/")

    def get_batch_mapping(self, batch_id: str) -> dict:
        return self._request("GET", f"batches/{batch_id}/mapping/")

    def get_batch(self, batch_id: str) -> dict:
        return self._request("GET", f"batches/{batch_id}/")

    def change_status(self, batch_id: str, to: str, *, reason: str = "", stage_counts: dict | None = None,
                      detail: dict | None = None) -> dict:
        """Ask the backend to change a batch status. Repeating the current status is a no-op (changed=False)."""
        return self._request("POST", f"batches/{batch_id}/status/",
                             {"to": to, "reason": reason, "stage_counts": stage_counts or {}, "detail": detail or {}})

    def report_stage(self, batch_id: str, stage: str, counts: dict) -> None:
        self._request("POST", f"batches/{batch_id}/stage-report/", {"stage": stage, "counts": counts})

    def get_checkpoint(self, batch_id: str, step: str) -> int:
        return int(self._request("GET", f"batches/{batch_id}/checkpoints/{step}/")["last_chunk_done"])

    def get_checkpoint_detail(self, batch_id: str, step: str) -> tuple[int, dict]:
        """(last_chunk_done, detail): -1 and {} when the step has not saved one yet."""
        cp = self._request("GET", f"batches/{batch_id}/checkpoints/{step}/")
        return int(cp["last_chunk_done"]), cp.get("detail") or {}

    def save_checkpoint(self, batch_id: str, step: str, last_chunk_done: int, detail: dict | None = None) -> None:
        self._request("PUT", f"batches/{batch_id}/checkpoints/{step}/",
                      {"last_chunk_done": last_chunk_done, "detail": detail or {}})

    def update_job_run(self, run_id: str, **fields: Any) -> dict:
        return self._request("PATCH", f"job-runs/{run_id}/", fields)

    def get_batch_hash(self, batch_id: str) -> dict:
        """{stored, current, households, matches}: the hash stored when the batch was checked and the one now."""
        return self._request("GET", f"batches/{batch_id}/batch-hash/")

    # ---- deliveries (control.nsr_delivery) ---------------------------------------------------------------------
    def store_deliveries(self, batch_id: str, destination_id: int, deliveries: list[dict]) -> list[dict]:
        """Store the packed deliveries once; a repeat with the same households returns what is stored."""
        return self._request("PUT", f"batches/{batch_id}/deliveries/", {"destination": destination_id, "deliveries": deliveries})

    def list_deliveries(self, batch_id: str, *, light: bool = False, status: str = "") -> list[dict]:
        """light: id, seq, status and counts only (no households). status: comma-separated filter."""
        query = "&".join(q for q in ("light=true" if light else "", f"status={status}" if status else "") if q)
        return self._request("GET", f"batches/{batch_id}/deliveries/" + (f"?{query}" if query else ""))

    def delivery_summary(self, batch_id: str) -> dict:
        """Deliveries and people by status, and the deliveries not received (for reconciliation)."""
        return self._request("GET", f"batches/{batch_id}/deliveries/summary/")

    def get_delivery(self, delivery_id: str) -> dict:
        return self._request("GET", f"deliveries/{delivery_id}/")

    def attempt_start(self, delivery_id: str) -> dict:
        """SENDING, recorded before the request leaves. StatusNotAllowed (409) if it may not be sent now."""
        return self._request("POST", f"deliveries/{delivery_id}/attempt-start/")

    def attempt_result(self, delivery_id: str, **result: Any) -> dict:
        return self._request("POST", f"deliveries/{delivery_id}/attempt-result/", result)

    def close_delivery(self, delivery_id: str) -> dict:
        return self._request("POST", f"deliveries/{delivery_id}/close/")

    # ---- scheduled operations ---------------------------------------------------------------------------------
    def retention_due(self, limit: int) -> dict:
        """{landing|rejects|staging: {days, batches}}: ended batches past their retention, not purged yet."""
        return self._request("GET", f"retention/due/?limit={int(limit)}")

    def report_purged(self, batch_id: str, what: str, rows: int) -> dict:
        return self._request("POST", f"batches/{batch_id}/purged/", {"what": what, "rows": int(rows)})

    def purge_files(self, limit: int) -> dict:
        """The backend deletes the due files (only it writes the file store)."""
        return self._request("POST", "retention/files/", {"limit": int(limit)})

    def auto_retry(self, max_rounds: int, limit: int) -> list[dict]:
        """Queue the DELIVERY_FAILED deliveries that never reached the destination; returns them."""
        return self._request("POST", "deliveries/auto-retry/", {"max_rounds": int(max_rounds), "limit": int(limit)})["deliveries"]

    def reconcile_load_triggers(self) -> dict:
        """Ask the backend to start cct_load for approved batches whose trigger never got through."""
        return self._request("POST", "load-triggers/reconcile/")


def from_airflow() -> BackendClient:
    """Build a client inside an Airflow task: connection `databridge_backend`, tuning from Variables."""
    try:
        from airflow.sdk import BaseHook, Variable
    except ImportError:  # pragma: no cover - older import path
        from airflow.hooks.base import BaseHook  # type: ignore
        from airflow.models import Variable  # type: ignore

    conn = BaseHook.get_connection(CONNECTION_ID)
    extra = conn.extra_dejson or {}
    scheme = extra.get("scheme", "http")
    port = f":{conn.port}" if conn.port else ""
    base_path = extra.get("base_path", "/internal/v1")
    base_url = f"{scheme}://{conn.host}{port}{base_path}"

    def get(key: str, default: Any) -> Any:
        return Variable.get(key, default=default)

    return BackendClient(base_url, conn.password, ClientConfig.from_values(get))
