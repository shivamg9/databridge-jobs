"""Re-run the failed tasks of one DAG run, as an operator would from the Airflow UI ("Clear" with "only failed").

    .venv/Scripts/python -m tests.tools.clear_failed cct_load cct_load__<batch_id>

Uses the Airflow admin from this repo's .env (_AIRFLOW_WWW_USER_USERNAME / _PASSWORD); prints no secret.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

from tests.stack import AIRFLOW, JOBS_DIR, http


def admin_token() -> str:
    env = dict(re.findall(r"^([A-Z_]+)=(.*)$", (Path(JOBS_DIR) / ".env").read_text(encoding="utf-8"), re.M))
    s, b = http("POST", f"{AIRFLOW}/auth/token", body={"username": env.get("_AIRFLOW_WWW_USER_USERNAME", "airflow"),
                                                      "password": env["_AIRFLOW_WWW_USER_PASSWORD"]}, timeout=15)
    if s not in (200, 201):
        raise RuntimeError(f"airflow admin token: {s}")
    return json.loads(b)["access_token"]


def clear_failed(dag_id: str, run_id: str) -> list[str]:
    s, b = http("POST", f"{AIRFLOW}/api/v2/dags/{dag_id}/clearTaskInstances", admin_token(),
                body={"dry_run": False, "dag_run_id": run_id, "only_failed": True, "include_downstream": True,
                      "reset_dag_runs": True}, timeout=60)
    if s != 200:
        raise RuntimeError(f"clear {dag_id} {run_id}: {s} {b[:300]}")
    return [t["task_id"] for t in json.loads(b).get("task_instances", [])]


if __name__ == "__main__":
    print("cleared:", clear_failed(sys.argv[1], sys.argv[2]))
