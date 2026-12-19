"""hello_backend: checks that the jobs engine can reach databridge-be through the internal API.

1. Reads the destination list.
2. Asks for a status change on the connection-test batch (RECEIVED -> LANDED) and saves a checkpoint.

Safe to run twice: on a second run the batch is already LANDED, so the backend answers changed=false.
The test batch ID comes from the run parameter `batch_id`, defaulting to the Airflow Variable
`hello_backend_batch_id` (seeded by databridge-be from HELLO_BACKEND_BATCH_ID).
"""

from __future__ import annotations

import logging

from airflow.sdk import Param, dag, get_current_context, task

from common.defaults import build_default_args, variable

log = logging.getLogger(__name__)


@dag(
    dag_id="hello_backend",
    description="Reads destinations and changes a test batch status through the backend internal API.",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    default_args=build_default_args(),
    params={"batch_id": Param(variable("hello_backend_batch_id", ""), type="string", description="Connection-test batch ID")},
    tags=["databridge", "cct", "connectivity"],
)
def hello_backend():
    @task
    def read_destinations() -> list[str]:
        from databridge_tasks.backend_client import from_airflow

        names = [d["name"] for d in from_airflow().list_destinations()]
        log.info("backend returned %d destination(s): %s", len(names), ", ".join(names))
        if not names:
            raise RuntimeError("The backend returned no enabled destination.")
        return names

    @task
    def change_test_batch_status(destinations: list[str]) -> dict:
        from databridge_tasks.backend_client import from_airflow

        batch_id = get_current_context()["params"]["batch_id"]
        if not batch_id:
            raise ValueError("Set the batch_id parameter or the hello_backend_batch_id Variable.")
        client = from_airflow()
        result = client.change_status(batch_id, "LANDED", reason="hello_backend connection test",
                                      detail={"destinations_seen": len(destinations)})
        client.save_checkpoint(batch_id, "hello", 0, {"note": "hello_backend"})
        log.info("status change on %s: %s -> LANDED (changed=%s)", batch_id, result["from_status"], result["changed"])
        return {"batch_id": batch_id, "changed": result["changed"], "status": result["batch"]["status"]}

    change_test_batch_status(read_destinations())


hello_backend()
