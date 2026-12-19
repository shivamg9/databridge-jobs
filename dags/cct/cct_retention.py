"""cct_retention: nightly, remove landing, staging and rejects rows, and stored files, past their retention.

The retention periods are backend business settings (landing_retention_days, staging_retention_days,
rejects_retention_days, file_retention_days; edited in Settings and audited). The backend lists the ended batches
(RECONCILED, REJECTED, STOPPED) that are due; this DAG deletes their rows page by page and reports each store; the
backend deletes the files. control and loaded are never purged. Safe to repeat: a cut-short purge is finished next run.

Schedule: Airflow Variable databridge_retention_schedule (default 02:00 every night).
"""

from __future__ import annotations

import logging

import pendulum
from airflow.sdk import dag, task

from common.defaults import build_default_args, ops_setting, schedule_setting

log = logging.getLogger(__name__)


@dag(
    dag_id="cct_retention",
    description="Remove landing, staging and rejects rows and stored files past their retention settings.",
    schedule=schedule_setting("databridge_retention_schedule"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args=build_default_args(),
    tags=["databridge", "cct", "operations"],
)
def cct_retention():
    @task
    def purge() -> dict:
        from databridge_tasks.backend_client import from_airflow
        from databridge_tasks.operations import retention
        from databridge_tasks.stores import db_engine

        return retention(from_airflow(), db_engine(), limit=ops_setting("databridge_retention_batch_limit"),
                         delete_rows=ops_setting("databridge_retention_delete_rows"))

    purge()


cct_retention()
