"""Shared DAG defaults: retries, exponential backoff and timeouts, all from Airflow Variables.

Each value has a documented default (below and in README.md). Set an Airflow Variable, or the
environment variable AIRFLOW_VAR_<NAME>, to change it. No DAG sets these numbers itself.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Callable

# Airflow Variable -> default.
DAG_DEFAULTS: dict[str, Any] = {
    "databridge_dag_retries": 3,
    "databridge_dag_retry_delay_seconds": 30,
    "databridge_dag_max_retry_delay_seconds": 600,
    "databridge_dag_execution_timeout_minutes": 60,
    "databridge_dag_owner": "databridge",
}


def _airflow_get(key: str, default: Any) -> Any:
    try:
        from airflow.sdk import Variable
    except ImportError:  # pragma: no cover
        from airflow.models import Variable  # type: ignore
    try:
        return Variable.get(key, default=default)
    except Exception:  # noqa: BLE001 - metadata DB unreachable while parsing: use the default
        return default


def _failure_alert(context) -> None:
    from common.alerts import task_failure_alert

    task_failure_alert(context)


def build_default_args(get: Callable[[str, Any], Any] = _airflow_get, **overrides: Any) -> dict[str, Any]:
    v = {k: get(k, d) for k, d in DAG_DEFAULTS.items()}
    args: dict[str, Any] = {
        "owner": str(v["databridge_dag_owner"]),
        "retries": int(v["databridge_dag_retries"]),
        "retry_delay": timedelta(seconds=float(v["databridge_dag_retry_delay_seconds"])),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(seconds=float(v["databridge_dag_max_retry_delay_seconds"])),
        "execution_timeout": timedelta(minutes=float(v["databridge_dag_execution_timeout_minutes"])),
        # Called once, when the last try fails: an ERROR log line and the optional webhook (common/alerts.py).
        "on_failure_callback": _failure_alert,
    }
    args.update(overrides)
    return args


def variable(key: str, default: Any, get: Callable[[str, Any], Any] = _airflow_get) -> Any:
    """Read one Airflow Variable with a default."""
    return get(key, default)


# Ingest reader limits and task concurrency (Airflow Variables -> default). Business numbers such as chunk_rows,
# transform_parallelism and hold_threshold_pct are backend settings, read at run time.
INGEST_DEFAULTS: dict[str, Any] = {
    "databridge_ingest_max_field_bytes": 1048576,  # largest single CSV cell
    "databridge_ingest_copy_chunk_bytes": 1048576,  # piece size when reading a stored file
    "databridge_ingest_max_active_runs": 8,  # cct_ingest runs at the same time
    "databridge_transform_max_active_tis": 16,  # upper bound on check parts running at once in one run
}


def ingest_setting(key: str, get: Callable[[str, Any], Any] = _airflow_get) -> int:
    return int(get(key, INGEST_DEFAULTS[key]))


# Schedules (Airflow Variables -> default, cron expressions).
SCHEDULE_DEFAULTS: dict[str, str] = {
    # How often approved batches whose cct_load trigger never got through are handed to Airflow again.
    "databridge_trigger_reconciler_schedule": "*/5 * * * *",
    # Retention: landing, staging and rejects rows and stored files past their retention settings.
    "databridge_retention_schedule": "0 2 * * *",
    # Deliveries that failed before they reached the destination are sent again.
    "databridge_send_retry_schedule": "*/5 * * * *",
}


def schedule_setting(key: str, get: Callable[[str, Any], Any] = _airflow_get) -> str:
    return str(get(key, SCHEDULE_DEFAULTS[key]))


# Load (cct_load, cct_retry): task concurrency (Airflow Variables -> default). How fast and how many messages go to a
# destination at once is the destination's own config plus its Airflow pool (one pool per connector type, named after
# it, sized in airflow-init from <TYPE>_POOL_SLOTS, default 4).
LOAD_DEFAULTS: dict[str, Any] = {
    "databridge_load_max_active_runs": 8,  # cct_load runs at the same time
    "databridge_send_max_parts": 16,  # most mapped send tasks in one run; more deliveries are grouped into these
    "databridge_retry_max_active_runs": 4,  # cct_retry runs ("Send again manually", "Mark as received") at once
    "databridge_pack_page_households": 2500,  # households read, packed, stored and checkpointed together by pack
}


def load_setting(key: str, get: Callable[[str, Any], Any] = _airflow_get) -> int:
    return int(get(key, LOAD_DEFAULTS[key]))


# Operations DAGs (Airflow Variables -> default). The retention periods themselves are backend business settings.
OPS_DEFAULTS: dict[str, Any] = {
    "databridge_retention_batch_limit": 100,  # batches purged per store in one run (the rest go next run)
    "databridge_retention_delete_rows": 5000,  # rows deleted per transaction
    "databridge_send_retry_max_rounds": 3,  # times one delivery is sent again automatically
    "databridge_send_retry_limit": 200,  # deliveries queued in one run
}


def ops_setting(key: str, get: Callable[[str, Any], Any] = _airflow_get) -> int:
    return int(get(key, OPS_DEFAULTS[key]))


# Celery queues (Airflow Variables -> default), to scale out (docs/performance.md, "Scaling out"): CPU-bound check
# parts and registry-bound send parts can go to separate workers (`airflow celery worker -q <queue>`). "default" is
# Airflow's default queue, which every worker listens to.
QUEUE_DEFAULTS: dict[str, str] = {
    "databridge_transform_queue": "default",
    "databridge_send_queue": "default",
}


def queue_setting(key: str, get: Callable[[str, Any], Any] = _airflow_get) -> str:
    return str(get(key, QUEUE_DEFAULTS[key]) or QUEUE_DEFAULTS[key])


def with_peak_memory(result):
    """Adds the task process's peak resident memory (MB) to a task result, for the benchmark (docs/performance.md)."""
    try:
        import resource

        peak = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)  # KiB on Linux
    except (ImportError, OSError):  # pragma: no cover - not on Linux
        return result
    if isinstance(result, dict):
        return {**result, "peak_rss_mb": peak}
    return result
