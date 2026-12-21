"""DAG import check: every DAG file in dags/ loads without an error, and the CCT DataBridge DAGs are all there.

Runs inside the Airflow image, where the DAGs and code are baked in; only tools/ is mounted (CI does this):

    docker run --rm -e AIRFLOW__CORE__LOAD_EXAMPLES=false \
      -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow.db \
      -v "$PWD/tools:/opt/airflow/databridge/tools" \
      databridge-airflow:ci bash -c "airflow db migrate >/dev/null && python /opt/airflow/databridge/tools/check_dags.py"

Exit code 0 when every file imports, every expected DAG is found and the send DAGs start paused; 1 otherwise.
"""

from __future__ import annotations

import sys

EXPECTED = {"cct_ingest", "cct_load", "cct_retry", "cct_retention", "cct_send_retry", "cct_trigger_reconciler"}
# The DAGs that send to a destination start paused in a new installation; the others start unpaused.
PAUSED_AT_CREATION = {"cct_load", "cct_retry", "cct_send_retry", "cct_trigger_reconciler"}


DAGS = "/opt/airflow/dags"


def main() -> int:
    sys.path.insert(0, DAGS)  # as Airflow's DAG processor does: dags/common is imported as `common`
    try:
        from airflow.dag_processing.dagbag import DagBag
    except ImportError:  # older layout
        from airflow.models.dagbag import DagBag

    bag = DagBag(dag_folder=DAGS)  # examples are off (AIRFLOW__CORE__LOAD_EXAMPLES=false)
    for path, err in sorted(bag.import_errors.items()):
        print(f"IMPORT ERROR {path}:\n{err}")
    found = set(bag.dag_ids)
    missing = sorted(EXPECTED - found)
    print(f"DAGs loaded: {', '.join(sorted(found))}")
    if missing:
        print(f"MISSING: {', '.join(missing)}")
    wrong = sorted(d for d in EXPECTED & found if bool(bag.dags[d].is_paused_upon_creation) != (d in PAUSED_AT_CREATION))
    if wrong:
        print(f"WRONG is_paused_upon_creation: {', '.join(wrong)}")
    ok = not bag.import_errors and not missing and not wrong
    print("DAG import check:", "passed" if ok else "FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
