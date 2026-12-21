#!/usr/bin/env bash
# One-time Airflow set-up for DataBridge, safe to run on every install and upgrade (each step is idempotent).
# Kubernetes runs it in the Airflow chart's migration Job, right after `airflow db migrate`
# (databridge-deploy/jobs/values.yaml). Never prints a password.
#
#   NSIPA_REGISTRY_POOL_SLOTS       required: slots of the pool nsipa_registry (parallel sends to the NSIPA Registry)
#   AIRFLOW_ADMIN_USERNAME          the Airflow UI admin (default airflow); created when AIRFLOW_ADMIN_PASSWORD is set
#   AIRFLOW_ADMIN_PASSWORD
#   AIRFLOW_BACKEND_API_USERNAME    databridge-be's Airflow user (default databridge-be, role User): it starts the
#   AIRFLOW_BACKEND_API_PASSWORD    DAG runs through the REST API; required
#
# The DAGs that send (cct_load, cct_retry, cct_send_retry, cct_trigger_reconciler) start paused because their
# files say so (is_paused_upon_creation=True); nothing here unpauses a DAG.
set -euo pipefail

: "${NSIPA_REGISTRY_POOL_SLOTS:?set NSIPA_REGISTRY_POOL_SLOTS}"
: "${AIRFLOW_BACKEND_API_PASSWORD:?set AIRFLOW_BACKEND_API_PASSWORD}"
api_user="${AIRFLOW_BACKEND_API_USERNAME:-databridge-be}"
admin_user="${AIRFLOW_ADMIN_USERNAME:-airflow}"

users="$(airflow users list -o plain 2>/dev/null | awk 'NR>1 {print $2}')"

create_user() {  # username role password first last email
  if grep -qxF -- "$1" <<<"$users"; then
    echo "airflow user $1: already there"
  else
    airflow users create --username "$1" --role "$2" --password "$3" --firstname "$4" --lastname "$5" --email "$6" >/dev/null
    echo "airflow user $1 ($2): created"
  fi
}

if [ -n "${AIRFLOW_ADMIN_PASSWORD:-}" ]; then
  create_user "$admin_user" Admin "$AIRFLOW_ADMIN_PASSWORD" Airflow Admin "${admin_user}@localhost"
else
  echo "airflow user $admin_user: skipped, AIRFLOW_ADMIN_PASSWORD is not set"
fi
create_user "$api_user" User "$AIRFLOW_BACKEND_API_PASSWORD" DataBridge Backend "${api_user}@localhost"

airflow pools set nsipa_registry "$NSIPA_REGISTRY_POOL_SLOTS" "Parallel sends to the NSIPA Registry" >/dev/null
echo "pool nsipa_registry: $NSIPA_REGISTRY_POOL_SLOTS slots"
