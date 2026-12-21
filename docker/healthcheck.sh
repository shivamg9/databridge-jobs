#!/usr/bin/env bash
# Container health check for every Airflow component in this image: finds which one runs as the main process
# and asks it the way the official docker-compose template does. Exit 0 when healthy.
cmd="$(tr '\0' ' ' < /proc/1/cmdline)"
case "$cmd" in
  *api-server*)    exec curl --fail --silent --max-time 5 -o /dev/null http://localhost:8080/api/v2/monitor/health ;;
  *dag-processor*) exec airflow jobs check --job-type DagProcessorJob --local ;;
  *triggerer*)     exec airflow jobs check --job-type TriggererJob --local ;;
  *"celery worker"*)
    exec celery --app airflow.providers.celery.executors.celery_executor.app inspect ping -d "celery@${HOSTNAME}" ;;
  *scheduler*)     exec airflow jobs check --job-type SchedulerJob --local ;;
  *)               exit 0 ;;  # a one-off command (migrations, CLI): nothing long-running to check
esac
