# databridge-jobs: the official Airflow image, the libraries the DataBridge tasks need (requirements.txt), and the
# DataBridge code baked in (DAGs, plugins, task library, connectors): no git-sync, no mounted code in Kubernetes.
# Runs as the image's non-root `airflow` user (uid 50000). No secrets in the image: connections, keys and
# passwords come from the environment at run time (.dockerignore keeps .env files out of the build context).
#
#   docker build -t databridge-jobs .                       the Airflow image (the default, last stage)
#   docker build --target nsipa-stub -t nsipa-stub .        the NSIPA Registry stub, for local tests only
ARG AIRFLOW_BASE_IMAGE=apache/airflow:3.4.1

# ---- NSIPA Registry stub: local tests and demos only, never pushed (tools/nsipa_stub/README.md) -------------
FROM python:3.12-slim AS nsipa-stub
RUN useradd --system --uid 10003 stub && mkdir -p /opt/nsipa_stub/records && chown stub /opt/nsipa_stub/records
COPY tools/nsipa_stub/stub.py /opt/nsipa_stub/stub.py
USER 10003
ENV STUB_PORT=8090
EXPOSE 8090
HEALTHCHECK --interval=10s --timeout=5s --retries=5 \
  CMD ["python", "-c", "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8090/_stub/health', timeout=4).status == 200 else 1)"]
ENTRYPOINT ["python", "/opt/nsipa_stub/stub.py"]

# ---- Airflow with DataBridge (the default target) -----------------------------------------------------------
FROM ${AIRFLOW_BASE_IMAGE} AS airflow
COPY requirements.txt /tmp/databridge-requirements.txt
RUN pip install --no-cache-dir -r /tmp/databridge-requirements.txt

ENV PYTHONPATH=/opt/airflow/databridge
COPY --chown=airflow:0 dags /opt/airflow/dags
COPY --chown=airflow:0 plugins /opt/airflow/plugins
COPY --chown=airflow:0 databridge_tasks /opt/airflow/databridge/databridge_tasks
COPY --chown=airflow:0 connectors /opt/airflow/databridge/connectors
COPY --chown=airflow:0 --chmod=0755 docker/healthcheck.sh /opt/airflow/databridge/healthcheck.sh
COPY --chown=airflow:0 --chmod=0755 docker/bootstrap.sh /opt/airflow/databridge/bootstrap.sh
USER 50000
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=5 CMD ["/opt/airflow/databridge/healthcheck.sh"]
