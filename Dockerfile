# The official Airflow image plus the libraries the DataBridge tasks need (requirements.txt).
ARG AIRFLOW_BASE_IMAGE=apache/airflow:3.4.1
FROM ${AIRFLOW_BASE_IMAGE}
COPY requirements.txt /tmp/databridge-requirements.txt
RUN pip install --no-cache-dir -r /tmp/databridge-requirements.txt
