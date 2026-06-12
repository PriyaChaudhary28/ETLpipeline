# ============================================================
# Dockerfile — extends the official Apache Airflow 2.8.0 image
# ============================================================
# Build context: etl_pipeline/  (docker-compose sets context: ..)
# All COPY paths below are relative to the etl_pipeline/ directory.
# ============================================================

FROM apache/airflow:2.8.0

# Switch to root for system-level package installation
USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        gcc \
        python3-dev \
        libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# Back to the airflow user for all pip operations
USER airflow

# Copy requirements first — Docker layer cache means this layer only rebuilds
# when requirements.txt changes, not on every code change.
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Copy pipeline source code into the Airflow home directory.
# The PYTHONPATH in docker-compose is set to /opt/airflow so that
# `from tasks.extract import extract` resolves correctly at runtime.
COPY dags/   /opt/airflow/dags/
COPY tasks/  /opt/airflow/tasks/
COPY utils/  /opt/airflow/utils/
COPY config/ /opt/airflow/config/
COPY sql/    /opt/airflow/sql/
