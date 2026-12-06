# The tag carries both the Airflow release and the Python pin (.python-version).
FROM apache/airflow:3.4.0-python3.13

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc libpq-dev \
    && rm -rf /var/lib/apt/lists/*
USER airflow

COPY pyproject.toml .
# Hold Airflow at the image's release; the range in pyproject.toml would let pip move it.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" .

COPY dags/ /opt/airflow/dags/
COPY plugins/ /opt/airflow/plugins/
