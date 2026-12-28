FROM apache/airflow:3.4.1-python3.11

ARG AIRFLOW_CONSTRAINTS_URL=https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.11.txt

USER root
COPY --chown=airflow:root . /opt/airflow/repo

USER airflow
WORKDIR /opt/airflow/repo

RUN pip install --no-cache-dir \
    -r /opt/airflow/repo/requirements-airflow.txt \
    --constraint "${AIRFLOW_CONSTRAINTS_URL}"

ENV PYTHONPATH=/opt/airflow/repo
ENV AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/repo/orchestration/dags
ENV AIRFLOW__CORE__LOAD_EXAMPLES=False
