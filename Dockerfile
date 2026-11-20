FROM apache/airflow:2.9.3


USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        postgresql-client \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow
WORKDIR /opt/airflow

ARG AIRFLOW_VERSION=2.9.3

COPY --chown=airflow:airflow requirements.txt .
# constraints Airflow: версии общих библиотек берутся из официального набора,
# чтобы наши зависимости не ломали сам Airflow
RUN PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')" \
    && pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r requirements.txt \
       --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# Копируем dags и backend_parsing, greenplum
COPY --chown=airflow:airflow ./dags /opt/airflow/dags
COPY --chown=airflow:airflow ./backend_parsing /opt/airflow/backend_parsing
COPY --chown=airflow:airflow ./greenplum /opt/airflow/greenplum

ENV PYTHONPATH="/opt/airflow:/opt/airflow/backend_parsing:${PYTHONPATH}"


ENTRYPOINT ["/entrypoint"]
CMD ["celery", "worker"]
