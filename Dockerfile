FROM apache/airflow:2.9.3


USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        postgresql-client \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow
WORKDIR /opt/airflow

COPY --chown=airflow:airflow requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

# Копируем dags и backend_parsing, greenplum
COPY --chown=airflow:airflow ./dags /opt/airflow/dags
COPY --chown=airflow:airflow ./backend_parsing /opt/airflow/backend_parsing
COPY --chown=airflow:airflow ./greenplum /opt/airflow/greenplum

ENV PYTHONPATH="/opt/airflow:/opt/airflow/backend_parsing:${PYTHONPATH}"


ENTRYPOINT ["/entrypoint"]
CMD ["celery", "worker"]