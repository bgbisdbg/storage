"""Фабрика дочерних потоков тестировщика (airflow DAG): wf_qa_rdv и wf_qa_idl. Тесты лежат в qa/<слой>/*.sql."""
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from greenplum.qa_runner import replace_results, run_layer

log = logging.getLogger(__name__)


def _run(layer, **context):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    conf = context["dag_run"].conf or {}
    run_id = conf.get("source_run_id") or context["run_id"]
    heavy = str(conf.get("heavy", "")).lower() in ("true", "1")
    conn = PostgresHook(postgres_conn_id="greenplum").get_conn()
    try:
        results = run_layer(conn, layer, heavy=heavy)
        n = replace_results(conn, run_id, f"qa_{layer}", results)
    finally:
        conn.close()
    log.info("QA %s: сохранено проверок: %s (run_id=%s, heavy=%s)", layer, n, run_id, heavy)


def build_qa_dag(layer):
    with DAG(
        dag_id=f"wf_qa_{layer}",
        description=f"Блок 2, тестировщик: SQL-тесты слоя {layer}, результаты в ops.check_result",
        start_date=datetime(2026, 12, 1),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        tags=["qa", "ops", layer],
        default_args={"owner": "Master", "retries": 1, "retry_delay": timedelta(minutes=5)},
    ) as dag:
        PythonOperator(task_id="run_sql_tests", python_callable=_run, op_kwargs={"layer": layer})
    return dag
