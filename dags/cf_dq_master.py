"""Блок 2 (тестировщик): технические проверки данных. Запуск после основного тракта cf_core_daily_flow."""
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from greenplum.check_results import CheckResult, save_results
from greenplum.dq_checks import CHECKS, core_flow_result, run_sql_checks

log = logging.getLogger(__name__)
BLOCK = "dq"
ENV_FILE = "/opt/airflow/.env"


def _core_state():
    from airflow.models import DagRun
    from airflow.utils import timezone
    runs = DagRun.find(dag_id="cf_core_daily_flow",
                       execution_start_date=timezone.utcnow() - timedelta(days=3))
    if not runs:
        return None
    return sorted(runs, key=lambda r: r.execution_date)[-1].state


def run_checks(**context):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    run_id = context["run_id"]
    conn = PostgresHook(postgres_conn_id="greenplum").get_conn()
    try:
        results = [core_flow_result(_core_state())] + run_sql_checks(conn, CHECKS)
        n = save_results(conn, run_id, BLOCK, results)
    finally:
        conn.close()
    log.info("DQ: сохранено проверок: %s (run_id=%s)", n, run_id)
    return run_id


def send_summary(**context):
    import os
    from dotenv import load_dotenv
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from services.mail.mailer import format_check_summary, send_mail

    load_dotenv(ENV_FILE)
    run_id = context["ti"].xcom_pull(task_ids="run_checks")
    conn = PostgresHook(postgres_conn_id="greenplum").get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT check_name, status, severity, object_name, value, threshold, details "
                "FROM ops.check_result WHERE check_run_id = %s AND block = %s", (run_id, BLOCK))
            results = [CheckResult(*row) for row in cur.fetchall()]
    finally:
        conn.close()
    subject, body = format_check_summary(results, run_label=context["ds"])
    problems = any(r.status != "PASS" for r in results)
    if not problems and os.environ.get("DQ_MAIL_ONLY_PROBLEMS") == "1":
        log.info("DQ: проблем нет, письмо не отправляется (DQ_MAIL_ONLY_PROBLEMS=1)")
        return
    if not send_mail(subject, body):
        raise RuntimeError("Сводка проверок не отправлена по почте, см. лог выше")


with DAG(
    dag_id="cf_dq_master",
    description="Блок 2, тестировщик: проверки слоя idl, результаты в ops.check_result, сводка на почту",
    start_date=datetime(2026, 12, 1),
    schedule="0 8 * * *",  # через 2 часа после cf_core_daily_flow (06:00)
    catchup=False,
    max_active_runs=1,
    tags=["dq", "ops"],
    default_args={"owner": "Master", "retries": 1, "retry_delay": timedelta(minutes=10)},
) as dag:
    checks = PythonOperator(task_id="run_checks", python_callable=run_checks)
    summary = PythonOperator(task_id="send_summary", python_callable=send_summary)
    checks >> summary
