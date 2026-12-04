"""Блок 2 (тестировщик): мастер проверок. Запуск после основного тракта cf_core_daily_flow."""
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule

from greenplum.check_results import CheckResult
from greenplum.qa_runner import core_flow_result, missing_blocks_results, replace_results

log = logging.getLogger(__name__)
ENV_FILE = "/opt/airflow/.env"
LAYERS = ["rdv", "idl"]
BLOCKS = [f"qa_{x}" for x in LAYERS]
# тяжёлые проверки (файлы heavy_*.sql) идут по субботам; для ручного запуска: conf {"heavy": true}
HEAVY_EXPR = ("{{ dag_run.conf.get('heavy', data_interval_end.in_timezone('Europe/Moscow').weekday() == 5)"
              " if dag_run.conf else data_interval_end.in_timezone('Europe/Moscow').weekday() == 5 }}")


def _core_state():
    from airflow.models import DagRun
    from airflow.utils import timezone
    runs = DagRun.find(dag_id="cf_core_daily_flow",
                       execution_start_date=timezone.utcnow() - timedelta(days=3))
    if not runs:
        return None
    return sorted(runs, key=lambda r: r.execution_date)[-1].state


def core_status(**context):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    conn = PostgresHook(postgres_conn_id="greenplum").get_conn()
    try:
        replace_results(conn, context["run_id"], "qa_master", [core_flow_result(_core_state())])
    finally:
        conn.close()


def send_summary(**context):
    import os
    from dotenv import load_dotenv
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from services.mail.mailer import format_check_summary, send_mail

    load_dotenv(ENV_FILE)
    run_id = context["run_id"]
    conn = PostgresHook(postgres_conn_id="greenplum").get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT block, check_name, status, severity, object_name, value, threshold, details "
                "FROM ops.check_result WHERE check_run_id = %s ORDER BY block, check_name", (run_id,))
            rows = cur.fetchall()
    finally:
        conn.close()
    results = [CheckResult(*r[1:]) for r in rows]
    results += missing_blocks_results({r[0] for r in rows}, BLOCKS)
    subject, body = format_check_summary(results, run_label=context["ds"])
    if not any(r.status != "PASS" for r in results) and os.environ.get("DQ_MAIL_ONLY_PROBLEMS") == "1":
        log.info("QA: проблем нет, письмо не отправляется (DQ_MAIL_ONLY_PROBLEMS=1)")
        return
    if not send_mail(subject, body):
        raise RuntimeError("Сводка проверок не отправлена по почте, см. лог выше")


with DAG(
    dag_id="cf_qa_master",
    description="Блок 2, тестировщик: wf_qa_rdv + wf_qa_idl, результаты в ops.check_result, сводка на почту",
    start_date=datetime(2026, 12, 1),
    schedule="0 8 * * *",  # через 2 часа после cf_core_daily_flow (06:00), оба в часовом поясе Airflow
    catchup=False,
    max_active_runs=1,
    tags=["qa", "ops"],
    default_args={"owner": "Master", "retries": 1, "retry_delay": timedelta(minutes=10)},
) as dag:
    core = PythonOperator(task_id="core_status", python_callable=core_status)
    triggers = [
        TriggerDagRunOperator(
            task_id=f"trigger_wf_qa_{layer}",
            trigger_dag_id=f"wf_qa_{layer}",
            conf={"source_run_id": "{{ run_id }}", "heavy": HEAVY_EXPR},
            reset_dag_run=True,
            wait_for_completion=True,
            poke_interval=30,
            allowed_states=["success"],
            failed_states=["failed"],
        )
        for layer in LAYERS
    ]
    summary = PythonOperator(task_id="send_summary", python_callable=send_summary,
                             trigger_rule=TriggerRule.ALL_DONE)
    [core, *triggers] >> summary
