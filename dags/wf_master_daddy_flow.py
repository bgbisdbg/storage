from datetime import datetime, timedelta
import time

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.weekday import BranchDayOfWeekOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from backend_parsing.kafka.kafka_conf import KafkaMetods
from flow_conf import Flow_metods
from greenplum.bdm_analyst import run

default_args = {
    "owner": "Master",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

flow_methods = Flow_metods()
kafka_metods = KafkaMetods()

WEEKLY_DAY = "Saturday"  # день недельных загрузок (дивиденды, тикеры облигаций)


def check_db():
    return flow_methods.check_db_connection()


def chek_kafka():
    return flow_methods.check_kafka_connection()


def check_greenplum():
    return flow_methods.check_greenplum_connection()


def end_task(**context):
    return flow_methods.end_task(**context)


def trigger(dag_id: str, task_id: str | None = None) -> TriggerDagRunOperator:
    """Запуск дочернего DAG с ожиданием завершения."""
    return TriggerDagRunOperator(
        task_id=task_id or f"trigger_{dag_id}",
        trigger_dag_id=dag_id,
        conf={
            "source_dag_id": "{{ dag.dag_id }}",
            "source_run_id": "{{ run_id }}",
            "tradedate": "{{ ds }}",
        },
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )


def weekly(group_id: str, dag_id: str) -> TaskGroup:
    """Подгруппа: по субботам запускаем DAG, в остальные дни — skip."""
    with TaskGroup(group_id=group_id) as tg:
        run = trigger(dag_id)
        skip = EmptyOperator(task_id="skip")
        check_day = BranchDayOfWeekOperator(
            task_id="check_day",
            week_day=WEEKLY_DAY,
            use_task_logical_date=True,
            # внутри TaskGroup task_id получает префикс группы
            follow_task_ids_if_true=run.task_id,
            follow_task_ids_if_false=skip.task_id,
        )
        check_day >> [run, skip]
    return tg


def join(task_id: str) -> EmptyOperator:
    """Точка схождения после веток: не пропускается, если одна из веток skipped."""
    return EmptyOperator(task_id=task_id, trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)

def bdm_report(**context):
    from greenplum.bdm_analyst import run as run_bdm_report
    return run_bdm_report(**context)

with DAG(
        dag_id='wf_master_daddy_flow',
        description="Мастер-оркестратор: MOEX -> Postgres/Kafka -> Greenplum -> links/bridge -> IDL",
        start_date=datetime(2026, 10, 1),
        schedule="0 6 * * *",  # каждый день в 06:00
        catchup=False,
        max_active_runs=1,
        tags=["master", "all", "moex"],
        default_args=default_args,
        template_searchpath=['/opt/airflow/backend_parsing/sql_csripts'],
) as dag:

    start_run_dag = PythonOperator(
        task_id='start_dag',
        python_callable=lambda: time.sleep(3)
    )

    # 1) Проверки соединений
    with TaskGroup(group_id="checks", tooltip="Проверка Postgres, Kafka, Greenplum") as checks:
        [
            PythonOperator(task_id='chek_connection_db', python_callable=check_db),
            PythonOperator(task_id='chek_connection_kafka', python_callable=chek_kafka),
            PythonOperator(task_id='check_connection_greenplum', python_callable=check_greenplum),
        ]

    # 2) MOEX -> Postgres -> Kafka
    with TaskGroup(group_id="moex_to_kafka", tooltip="Загрузка с MOEX в Postgres и Kafka") as moex_to_kafka:
        stocks = trigger("wf_loading_stocks_kafka_dag")
        bonds = trigger("wf_loading_bonds_kafka_dag")
        dividends = weekly("dividends", "wf_loading_dividends_kafka_dag")
        tickers_bonds = weekly("tickers_bonds", "wf_loading_tickers_bonds")

        [stocks, bonds, dividends, tickers_bonds] >> join("moex_loads_done")

    # 3) Kafka -> Greenplum (hub/sat)
    with TaskGroup(group_id="kafka_to_greenplum", tooltip="Загрузка hub/sat в Greenplum") as kafka_to_greenplum:
        gp_stocks = trigger("wf_kafka_gp_hub_sat_stocks")
        gp_bonds = trigger("wf_kafka_gp_hub_sat_bonds")
        gp_dividends = weekly("dividends", "wf_kafka_gp_hub_sat_dividend")
        gp_tickers = weekly("tickers", "wf_kafka_gp_hub_sat_tikers")

        [gp_stocks, gp_bonds, gp_dividends, gp_tickers] >> join("gp_loads_done")

    # 4) Связи и bridge
    with TaskGroup(group_id="links", tooltip="Обновление link/bridge") as links:
        trigger("wf_update_link_bbridge_dag")

    # 5) Слой IDL: признаки, кривая ОФЗ, сигналы, цели
    with TaskGroup(group_id="idl", tooltip="Пересчёт слоя IDL в Greenplum") as idl:
        trigger("wf_loading_idl_dag")

        # 6) BDM: создать view и получить выводы аналитика
    with TaskGroup(group_id="bdm", tooltip="BDM-view и анализ GigaChat") as bdm:
        create_bdm = SQLExecuteQueryOperator(
            task_id="create_bdm_views",
            conn_id="greenplum",
            sql="bdm.sql",
        )
        analyst = PythonOperator(
            task_id="gigachat_analyst",
            python_callable=bdm_report,
        )
        create_bdm >> analyst

    end_run_dag = PythonOperator(task_id='end_run_dag', python_callable=end_task)

    start_run_dag >> checks >> moex_to_kafka >> kafka_to_greenplum >> links >> idl >> bdm >> end_run_dag