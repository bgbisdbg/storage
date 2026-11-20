from datetime import datetime, timedelta, date
from airflow import DAG
from airflow.operators.python import PythonOperator
from backend_parsing.kafka.kafka_conf import KafkaMetods
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from flow_conf import Flow_metods
import time

default_args = {
    'owner': 'test_user',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=30),
}

flow_methods = Flow_metods()
kafka_metods = KafkaMetods()


def check_db():
    return flow_methods.check_db_connection()


def chek_kafka():
    return flow_methods.check_kafka_connection()


def end_task(**context):
    return flow_methods.end_task(**context)


with DAG(
        dag_id='wf_update_link_bbridge_dag',
        default_args=default_args,
        description='Проверка целостности RDV и пересборка bridge (слой IDL считает wf_idl_dag)',
        start_date=datetime(2026, 4, 6),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        tags=['moex', 'rdv', 'bridge'],
        template_searchpath=['/opt/airflow/backend_parsing/sql_csripts']
) as dag:
    start_run_dag = PythonOperator(
        task_id='start_dag',
        python_callable=lambda: time.sleep(3)
    )

    chek_db = PythonOperator(
        task_id='chek_connection_db',
        python_callable=check_db
    )

    chek_kafka = PythonOperator(
        task_id='chek_connection_kafka',
        python_callable=chek_kafka
    )

    update_link = SQLExecuteQueryOperator(
        task_id='update_link',
        conn_id='greenplum',
        sql='link.sql'
    )

    dammy_step = PythonOperator(
        task_id='dammy_step',
        python_callable=lambda: time.sleep(3)
    )

    load_bbridge_stocks = SQLExecuteQueryOperator(
        task_id='load_bbridge_stocks',
        conn_id='greenplum',
        sql='bridge_stock.sql'
    )

    load_bridge_dividend = SQLExecuteQueryOperator(
        task_id='load_bridge_dividend',
        conn_id='greenplum',
        sql='bridge_dividend.sql'
    )

    load_bridge_bond = SQLExecuteQueryOperator(
        task_id='load_bridge_bond',
        conn_id='greenplum',
        sql='bridge_bond.sql'
    )

    end_run_dag = PythonOperator(
        task_id='end_run_dag',
        python_callable=end_task
    )

    start_run_dag >> [chek_db, chek_kafka] >> update_link >> dammy_step >> [load_bbridge_stocks, load_bridge_dividend, load_bridge_bond] >> end_run_dag
