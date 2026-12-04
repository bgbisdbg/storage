import time
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from backend_parsing.kafka.kafka_conf import KafkaMetods
from backend_parsing.parser.pars_splits import load_splits
from flow_conf import Flow_metods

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


def load_data(**context):
    return load_splits(**context)


def load_in_kafka(**context):
    # отправляет всё, что вставлено в rdv.splits после прошлой успешной отправки (etl.kafka_watermark)
    return kafka_metods.send_new_rows('moex.splits', source_table='splits', **context)


def end_task(**context):
    return flow_methods.end_task(**context)


with DAG(
        dag_id='wf_loading_splits_kafka_dag',
        default_args=default_args,
        description='Сбор дроблений и консолидаций MOEX с загрузкой в Postgres и Kafka',
        start_date=datetime(2026, 12, 1),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        tags=['moex', 'splits', 'kafka'],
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

    create_table = SQLExecuteQueryOperator(
        task_id='create_table_splits',
        conn_id='postgres-db',
        sql='create_table_splits_back.sql'
    )

    load_delta = PythonOperator(
        task_id='load_delta',
        python_callable=load_data
    )

    dammy_step = PythonOperator(
        task_id='dammy_step',
        python_callable=lambda: time.sleep(3)
    )

    load_kafka = PythonOperator(
        task_id='load_in_kafka',
        python_callable=load_in_kafka
    )

    end_run_dag = PythonOperator(
        task_id='end_run_dag',
        python_callable=end_task
    )

    start_run_dag >> [chek_db, chek_kafka] >> create_table >> load_delta >> dammy_step >> load_kafka >> end_run_dag
