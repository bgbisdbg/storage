from datetime import datetime, timedelta, date
from airflow import DAG
from airflow.operators.python import PythonOperator
from backend_parsing.kafka.kafka_conf import KafkaMetods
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


def load_data(**context):
    from_date, to_date = flow_methods.get_from_and_to_date(**context)
    return flow_methods.start_load(from_date=from_date, **context)


def load_in_kafka(**context):
    topic_name = 'moex.dividends'
    group_id = context['dag'].dag_id
    kafka_data = kafka_metods.chek_delte(topic_name, group_id,  **context)
    return kafka_metods.post_data_kafka(kafka_data, topic_name)


def end_task(**context):
    return flow_methods.end_task(**context)


with DAG(
        dag_id='wf_loading_dividends_kafka_dag',
        default_args=default_args,
        description='Еженедельный сбор дивидендов MOEX с загрузкой в Kafka',
        start_date=datetime(2026, 4, 6),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        tags=['moex', 'dividends', 'kafka'],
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

    load_delta = PythonOperator(
        task_id='load_delta',
        python_callable=load_data,
        provide_context=True
    )

    dammy_step = PythonOperator(
        task_id='dammy_step',
        python_callable=lambda: time.sleep(3)
    )

    load_kafka = PythonOperator(
        task_id='load_in_kafka',
        python_callable=load_in_kafka,
        provide_context=True
    )

    end_run_dag = PythonOperator(
        task_id='end_run_dag',
        python_callable=end_task
    )

    start_run_dag >> [chek_db, chek_kafka]>> load_delta >> dammy_step >> load_kafka >> end_run_dag
