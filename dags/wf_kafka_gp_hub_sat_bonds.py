from datetime import datetime, timedelta, date
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from backend_parsing.kafka.kafka_conf import KafkaMetods
from flow_conf import Flow_metods
import time
from kafka import KafkaProducer, KafkaConsumer
import json
from greenplum.greenplum_kafka import kafka_to_stg
from greenplum.greenplum_conf import Sql_gp

sql = Sql_gp()
flow_methods = Flow_metods()
kafka_metods = KafkaMetods()

default_args = {
    'owner': 'test_user',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=30),
}


def check_greenplum():
    return flow_methods.check_greenplum_connection()


def chek_kafka():
    return flow_methods.check_kafka_connection()


def get_load_id(**context):
    dag_id = context['dag'].dag_id
    version_id = sql.get_load_id(dag_id)
    return version_id


def insert_data(**context):
    ti = context['task_instance']
    topic_name = 'moex.bonds'
    stg_table = 'moex_bonds_raw'
    group_id = context['dag'].dag_id

    version_id = ti.xcom_pull(task_ids='get_load_id')
    # только новые сообщения после закоммиченного offset группы; offset коммитится после записи в GP
    return kafka_to_stg(topic_name, stg_table, group_id, version_id)


def end_task(**context):
    return flow_methods.end_task(**context)


with DAG(
        dag_id='wf_kafka_gp_hub_sat_bonds',
        default_args=default_args,
        description='Ежедневный сбор цен MOEX',
        start_date=datetime(2026, 4, 6),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        tags=['moex', 'kafka'],
        template_searchpath=['/opt/airflow/backend_parsing/sql_csripts']
) as dag:

    start_run_dag = PythonOperator(
        task_id='start_dag',
        python_callable=lambda: time.sleep(3)
    )

    check_greenplum = PythonOperator(
        task_id='check_connection_greenplum',
        python_callable=check_greenplum
    )

    chek_kafka = PythonOperator(
        task_id='chek_connection_kafka',
        python_callable=chek_kafka
    )

    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id
    )

    read_kafka_and_insert_data = PythonOperator(
        task_id='read_kafka_and_insert_data',
        python_callable=insert_data,
        op_kwargs={'stg_table': 'moex_bonds_raw'},
    )

    dammy_step = PythonOperator(
        task_id='dammy_step',
        python_callable=lambda: time.sleep(3)
    )

    load_hub_sat = SQLExecuteQueryOperator(
        task_id='load_hub_sat',
        conn_id='greenplum',
        sql='load_hub_sat_bonds.sql'
    )

    end_run_dag = PythonOperator(
        task_id='end_run_dag',
        python_callable=end_task
    )

    start_run_dag >> [check_greenplum, chek_kafka] \
    >> get_load_id \
    >> read_kafka_and_insert_data \
    >> dammy_step\
    >> load_hub_sat\
    >> end_run_dag
