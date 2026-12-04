import time
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from flow_conf import Flow_metods
from greenplum.greenplum_conf import Sql_gp
from greenplum.greenplum_kafka import kafka_to_stg

sql = Sql_gp()
flow_methods = Flow_metods()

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
    return sql.get_load_id(dag_id)


def insert_data(**context):
    ti = context['task_instance']
    topic_name = 'moex.splits'
    stg_table = 'moex_splits_raw'
    group_id = context['dag'].dag_id

    version_id = ti.xcom_pull(task_ids='get_load_id')
    # только новые сообщения после закоммиченного offset группы; offset коммитится после записи в GP
    return kafka_to_stg(topic_name, stg_table, group_id, version_id)


def end_task(**context):
    return flow_methods.end_task(**context)


with DAG(
        dag_id='wf_kafka_gp_dict_corporate_action',
        default_args=default_args,
        description='Дробления и консолидации MOEX: Kafka -> stg -> dict.corporate_action со сверкой по ценам',
        start_date=datetime(2026, 12, 1),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        tags=['moex', 'kafka', 'dict'],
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

    create_dict = SQLExecuteQueryOperator(
        task_id='create_dict',
        conn_id='greenplum',
        sql='dict_create.sql'
    )

    create_stg = SQLExecuteQueryOperator(
        task_id='create_stg_splits',
        conn_id='greenplum',
        sql='create_stg_splits.sql'
    )

    get_load_id = PythonOperator(
        task_id='get_load_id',
        python_callable=get_load_id
    )

    read_kafka_and_insert_data = PythonOperator(
        task_id='read_kafka_and_insert_data',
        python_callable=insert_data,
    )

    dammy_step = PythonOperator(
        task_id='dammy_step',
        python_callable=lambda: time.sleep(3)
    )

    load_dict = SQLExecuteQueryOperator(
        task_id='load_dict_corporate_action',
        conn_id='greenplum',
        sql='load_dict_corporate_action.sql'
    )

    end_run_dag = PythonOperator(
        task_id='end_run_dag',
        python_callable=end_task
    )

    start_run_dag >> [check_greenplum, chek_kafka] \
    >> create_dict >> create_stg \
    >> get_load_id \
    >> read_kafka_and_insert_data \
    >> dammy_step \
    >> load_dict \
    >> end_run_dag
