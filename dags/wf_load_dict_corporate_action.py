from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from greenplum.dict_corporate_action import load_dict_corporate_action

default_args = {
    'owner': 'test_user',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
        dag_id='wf_load_dict_corporate_action',
        default_args=default_args,
        description='Справочник дроблений и консолидаций: загрузка из MOEX ISS с сверкой по ценам (схема dict)',
        start_date=datetime(2026, 12, 1),
        schedule='0 5 * * *',
        catchup=False,
        max_active_runs=1,
        tags=['moex', 'dict', 'corporate_action'],
        template_searchpath=['/opt/airflow/backend_parsing/sql_csripts']
) as dag:
    create_dict = SQLExecuteQueryOperator(
        task_id='create_dict',
        conn_id='greenplum',
        sql='dict_create.sql'
    )

    load_moex_splits = PythonOperator(
        task_id='load_moex_splits',
        python_callable=load_dict_corporate_action
    )

    create_dict >> load_moex_splits
