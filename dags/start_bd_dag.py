from datetime import datetime, timedelta
import time
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


default_args = {
    'owner': 'test_user',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=30),
}

with DAG(
    dag_id='wf_start_bd',
    default_args=default_args,
    description='Простой тестовый DAG для проверки Airflow',
    start_date=datetime(2026, 4, 1),
    schedule=None,
    catchup=False,
    tags=['first_create_bd'],
    template_searchpath=['/opt/airflow/backend_parsing/sql_csripts']
) as dag:

    def check_db_connection(**context):
        """Проверка подключения к PostgreSQL + пауза"""
        try:
            hook = PostgresHook(postgres_conn_id='postgres-db')
            conn = hook.get_conn()
            conn.rollback()
            print("✅ PostgreSQL подключен!")
            time.sleep(3)
            return "DB_OK"
        except Exception as e:
            print(f"❌ PostgreSQL ошибка: {e}")
            raise e

    start_run_dag = PythonOperator(
        task_id='start_dag',
        python_callable=check_db_connection
    )
    create_tables = SQLExecuteQueryOperator(
        task_id='create_tables',
        conn_id='postgres-db',
        sql='create_table_bd_back.sql'
    )

    load = PythonOperator(
        task_id='load',
        python_callable=lambda: time.sleep(3)
    )

    insert_start_date = SQLExecuteQueryOperator(
        task_id='insert_start_date',
        conn_id='postgres-db',
        sql='insert_start_data.sql'
    )

    end_run_dag = PythonOperator(
        task_id='end_run_dag',
        python_callable=lambda: time.sleep(3)
    )

    start_run_dag >> create_tables >> load >> insert_start_date >> end_run_dag